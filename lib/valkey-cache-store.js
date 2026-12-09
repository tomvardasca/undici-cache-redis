// @ts-check
'use strict'

const { EventEmitter } = require('node:events')
const { Writable } = require('node:stream')
const { Redis, Cluster } = require('iovalkey')
const TrackingCache = require('./tracking-cache.js')
const { entriesKey, invalidatedEntriesKeys } = require('./keys.js')
const { normalizeVary } = require('./vary.js')
const { defineScripts, findEntry, writeEntry, deleteEntries, deleteTags } = require('./entries.js')

/**
 * @typedef {import('./internal-types.d.ts').CacheStore} CacheStore
 * @implements {CacheStore}
 */
class ValkeyCacheStore extends EventEmitter {
  #maxEntrySize = Infinity

  #cacheErrorResponses = false

  /**
   * @type {((err: Error) => void)}
   */
  #errorCallback = (err) => {
    console.error('Unhandled error in ValkeyCacheStore:', err)
  }

  /**
   * @type {string | undefined}
   */
  #cacheTagsHeader

  /**
   * Prefix added by this library to every key. It is not passed to the client.
   * @type {string}
   */
  #keyPrefix

  /**
   * @type {import('iovalkey').Redis | import('iovalkey').Cluster}
   */
  #client

  #ownsClient = true

  /**
   * @type {import('iovalkey').Redis | undefined}
   */
  #subscriber

  /**
   * @type {TrackingCache | undefined}
   */
  #trackingCache

  #trackingReady = false

  /**
   * Sets of Vary header names of the entries looked up, see findEntry()
   * @type {Set<string>}
   */
  #knownNames = new Set([''])

  #closed = false

  /**
   * Writes in flight, awaited by close()
   * @type {Set<Promise<void>>}
   */
  #pendingWrites = new Set()

  /**
   * @type {import('./entries.js').Context}
   */
  #context

  /**
   * @param {import('../index.d.ts').ValkeyCacheStoreOpts | undefined} opts
   */
  constructor (opts) {
    super()

    if (opts) {
      if (typeof opts !== 'object') {
        throw new TypeError('expected opts to be an object')
      }

      if (opts.maxEntrySize) {
        if (typeof opts.maxEntrySize !== 'number') {
          throw new TypeError('expected opts.maxEntrySize to be a number')
        }
        this.#maxEntrySize = opts.maxEntrySize
      }

      if (opts.errorCallback) {
        if (typeof opts.errorCallback !== 'function') {
          throw new TypeError('expected opts.errorCallback to be a function')
        }
        this.#errorCallback = opts.errorCallback
      }

      if (typeof opts.cacheTagsHeader === 'string') {
        this.#cacheTagsHeader = opts.cacheTagsHeader.toLowerCase()
      }

      if (typeof opts.cacheErrorResponses === 'boolean') {
        this.#cacheErrorResponses = opts.cacheErrorResponses
      }
    }

    const { keyPrefix: clientKeyPrefix, ...clientOpts } = opts?.clientOpts ?? {}
    this.#keyPrefix = opts?.keyPrefix ?? clientKeyPrefix ?? ''

    let isCluster = false
    if (opts?.client) {
      this.#client = opts.client
      this.#ownsClient = false
      isCluster = opts.client instanceof Cluster
    } else if (opts?.mode === 'cluster' || (opts?.mode !== 'standalone' && (opts?.clusterUrl || opts?.startupNodes))) {
      const startupNodes = opts.clusterUrl ?? opts.startupNodes ?? { host: '127.0.0.1', port: 6379 }
      this.#client = new Cluster(Array.isArray(startupNodes) ? startupNodes : [startupNodes], {
        ...opts.clusterOptions,
        redisOptions: { enableAutoPipelining: true, ...clientOpts, ...opts.clusterOptions?.redisOptions }
      })
      isCluster = true
    } else {
      this.#client = new Redis({ enableAutoPipelining: true, ...clientOpts })
    }

    // Client-side tracking invalidations are per node, so they are only
    // supported with a standalone server.
    if (opts?.tracking !== false && !isCluster) {
      this.#trackingCache = new TrackingCache({
        maxSize: opts?.maxSize,
        maxCount: opts?.maxCount
      })
      this.#subscribe(this.#trackingCache)
    }

    defineScripts(this.#client)

    this.#context = {
      client: this.#client,
      trackingCache: this.#trackingCache,
      keyPrefix: this.#keyPrefix
    }
  }

  /**
   * @param {import('./internal-types.d.ts').CacheKey} key
   * @returns {Promise<import('./internal-types.d.ts').GetResult | undefined>}
   */
  async get (key) {
    if (typeof key !== 'object') {
      throw new TypeError(`expected key to be object, got ${typeof key}`)
    }

    const urlKey = entriesKey(this.#keyPrefix, key)
    const tracking = this.#trackingReady ? this.#trackingCache : undefined

    if (tracking) {
      if (tracking.hasMiss(urlKey)) return undefined

      const result = tracking.get(urlKey, key)
      if (result !== undefined) return result
    }

    const version = tracking?.version(urlKey)

    let found
    try {
      found = await findEntry(this.#client, this.#knownNames, urlKey, key)
    } catch (err) {
      this.#errorCallback(err)
      return undefined
    }

    const { entry, empty, mostSpecific } = found
    const result = entry && createGetResult(entry)

    // Disabling tracking, or invalidating the URL, while the lookup was in
    // flight changes the version, and then the result must not be cached
    if (tracking && version === tracking.version(urlKey)) {
      if (entry && mostSpecific) {
        // An entry that a more specific one can override is not remembered:
        // it would also answer the requests the other one is for
        tracking.set(urlKey, entry.field, { method: key.method, vary: entry.head.vary, result })
      } else if (empty) {
        // Nothing is cached for this URL. A write to it invalidates the miss.
        tracking.setMiss(urlKey)
      }
    }

    return result
  }

  /**
   * @param {import('./internal-types.d.ts').CacheKey} key
   * @param {import('./internal-types.d.ts').CachedResponse} value
   * @returns {Writable | undefined}
   */
  createWriteStream (key, value) {
    if (typeof key !== 'object') {
      throw new TypeError(`expected key to be object, got ${typeof key}`)
    }

    if (typeof value !== 'object') {
      throw new TypeError(`expected value to be object, got ${typeof value}`)
    }

    if (!this.#cacheErrorResponses && value.statusCode >= 500) {
      return undefined
    }

    let currentSize = 0
    /**
     * @type {Buffer[] | undefined}
     */
    let body = key.method !== 'HEAD' ? [] : undefined
    const maxSize = this.#maxEntrySize
    const pendingWrites = this.#pendingWrites
    const write = this.#write.bind(this)
    const errorCallback = this.#errorCallback

    return new Writable({
      write (chunk, _, callback) {
        currentSize += chunk.length

        if (body) {
          if (currentSize >= maxSize) {
            body = undefined
            this.end()
            return callback()
          }

          body.push(chunk)
        }

        callback()
      },
      final (callback) {
        if (!body) return callback()

        const pending = write(key, value, body).then(() => callback(), (err) => {
          errorCallback(err)
          callback(err)
        }).finally(() => pendingWrites.delete(pending))
        pendingWrites.add(pending)
      }
    })
  }

  /**
   * Deletes every cached response for the origin and path, for all methods.
   * @param {import('./internal-types.d.ts').CacheKey} key
   */
  async delete (key) {
    try {
      await deleteEntries(this.#context, entriesKey(this.#keyPrefix, key))
    } catch (err) {
      this.#errorCallback(err)
    }
  }

  /**
   * @param {import('./internal-types.d.ts').CacheKey[]} keys
   */
  async deleteKeys (keys) {
    try {
      await Promise.all(keys.map(key =>
        deleteEntries(this.#context, entriesKey(this.#keyPrefix, key), field => field.startsWith(`${key.method}:`))
      ))
    } catch (err) {
      this.#errorCallback(err)
    }
  }

  /**
   * @param {Array<string | string[]>} tags each item is a tag, or a list of tags that must all match
   * @returns {Promise<void>}
   */
  async deleteTags (tags) {
    try {
      await Promise.all(tags.map(entryTags =>
        deleteTags(this.#context, [entryTags].flat().filter(tag => tag.length > 0))
      ))
    } catch (err) {
      this.#errorCallback(err)
    }
  }

  /**
   * @returns {Promise<void>}
   */
  async close () {
    if (this.#closed) return
    this.#closed = true

    try {
      await Promise.all(this.#pendingWrites)
      const promises = []
      if (this.#ownsClient) {
        promises.push(this.#client.quit())
      }
      if (this.#subscriber) {
        promises.push(this.#subscriber.quit())
      }
      await Promise.all(promises)
    } catch (err) {
      this.#errorCallback(err)
    }
  }

  /**
   * @param {import('./internal-types.d.ts').CacheKey} key
   * @param {import('./internal-types.d.ts').CachedResponse} value
   * @param {Buffer[]} body
   */
  async #write (key, value, body) {
    const vary = normalizeVary(value.vary)
    if ((vary && '*' in vary) || value.deleteAt <= Date.now()) return

    const entry = {
      origin: key.origin,
      path: key.path,
      method: key.method,
      statusCode: value.statusCode,
      headers: value.headers,
      cacheTags: this.#parseCacheTags(value.headers ?? {}),
      cachedAt: value.cachedAt,
      staleAt: value.staleAt,
      deleteAt: value.deleteAt
    }

    const id = await writeEntry(this.#context, key.method, {
      origin: key.origin,
      path: key.path,
      vary,
      tags: entry.cacheTags,
      statusCode: value.statusCode,
      statusMessage: value.statusMessage,
      headers: value.headers,
      cachedAt: value.cachedAt,
      staleAt: value.staleAt,
      deleteAt: value.deleteAt,
      cacheControlDirectives: value.cacheControlDirectives
    }, body)

    this.emit('write', { id, ...entry })
  }

  /**
   * Invalidations are redirected to a separate connection. Whenever either
   * connection drops, tracking (and any missed invalidation) is lost, so the
   * local cache is cleared and only trusted again once tracking is restored.
   * @param {TrackingCache} trackingCache
   */
  #subscribe (trackingCache) {
    // A command the old connection did not answer must not be sent on the next
    // one: the id it was sent for is gone
    const subscriber = this.#client.duplicate({ autoResubscribe: false, autoResendUnfulfilledCommands: false })
    this.#subscriber = subscriber
    let subscriberId

    const onError = (err) => {
      if (!this.#closed) this.#errorCallback(err)
    }

    let setups = 0
    const disable = () => {
      setups++
      this.#trackingReady = false
      trackingCache.clear()
    }

    // Nothing is sent once close() has sent QUIT: the server resets a
    // connection that has commands left to read, and then QUIT fails
    const redirectTracking = () => {
      disable()
      if (this.#closed) return

      // Tracking is only trusted if nothing disabled it while it was set up
      const setup = setups
      this.#client.call('CLIENT', 'TRACKING', 'on', 'REDIRECT', subscriberId)
        .then(() => { this.#trackingReady = setup === setups && !this.#closed }, onError)
    }

    // A reconnected subscriber has a new id, so the redirect is set up again.
    // The id is only used once the subscriber listens for invalidations.
    subscriber.on('ready', () => {
      disable()
      if (this.#closed) return

      subscriber.call('CLIENT', 'ID')
        .then(async (id) => {
          if (this.#closed) return

          await subscriber.subscribe('__redis__:invalidate')
          subscriberId = String(id)
          redirectTracking()
        })
        .catch(onError)
    })
    this.#client.on('ready', () => { if (subscriberId) redirectTracking() })
    subscriber.on('close', () => {
      subscriberId = undefined
      disable()
    })
    this.#client.on('close', disable)

    // The message lists the invalidated keys, or is empty on a flush
    subscriber.on('message', (_, message) => {
      if (!message) {
        trackingCache.clear()
        return
      }

      for (const urlKey of invalidatedEntriesKeys(this.#keyPrefix, message)) {
        trackingCache.deleteGroup(urlKey)
      }
    })
  }

  /**
   * @param {Record<string, string | string[]>} headers
   * @returns {string[]}
   */
  #parseCacheTags (headers) {
    if (!this.#cacheTagsHeader) return []

    for (const headerName of Object.keys(headers)) {
      if (headerName.toLowerCase() !== this.#cacheTagsHeader) {
        continue
      }

      const headerValue = headers[headerName]
      const tags = Array.isArray(headerValue) ? headerValue : headerValue.split(',')
      return tags.filter(tag => tag.length > 0)
    }

    return []
  }
}

/**
 * @param {import('./entries.js').Entry} entry
 * @returns {import('./internal-types.d.ts').GetResult}
 */
function createGetResult ({ head, body }) {
  const result = {
    statusCode: head.statusCode,
    statusMessage: head.statusMessage,
    cachedAt: head.cachedAt,
    staleAt: head.staleAt,
    deleteAt: head.deleteAt,
    headers: head.headers,
    // Copied, or the body would keep the client's whole read buffer alive
    body: [Buffer.from(body)]
  }

  if (head.cacheControlDirectives) {
    result.cacheControlDirectives = head.cacheControlDirectives
  }

  if (head.headers?.etag) {
    result.etag = head.headers.etag
  }

  if (head.vary) {
    result.vary = head.vary
  }

  return result
}

module.exports = ValkeyCacheStore
