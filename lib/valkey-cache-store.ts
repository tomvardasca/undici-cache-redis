import { EventEmitter } from 'node:events'
import { Writable } from 'node:stream'
import { Redis, Cluster } from 'iovalkey'
import type { ClusterNode, ClusterOptions, RedisOptions } from 'iovalkey'
import TrackingCache from './tracking-cache.ts'
import type { Result } from './tracking-cache.ts'
import { entriesKey, invalidatedEntriesKeys } from './keys.ts'
import { normalizeVary } from './vary.ts'
import { defineScripts, findEntry, writeEntry, deleteEntries, deleteTags } from './entries.ts'
import type { Client, Context, Entry } from './entries.ts'
import type { CacheKey, CacheStore, CacheValue } from './types.ts'

export interface ValkeyCacheStoreOpts {
  /**
   * Use an existing client instead of creating one. It is not closed by
   * `close()`. Pass a `Cluster` instance to use Valkey Cluster.
   */
  client?: Client

  /**
   * Single Valkey Cluster endpoint. This can be an AWS ElastiCache
   * configuration endpoint host or a redis:// / rediss:// URL.
   */
  clusterUrl?: string

  startupNodes?: ClusterNode | ClusterNode[]

  clusterOptions?: ClusterOptions

  /**
   * Prefix added to every key. Defaults to `clientOpts.keyPrefix`.
   */
  keyPrefix?: string

  /**
   * Allow explicitly cacheable 5xx responses to be stored.
   * @default false
   */
  cacheErrorResponses?: boolean

  clientOpts?: RedisOptions

  maxEntrySize?: number

  maxSize?: number

  maxCount?: number

  /**
   * Client-side caching. Not available in cluster mode.
   * @see https://valkey.io/topics/client-side-caching/
   * @default true
   */
  tracking?: boolean

  cacheTagsHeader?: string

  errorCallback?: (err: Error) => void
}

class ValkeyCacheStore extends EventEmitter implements CacheStore {
  #maxEntrySize = Infinity

  #cacheErrorResponses = false

  #errorCallback = (err: Error): void => {
    console.error('Unhandled error in ValkeyCacheStore:', err)
  }

  #cacheTagsHeader: string | undefined

  /**
   * Prefix added by this library to every key. It is not passed to the client.
   */
  #keyPrefix: string

  #client: Client

  #ownsClient = true

  #subscriber: Redis | undefined

  #trackingCache: TrackingCache | undefined

  #trackingReady = false

  /**
   * Sets of Vary header names of the entries looked up, see findEntry()
   */
  #knownNames = new Set([''])

  #closed = false

  /**
   * Writes in flight, awaited by close()
   */
  #pendingWrites = new Set<Promise<void>>()

  #context: Context

  constructor (opts?: ValkeyCacheStoreOpts) {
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
    } else if (opts?.clusterUrl || opts?.startupNodes) {
      const startupNodes = (opts.clusterUrl ?? opts.startupNodes)!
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
      this.#subscribe(this.#client as Redis, this.#trackingCache)
    }

    defineScripts(this.#client)

    this.#context = {
      client: this.#client,
      trackingCache: this.#trackingCache,
      keyPrefix: this.#keyPrefix
    }
  }

  async get (key: CacheKey): Promise<Result | undefined> {
    const urlKey = entriesKey(this.#keyPrefix, key)
    const tracking = this.#trackingReady ? this.#trackingCache : undefined

    if (tracking) {
      const result = tracking.get(urlKey, key)
      if (result !== undefined) return result

      if (tracking.hasMiss(urlKey)) return undefined
    }

    const version = tracking?.version(urlKey)

    let found
    try {
      found = await findEntry(this.#client, this.#knownNames, urlKey, key)
    } catch (err) {
      this.#errorCallback(err as Error)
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
        tracking.set(urlKey, entry.field, { method: key.method, vary: entry.head.vary, result: result! })
      } else if (empty) {
        // Nothing is cached for this URL. A write to it invalidates the miss.
        tracking.setMiss(urlKey)
      }
    }

    return result
  }

  createWriteStream (key: CacheKey, value: CacheValue): Writable | undefined {
    if (!this.#cacheErrorResponses && value.statusCode >= 500) {
      return undefined
    }

    let currentSize = 0
    let body: Buffer[] | undefined = key.method !== 'HEAD' ? [] : undefined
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
            return callback()
          }

          body.push(chunk)
        }

        callback()
      },
      final (callback) {
        if (!body) return callback()

        const pending: Promise<void> = write(key, value, body).then(() => callback(), (err) => {
          errorCallback(err)
          callback(err)
        }).finally(() => pendingWrites.delete(pending))
        pendingWrites.add(pending)
      }
    })
  }

  /**
   * Deletes every cached response for the origin and path, for all methods.
   */
  async delete (key: CacheKey): Promise<void> {
    try {
      await deleteEntries(this.#context, entriesKey(this.#keyPrefix, key))
    } catch (err) {
      this.#errorCallback(err as Error)
    }
  }

  async deleteKeys (keys: CacheKey[]): Promise<void> {
    try {
      await Promise.all(keys.map(key =>
        deleteEntries(this.#context, entriesKey(this.#keyPrefix, key), field => field.startsWith(`${key.method}:`))
      ))
    } catch (err) {
      this.#errorCallback(err as Error)
    }
  }

  /**
   * @param tags each item is a tag, or a list of tags that must all match
   */
  async deleteTags (tags: Array<string | string[]>): Promise<void> {
    try {
      await Promise.all(tags.map(entryTags =>
        deleteTags(this.#context, [entryTags].flat().filter(tag => tag.length > 0))
      ))
    } catch (err) {
      this.#errorCallback(err as Error)
    }
  }

  async close (): Promise<void> {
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
      this.#errorCallback(err as Error)
    }
  }

  async #write (key: CacheKey, value: CacheValue, body: Buffer[]): Promise<void> {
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
      // Undici always sets it, and expects it back
      cacheControlDirectives: value.cacheControlDirectives!
    }, body)

    this.emit('write', { id, ...entry })
  }

  /**
   * Invalidations are redirected to a separate connection. Whenever either
   * connection drops, tracking (and any missed invalidation) is lost, so the
   * local cache is cleared and only trusted again once tracking is restored.
   */
  #subscribe (client: Redis, trackingCache: TrackingCache): void {
    // A command the old connection did not answer must not be sent on the next
    // one: the id it was sent for is gone
    const subscriber = client.duplicate({ autoResubscribe: false, autoResendUnfulfilledCommands: false })
    this.#subscriber = subscriber
    let subscriberId: string | undefined

    const onError = (err: Error): void => {
      if (!this.#closed) this.#errorCallback(err)
    }

    let setups = 0
    const disable = (): void => {
      setups++
      this.#trackingReady = false
      trackingCache.clear()
    }

    // Nothing is sent once close() has sent QUIT: the server resets a
    // connection that has commands left to read, and then QUIT fails
    const redirectTracking = (id: string): void => {
      if (this.#closed) return

      // Tracking is only trusted if nothing disabled it while it was set up
      const setup = setups
      client.call('CLIENT', 'TRACKING', 'on', 'REDIRECT', id)
        .then(() => { this.#trackingReady = setup === setups && !this.#closed }, onError)
    }

    // A reconnected subscriber has a new id, so the redirect is set up again.
    // The id is only used once the subscriber listens for invalidations.
    subscriber.on('ready', () => {
      if (this.#closed) return

      subscriber.call('CLIENT', 'ID')
        .then(async (id) => {
          if (this.#closed) return

          await subscriber.subscribe('__redis__:invalidate')
          subscriberId = String(id)
          redirectTracking(subscriberId)
        })
        .catch(onError)
    })
    client.on('ready', () => { if (subscriberId) redirectTracking(subscriberId) })
    subscriber.on('close', () => {
      subscriberId = undefined
      disable()
    })
    client.on('close', disable)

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

  #parseCacheTags (headers: Record<string, string | string[]>): string[] {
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

function createGetResult ({ head, body }: Entry): Result {
  return {
    statusCode: head.statusCode,
    statusMessage: head.statusMessage,
    cachedAt: head.cachedAt,
    staleAt: head.staleAt,
    deleteAt: head.deleteAt,
    headers: head.headers,
    cacheControlDirectives: head.cacheControlDirectives,
    etag: head.headers.etag as string | undefined,
    vary: head.vary,
    // Copied, or the body would keep the client's whole read buffer alive
    body: [Buffer.from(body)]
  }
}

export default ValkeyCacheStore
