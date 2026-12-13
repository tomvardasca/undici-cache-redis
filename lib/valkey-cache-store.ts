import { startLookup } from './tracing.ts'
import { createMetrics } from './metrics.ts'
import type { Meter, Metrics } from './metrics.ts'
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
   * With tracking, the store duplicates a standalone client for its own
   * redirect. Otherwise it uses the supplied client directly. You own it.
   */
  client?: Client

  /** Application-owned OpenTelemetry meter. Metrics are disabled by default. */
  meter?: Meter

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

  #metrics?: Metrics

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

      for (const name of ['maxEntrySize', 'maxCount', 'maxSize'] as const) {
        const value = opts[name]
        if (value !== undefined && value !== Infinity && (!Number.isSafeInteger(value) || value < 0)) {
          throw new TypeError(`expected opts.${name} to be a non-negative integer`)
        }
      }
      this.#maxEntrySize = opts.maxEntrySize ?? Infinity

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

    if (opts?.meter) this.#metrics = createMetrics(opts.meter)

    const { keyPrefix: clientKeyPrefix, ...clientOpts } = opts?.clientOpts ?? {}
    this.#keyPrefix = opts?.keyPrefix ?? clientKeyPrefix ?? ''

    let isCluster = false
    if (opts?.client) {
      isCluster = opts.client.isCluster
      // CLIENT TRACKING has only one redirect per connection.
      this.#ownsClient = !isCluster && opts.tracking !== false
      this.#client = this.#ownsClient ? (opts.client as Redis).duplicate({ lazyConnect: false }) : opts.client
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
        maxCount: opts?.maxCount,
        metrics: this.#metrics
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
    const trace = startLookup()
    const urlKey = entriesKey(this.#keyPrefix, key)
    const tracking = this.#trackingReady ? this.#trackingCache : undefined

    if (tracking) {
      const result = tracking.get(urlKey, key)
      if (result !== undefined) {
        trace?.('local-hit')
        this.#metrics?.localHits.add(1)
        return result
      }
      if (tracking.hasMiss(urlKey)) {
        trace?.('local-miss')
        this.#metrics?.localMisses.add(1)
        return undefined
      }
    }

    const started = this.#metrics && performance.now()
    const version = tracking?.version(urlKey)

    let found
    try {
      found = await findEntry(this.#client, this.#knownNames, urlKey, key)
    } catch (err) {
      trace?.('error')
      this.#metrics?.report('get', 'error', started)
      this.#errorCallback(err as Error)
      return undefined
    }

    const { entry, empty, mostSpecific } = found
    const result = entry && createGetResult(entry)

    // Disabling tracking, or invalidating the URL, while the lookup was in
    // flight changes the version, and then the result must not be cached
    if (tracking && version === tracking.version(urlKey)) {
      if (entry && result && mostSpecific) {
        // An entry that a more specific one can override is not remembered:
        // it would also answer the requests the other one is for
        tracking.set(urlKey, entry.field, { method: key.method, result })
      } else if (empty) {
        // Nothing is cached for this URL. A write to it invalidates the miss.
        tracking.setMiss(urlKey)
      }
    }

    trace?.(result ? 'hit' : 'miss')
    this.#metrics?.report('get', result ? 'hit' : 'miss', started)
    return result
  }

  createWriteStream (key: CacheKey, value: CacheValue): Writable | undefined {
    const metrics = this.#metrics
    if (!this.#cacheErrorResponses && value.statusCode >= 500) {
      metrics?.report('write', 'status')
      return undefined
    }

    let currentSize = 0
    let body: Buffer[] | undefined = key.method === 'HEAD' || this.#maxEntrySize === 0 ? undefined : []
    if (!body) metrics?.report('write', key.method === 'HEAD' ? 'head' : 'size')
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
            metrics?.report('write', 'size')
            return callback()
          }

          // The caller can reuse the chunk as soon as its write callback runs.
          body.push(Buffer.from(chunk))
        }

        callback()
      },
      final (callback) {
        if (!body) return callback()

        const started = metrics && performance.now()
        const pending: Promise<void> = write(key, value, body).then((outcome) => {
          metrics?.report('write', outcome, started)
          callback()
        }, (err) => {
          metrics?.report('write', 'error', started)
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
  delete (key: CacheKey): Promise<void> {
    const pending = this.#purge('delete', () => deleteEntries(this.#context, entriesKey(this.#keyPrefix, key)))
    // Undici ignores the promise on write failure. An explicit await still sees the error.
    pending.catch(() => {})
    return pending
  }

  deleteKeys (keys: CacheKey[]): Promise<void> {
    return this.#purge('deleteKeys', () => Promise.all(keys.map(key =>
      deleteEntries(this.#context, entriesKey(this.#keyPrefix, key), field => field.startsWith(`${key.method}:`))
    )))
  }

  /**
   * @param tags each item is a tag, or a list of tags that must all match
   */
  deleteTags (tags: Array<string | string[]>): Promise<void> {
    return this.#purge('deleteTags', () => Promise.all(tags.map(entryTags =>
      deleteTags(this.#context, [entryTags].flat().filter(tag => tag.length > 0))
    )))
  }

  async #purge (operation: string, run: () => Promise<unknown>): Promise<void> {
    const started = this.#metrics && performance.now()
    try {
      await run()
      this.#metrics?.report(operation, 'success', started)
    } catch (err) {
      this.#metrics?.report(operation, 'error', started)
      this.#errorCallback(err as Error)
      throw err
    }
  }

  async close (): Promise<void> {
    if (this.#closed) return
    this.#closed = true
    this.#trackingReady = false
    this.#trackingCache?.clear()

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

  async #write (key: CacheKey, value: CacheValue, body: Buffer[]): Promise<string> {
    const vary = normalizeVary(value.vary)
    if (vary && '*' in vary) return 'vary'
    if (value.deleteAt <= Date.now()) return 'expired'

    const cacheTags = this.#parseCacheTags(value.headers)
    const id = await writeEntry(this.#context, key.method, {
      origin: key.origin,
      path: key.path,
      vary,
      tags: cacheTags,
      statusCode: value.statusCode,
      statusMessage: value.statusMessage,
      headers: value.headers,
      cachedAt: value.cachedAt,
      staleAt: value.staleAt,
      deleteAt: value.deleteAt,
      cacheControlDirectives: value.cacheControlDirectives ?? {}
    }, body)

    if (this.listenerCount('write')) {
      this.emit('write', {
        id,
        origin: key.origin,
        path: key.path,
        method: key.method,
        statusCode: value.statusCode,
        headers: value.headers,
        cacheTags,
        cachedAt: value.cachedAt,
        staleAt: value.staleAt,
        deleteAt: value.deleteAt
      })
    }
    return 'success'
  }

  /**
   * Invalidations are redirected to a separate connection. Whenever either
   * connection drops, tracking (and any missed invalidation) is lost, so the
   * local cache is cleared and only trusted again once tracking is restored.
   */
  #subscribe (client: Redis, trackingCache: TrackingCache): void {
    // A command the old connection did not answer must not be sent on the next
    // one: the id it was sent for is gone
    const subscriber = client.duplicate({ lazyConnect: false, autoResubscribe: false, autoResendUnfulfilledCommands: false })
    this.#subscriber = subscriber
    let subscriberId: string | undefined

    const onError = (err: Error): void => {
      if (!this.#closed) {
        this.#metrics?.report('tracking', 'error')
        this.#errorCallback(err)
      }
    }

    client.on('error', onError)
    subscriber.on('error', onError)

    let setups = 0
    const disable = (): void => {
      setups++
      this.#trackingReady = false
      trackingCache.clear()
      if (!this.#closed) this.#metrics?.report('tracking', 'disconnected')
    }

    // Nothing is sent once close() has sent QUIT: the server resets a
    // connection that has commands left to read, and then QUIT fails
    const redirectTracking = (id: string): void => {
      if (this.#closed) return

      // Tracking is only trusted if nothing disabled it while it was set up
      const setup = setups
      client.call('CLIENT', 'TRACKING', 'on', 'REDIRECT', id)
        .then(() => {
          if (setup !== setups || this.#closed) return
          this.#trackingReady = true
          this.#metrics?.report('tracking', 'ready')
        }, onError)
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
        this.#metrics?.report('tracking', 'flush')
        return
      }

      for (const urlKey of invalidatedEntriesKeys(this.#keyPrefix, message)) {
        trackingCache.deleteGroup(urlKey)
        this.#metrics?.report('tracking', 'invalidate')
      }
    })
  }

  #parseCacheTags (headers: Record<string, string | string[]>): string[] {
    if (!this.#cacheTagsHeader) return []
    const tags = new Set<string>()
    for (const name in headers) {
      if (name.toLowerCase() !== this.#cacheTagsHeader) continue
      for (const part of String(headers[name]).split(',')) {
        const tag = part.trim()
        if (tag) tags.add(tag)
      }
    }
    return [...tags]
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
    etag: typeof head.headers.etag === 'string' ? head.headers.etag : undefined,
    vary: head.vary,
    // Copied, or the body would keep the client's whole read buffer alive
    body: [Buffer.from(body)]
  }
}

export default ValkeyCacheStore
