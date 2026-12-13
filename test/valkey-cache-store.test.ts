import { test } from 'node:test'
import type { TestContext } from 'node:test'
import { strictEqual, deepStrictEqual, ok, fail, throws, rejects } from 'node:assert'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import ValkeyCacheStore from '../lib/valkey-cache-store.ts'
import type { ValkeyCacheStoreOpts } from '../lib/valkey-cache-store.ts'
import ValkeyCacheManager from '../lib/valkey-cache-manager.ts'
import type { CacheEntry } from '../lib/valkey-cache-manager.ts'
import { defineScripts, writeEntry } from '../lib/entries.ts'
import type { Head } from '../lib/entries.ts'
import type { CacheKey, CacheValue } from '../lib/types.ts'
import type { Vary } from '../lib/vary.ts'
import { getAllKeys, cleanValkey } from './helper.ts'

const ORIGIN = 'http://test-origin-1'

function createStore (t: TestContext, opts?: ValkeyCacheStoreOpts) {
  const store = new ValkeyCacheStore({
    keyPrefix: `${crypto.randomUUID()}:`,
    cacheTagsHeader: 'cache-tag',
    tracking: false,
    errorCallback: (err) => {
      fail(err)
    },
    ...opts
  })
  t.after(() => store.close())
  return store
}

const request = (path = '/', headers = {}, method = 'GET') => ({ origin: ORIGIN, path, method, headers })

function response ({ ttl = 20_000, tags = [] as string[], vary = undefined as Vary | undefined, headers = {} } = {}): CacheValue {
  const now = Date.now()
  return {
    statusCode: 200,
    statusMessage: 'OK',
    headers: { ...headers, ...(tags.length > 0 ? { 'cache-tag': tags.join(',') } : undefined) },
    vary,
    cachedAt: now,
    staleAt: now + ttl,
    deleteAt: now + ttl,
    cacheControlDirectives: {}
  }
}

/**
 * @returns how often the server ran a command
 */
async function commandCalls (redis: Redis, command: string): Promise<number> {
  const stats = await redis.info('commandstats')
  return Number(stats.match(new RegExp(`cmdstat_${command}:calls=(\\d+)`))?.[1] ?? 0)
}

async function write (store: ValkeyCacheStore, key: CacheKey, value: CacheValue, body: Array<string | Buffer> = ['body']) {
  const writeStream = store.createWriteStream(key, value)!
  for (const chunk of body) writeStream.write(chunk)
  writeStream.end()
  await once(writeStream, 'close')
}

/**
 * @returns the cached body
 */
async function read (store: ValkeyCacheStore, key: CacheKey): Promise<string | undefined> {
  const result = await store.get(structuredClone(key))
  return result && Buffer.concat(result.body).toString()
}

test('does not cache server error responses by default', (t) => {
  const store = createStore(t)
  strictEqual(store.createWriteStream(request(), { ...response(), statusCode: 500 }), undefined)
})

test('can opt into caching server error responses', async (t) => {
  const store = createStore(t, { cacheErrorResponses: true })

  await write(store, request(), { ...response(), statusCode: 502 })
  strictEqual((await store.get(request()))?.statusCode, 502)
})

test('rejects options of the wrong type', () => {
  // @ts-expect-error
  throws(() => new ValkeyCacheStore('valkey://localhost'), /expected opts to be an object/)
  // @ts-expect-error
  throws(() => new ValkeyCacheStore({ maxEntrySize: '5mb' }), /expected opts.maxEntrySize/)
  throws(() => new ValkeyCacheStore({ maxSize: -1 }), /maxSize/)
  throws(() => new ValkeyCacheStore({ maxCount: NaN }), /maxCount/)
  // @ts-expect-error
  throws(() => new ValkeyCacheStore({ errorCallback: 'log' }), /expected opts.errorCallback to be a function/)
})

test('when valkey fails a write stream fails, a lookup is a miss, and the error is reported', async (t) => {
  const reportedErrors: Error[] = []
  const store = createStore(t, {
    clientOpts: { port: 1, retryStrategy: () => null, maxRetriesPerRequest: 0 },
    errorCallback: err => {
      reportedErrors.push(err)
    }
  })
  const writeStream = store.createWriteStream(request(), response())!
  writeStream.end(Buffer.from('body'))
  const [streamError] = await once(writeStream, 'error')

  deepStrictEqual(reportedErrors, [streamError])
  strictEqual(writeStream.destroyed, true)

  strictEqual(await store.get(request()), undefined)
  await rejects(store.delete(request()))
  await rejects(store.deleteKeys([request()]))
  await rejects(store.deleteTags(['foo']))
  strictEqual(reportedErrors.length, 5)
})

test('the producer can reuse a chunk after its write callback', async (t) => {
  const store = createStore(t)
  const stream = store.createWriteStream(request(), response())!
  const chunk = Buffer.from('original')
  await new Promise<void>(resolve => stream.write(chunk, () => resolve()))
  chunk.fill(0)
  stream.end()
  await once(stream, 'finish')
  strictEqual(await read(store, request()), 'original')
})

test('returns what was stored', async (t) => {
  await cleanValkey()
  const store = createStore(t)

  strictEqual(await store.get(request()), undefined)

  const value = response({ headers: { etag: '"abc"', 'x-héader': 'vàlue\n' }, vary: { 'Accept-Encoding': 'gzip' } })
  const key = request('/', { 'accept-encoding': 'gzip' })
  const body = [Buffer.from([0, 255, 10, 13]), Buffer.from('second chunk\n')]
  await write(store, key, value, body)

  const { body: cachedBody, ...cached } = (await store.get(key))!
  deepStrictEqual(Buffer.concat(cachedBody), Buffer.concat(body))
  deepStrictEqual(cached, { ...value, etag: '"abc"', vary: { 'accept-encoding': 'gzip' } })

  // Another URL of the same origin is not affected
  strictEqual(await store.get(request('/other', key.headers)), undefined)
})

test('does not store a response for HEAD, or one larger than maxEntrySize', async (t) => {
  await cleanValkey()
  const store = createStore(t, { maxEntrySize: 10 })

  await write(store, request('/', {}, 'HEAD'), response())
  await write(store, request('/large'), response(), ['0123456789'])
  await write(store, request('/small'), response(), ['012345678'])

  strictEqual(await read(store, request('/', {}, 'HEAD')), undefined)
  strictEqual(await read(store, request('/large')), undefined)
  strictEqual(await read(store, request('/small')), '012345678')
})

test('returns a stale response until deleteAt', async (t) => {
  await cleanValkey()
  const store = createStore(t)
  const now = Date.now()

  await write(store, request('/stale'), { ...response(), staleAt: now - 1000, deleteAt: now + 400 })
  await write(store, request('/deleted'), { ...response(), staleAt: now - 2000, deleteAt: now - 1000 })
  await write(store, request('/vary-all'), response({ vary: { '*': '*' } }))

  strictEqual(await read(store, request('/stale')), 'body')
  strictEqual(await read(store, request('/deleted')), undefined)
  strictEqual(await read(store, request('/vary-all')), undefined)

  await sleep(500)
  strictEqual(await read(store, request('/stale')), undefined)
  deepStrictEqual(await getAllKeys(), [], 'the server removed the expired entry')
})

test('a write replaces the response of the same variant', async (t) => {
  await cleanValkey()
  const store = createStore(t)

  await write(store, request(), response({ tags: ['a'] }), ['old'])
  await write(store, request(), response(), ['new'])

  strictEqual(await read(store, request()), 'new')
})

test('returns the most specific variant that matches the request headers', async (t) => {
  await cleanValkey()
  const keyPrefix = 'variants:'
  const store = createStore(t, { keyPrefix })
  const headers = { 'accept-encoding': 'gzip', te: ['trailers', 'gzip'], dnt: '1', 'user-agent': 'test' }

  await write(store, request(), response({ vary: { 'accept-encoding': 'gzip' } }), ['encoding'])
  strictEqual(await read(store, request('/', headers)), 'encoding')
  strictEqual(await read(store, request('/', { 'Accept-Encoding': 'gzip' })), 'encoding')
  strictEqual(await read(store, request('/', { 'accept-encoding': 'br' })), undefined)
  strictEqual(await read(store, request()), undefined)

  await write(store, request(), response(), ['no vary'])
  // Two names are more specific than one, however long the names are
  await write(store, request(), response({ vary: { te: ['trailers', 'gzip'], dnt: '1' } }), ['both'])
  // The request did not have the header
  await write(store, request(), response({ vary: { 'accept-encoding': null } }), ['no encoding'])

  strictEqual(await read(store, request('/', headers)), 'both')
  strictEqual(await read(store, request('/', { ...headers, te: 'trailers' })), 'encoding')
  strictEqual(await read(store, request('/', { 'accept-encoding': 'br' })), 'no vary')
  strictEqual(await read(store, request()), 'no encoding')

  // A store that has not seen these Vary header names finds the same entries
  const other = createStore(t, { keyPrefix })
  strictEqual(await read(other, request('/', headers)), 'both')
  strictEqual(await read(other, request()), 'no encoding')
})

test('does not use SCAN or KEYS to look up, write or delete', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  const store = createStore(t)

  const scanCalls = async () => {
    const stats = await redis.info('commandstats')
    return [...stats.matchAll(/cmdstat_(scan|keys):calls=(\d+)/g)].reduce((sum, [, , calls]) => sum + Number(calls), 0)
  }
  const before = await scanCalls()

  const key = request('/', { accept: 'application/json' })
  await write(store, key, response({ tags: ['foo'], vary: { accept: 'application/json' } }))
  strictEqual(await read(store, key), 'body')

  await store.deleteKeys([key])
  await store.delete(key)
  await store.deleteTags(['foo'])

  strictEqual(await scanCalls(), before)
})

test('uses a provided client and does not close it', async (t) => {
  await cleanValkey()
  const redis = new Redis({ db: 1 })
  t.after(() => redis.quit())
  const store = createStore(t, { client: redis })

  await write(store, request(), response())
  strictEqual(await read(store, request()), 'body')
  strictEqual(await redis.dbsize(), 1)

  await store.close()
  strictEqual(redis.status, 'ready')
})

test('a lookup sends one command and a write one script call', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  const store = createStore(t)
  const calls = (command: string) => commandCalls(redis, command)

  const varied = request('/varied', { accept: 'text/html' })
  await write(store, request(), response())
  await write(store, varied, response({ vary: { accept: 'text/html' } }))

  const lookups = await calls('hmget')
  await read(store, request())
  await read(store, request('/missing'))
  strictEqual(await calls('hmget'), lookups + 2)
  // The store has to learn the Vary header names of a URL once
  await read(store, request('/varied', { accept: 'text/plain' }))
  strictEqual(await calls('hmget'), lookups + 4)
  await read(store, varied)
  strictEqual(await calls('hmget'), lookups + 5)

  const scripts = await calls('evalsha')
  await write(store, request(), response({ tags: ['foo', 'bar'] }))
  strictEqual(await calls('evalsha'), scripts + 1)

  // Closing twice is fine
  await store.close()
})

test('prefixes every key, with keyPrefix or clientOpts.keyPrefix', async (t) => {
  await cleanValkey()

  for (const opts of [{ keyPrefix: 'a:' }, { keyPrefix: undefined, clientOpts: { keyPrefix: 'b:' } }]) {
    const store = createStore(t, opts)
    await write(store, request(), response({ tags: ['foo'] }))
    strictEqual(await read(store, request()), 'body')
  }

  deepStrictEqual((await getAllKeys()).map(key => key.slice(0, 2)).sort(), ['a:', 'a:', 'b:', 'b:'])
})

test('entries and tags expire, and a tag lists an entry for as long as it can exist', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  const store = createStore(t)

  const writeVariant = (encoding: string, ttl: number) =>
    write(store, request('/', { 'accept-encoding': encoding }), response({ ttl, tags: ['foo'], vary: { 'accept-encoding': encoding } }))
  // The server's clock can differ from this one by some milliseconds
  const between = (ttl: number, min: number, max: number) => ok(ttl > min && ttl <= max + 1000, `ttl ${ttl} is not in ${min}..${max}`)
  const fieldTtls = async (key: string) => {
    const fields = (await redis.hkeys(key)).filter(field => field !== 'names')
    return (await redis.call('HPTTL', key, 'FIELDS', fields.length, ...fields) as number[]).sort((a, b) => a - b)
  }

  await writeVariant('gzip', 60_000)
  await writeVariant('br', 10_000)
  // The same variant again, with a shorter life: its tag must not expire earlier
  await writeVariant('gzip', 30_000)

  const keys = (await getAllKeys()).sort()
  strictEqual(keys.length, 2)

  // The entries key expires with its longest entry, so that the volatile-*
  // eviction policies can evict it
  const [shortEntry, longEntry] = await fieldTtls(keys[0])
  between(shortEntry, 0, 10_000)
  between(longEntry, 20_000, 30_000)
  between(await redis.pttl(keys[0]), 50_000, 60_000)

  // The tags key must not be evicted by them, so only its fields expire
  const [shortTag, longTag] = await fieldTtls(keys[1])
  between(shortTag, 0, 10_000)
  between(longTag, 50_000, 60_000)
  strictEqual(await redis.pttl(keys[1]), -1)
})

test('a write that the server expires at once leaves the other variants listed', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  defineScripts(redis)
  const head: Head = { origin: ORIGIN, path: '/', tags: [], statusCode: 200, statusMessage: 'OK', headers: {}, cachedAt: 0, staleAt: 0, deleteAt: 0, cacheControlDirectives: {} }
  const writeVariant = (vary: Vary | undefined, deleteAt: number) =>
    writeEntry({ client: redis, keyPrefix: '' }, 'GET', { ...head, vary, deleteAt }, [])

  await writeVariant({ a: '1', b: '1' }, Date.now() + 10_000)
  // What a clock behind the server's makes of a response with a short life
  await writeVariant({ c: '1' }, Date.now() - 1000)

  const [key] = await getAllKeys()
  strictEqual(await redis.hget(key, 'names'), '\nGET:a,b\n')
})

test('deleteKeys deletes the entries of a method, delete those of the URL', async (t) => {
  await cleanValkey()
  const store = createStore(t)
  const variant = request('/', { accept: 'text/html' })

  const writeAll = async () => {
    await write(store, request(), response())
    await write(store, variant, response({ vary: { accept: 'text/html' } }), ['html'])
    await write(store, request('/', {}, 'OPTIONS'), response())
    await write(store, request('/other'), response())
  }

  await writeAll()
  await store.deleteKeys([request()])
  strictEqual(await read(store, request()), undefined)
  strictEqual(await read(store, variant), undefined)
  strictEqual(await read(store, request('/', {}, 'OPTIONS')), 'body')
  strictEqual(await read(store, request('/other')), 'body')

  await writeAll()
  await store.delete(request())
  strictEqual(await read(store, variant), undefined)
  strictEqual(await read(store, request('/', {}, 'OPTIONS')), undefined)
  strictEqual(await read(store, request('/other')), 'body')
  strictEqual((await getAllKeys()).length, 1)
})

test('deleting an entry deletes the entries that have all of its cache tags', async (t) => {
  await cleanValkey()
  const store = createStore(t)

  await write(store, request('/a'), response({ tags: ['x', 'y'] }))
  await write(store, request('/b'), response({ tags: ['x', 'y', 'z'] }))
  await write(store, request('/c'), response({ tags: ['x'] }))

  await store.delete(request('/a'))

  strictEqual(await read(store, request('/b')), undefined)
  strictEqual(await read(store, request('/c')), 'body')
})

test('deleteTags deletes the entries of its key prefix that have all the tags of an item', async (t) => {
  await cleanValkey()
  const store = createStore(t)
  const other = createStore(t)

  const writeAll = async () => {
    await write(store, request('/a'), response({ tags: ['x', 'y'] }))
    await write(store, request('/b'), response({ tags: ['y'] }))
    await write(store, request('/c'), response({ tags: ['z'] }))
    await write(store, request('/d'), response())
    await write(other, request('/a'), response({ tags: ['x', 'y'] }))
  }
  const cached = async () => {
    const paths = []
    for (const path of ['/a', '/b', '/c', '/d']) {
      if (await read(store, request(path))) paths.push(path)
    }
    return paths
  }

  await writeAll()
  await store.deleteTags([['x', 'y', '']])
  deepStrictEqual(await cached(), ['/b', '/c', '/d'])

  await writeAll()
  await store.deleteTags(['x', 'z'])
  deepStrictEqual(await cached(), ['/b', '/d'])

  await writeAll()
  await store.deleteTags([['y', 'z'], '', []])
  deepStrictEqual(await cached(), ['/a', '/b', '/c', '/d'])

  strictEqual(await read(other, request('/a')), 'body')
})

test('tracking cache remembers hits and misses until the URL changes', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  const keyPrefix = `${crypto.randomUUID()}:`
  const reader = createStore(t, { keyPrefix, tracking: true, maxCount: 2 })
  const writer = createStore(t, { keyPrefix })

  const lookups = () => commandCalls(redis, 'hmget')
  const readLocally = async (path?: string) => {
    const before = await lookups()
    const body = await read(reader, request(path))
    strictEqual(await lookups(), before, 'answered without a lookup')
    return body
  }

  // Not remembered: tracking is not enabled yet
  strictEqual(await read(reader, request()), undefined)
  await sleep(100)
  // Only the reader tracks
  strictEqual((await redis.call('CLIENT', 'LIST') as string).match(/ sub=1 /g)?.length, 1)

  strictEqual(await read(reader, request()), undefined)
  strictEqual(await readLocally(), undefined)

  await write(writer, request(), response(), ['v1'])
  await sleep(100)
  strictEqual(await read(reader, request()), 'v1')
  strictEqual(await readLocally(), 'v1')

  await write(writer, request(), response(), ['v2'])
  await sleep(100)
  strictEqual(await read(reader, request()), 'v2')

  await writer.delete(request())
  await sleep(100)
  strictEqual(await read(reader, request()), undefined)
  strictEqual(await readLocally(), undefined)

  // A change of one URL leaves the others remembered
  await write(writer, request('/a'), response(), ['a'])
  await write(writer, request('/b'), response(), ['b'])
  strictEqual(await read(reader, request('/a')), 'a')
  strictEqual(await read(reader, request('/b')), 'b')
  await write(writer, request('/a'), response(), ['a2'])
  await sleep(100)
  strictEqual(await readLocally('/b'), 'b')
  strictEqual(await read(reader, request('/a')), 'a2')

  // maxCount entries are remembered: a third one drops the one used first
  strictEqual(await read(reader, request('/b')), 'b')
  await write(writer, request('/c'), response(), ['c'])
  strictEqual(await read(reader, request('/c')), 'c')
  const before = await lookups()
  strictEqual(await read(reader, request('/a')), 'a2')
  strictEqual(await lookups(), before + 1)
})

test('both private tracking connections report errors to the store', async (t) => {
  const client = new Redis()
  t.after(() => client.quit())
  const main = client.duplicate()
  const subscriber = client.duplicate()
  t.mock.method(client, 'duplicate', () => main)
  t.mock.method(main, 'duplicate', () => subscriber)
  const errors: Error[] = []
  const store = createStore(t, { client, tracking: true, errorCallback: err => errors.push(err) })

  const readError = new Error('read connection')
  const subscriptionError = new Error('subscription')
  main.emit('error', readError)
  subscriber.emit('error', subscriptionError)
  await store.close()
  main.emit('error', new Error('closed'))
  deepStrictEqual(errors, [readError, subscriptionError])
})

test('stores sharing an injected client have independent tracking and immutable snapshots', async (t) => {
  const client = new Redis()
  t.after(() => client.quit())
  const listeners = ['ready', 'close'].map(event => client.listenerCount(event))
  const opts = { client, tracking: true, keyPrefix: crypto.randomUUID() }
  const first = createStore(t, opts)
  const second = createStore(t, opts)
  await sleep(100)
  const value = response({ headers: { example: ['original'] } })
  await write(second, request(), value, ['old'])
  await sleep(50)
  for (const store of [first, second]) {
    const result = await store.get(request())
    ok(result)
    result.body[0].fill(0)
    ok(Array.isArray(result.headers.example))
    result.headers.example[0] = 'changed'
    const hit = await store.get(request())
    deepStrictEqual(hit?.headers.example, ['original'])
    hit?.body[0].fill(0)
    strictEqual(await read(store, request()), 'old')
  }
  await write(second, request(), value, ['new'])
  await sleep(100)
  strictEqual(await read(first, request()), 'new')
  await Promise.all([first.close(), second.close()])
  deepStrictEqual(['ready', 'close'].map(event => client.listenerCount(event)), listeners)
  strictEqual(await client.ping(), 'PONG')
})

test('repeated tag headers purge all variants with one HDEL and report the outcome', async (t) => {
  const events: unknown[] = []
  const durations: number[] = []
  const client = new Redis()
  t.after(() => client.quit())
  const store = createStore(t, {
    client,
    meter: {
      createCounter: () => ({ add: (_, labels) => events.push(labels) }),
      createHistogram: () => ({ record: ms => durations.push(ms) }),
      createUpDownCounter: () => ({ add: () => fail('tracking is disabled') })
    }
  })
  for (const lang of ['en', 'fr']) {
    await write(store, request('/', { lang }), response({ headers: { 'cache-tag': ['private-name, b ', ' c, b'] }, vary: { lang } }))
  }
  const calls = await commandCalls(client, 'hdel')
  await store.deleteTags(['b'])
  strictEqual(await commandCalls(client, 'hdel'), calls + 1)
  strictEqual(await read(store, request('/', { lang: 'en' })), undefined)
  strictEqual(await read(store, request('/', { lang: 'fr' })), undefined)
  deepStrictEqual(events, [
    { operation: 'write', outcome: 'success' },
    { operation: 'write', outcome: 'success' },
    { operation: 'deleteTags', outcome: 'success' },
    { operation: 'get', outcome: 'miss' },
    { operation: 'get', outcome: 'miss' }
  ])
  strictEqual(durations.length, events.length)
  ok(durations.every(ms => ms >= 0))
})

test('a lookup does not remember what was invalidated while it was in flight', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  const keyPrefix = `${crypto.randomUUID()}:`
  const main = redis.duplicate()
  t.mock.method(redis, 'duplicate', () => main)
  const reader = createStore(t, { keyPrefix, client: redis, tracking: true })
  const writer = createStore(t, { keyPrefix })

  await write(writer, request(), response(), ['old'])
  await sleep(100)

  // The reply of the lookup is held back until the invalidation has arrived
  const hmgetBuffer = main.hmgetBuffer.bind(main)
  main.hmgetBuffer = (async (...args: Parameters<typeof hmgetBuffer>) => {
    const reply = await hmgetBuffer(...args)
    await write(writer, request(), response(), ['new'])
    await sleep(100)
    return reply
  }) as typeof hmgetBuffer
  strictEqual(await read(reader, request()), 'old')
  main.hmgetBuffer = hmgetBuffer

  strictEqual(await read(reader, request()), 'new')
})

test('tracking cache keeps working after connections are lost', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  const keyPrefix = `${crypto.randomUUID()}:`
  const reader = createStore(t, { keyPrefix, tracking: true })
  const writer = createStore(t, { keyPrefix })

  await sleep(100)

  // Kill the tracked connection and the invalidation subscriber in turn
  for (const killed of ['tracked', 'subscriber']) {
    await write(writer, request(), response(), [`before ${killed}`])
    await sleep(100)
    strictEqual(await read(reader, request()), `before ${killed}`)

    const clients = await redis.call('CLIENT', 'LIST') as string
    const line = clients.split('\n').find(line =>
      killed === 'tracked' ? line.includes('flags=t') : line.includes('cmd=subscribe')
    )
    ok(line, `no ${killed} connection found`)
    await redis.call('CLIENT', 'KILL', 'ID', line.match(/id=(\d+)/)![1])
    await sleep(10)

    // Invalidations are lost until the connection is back, so nothing is
    // answered from memory
    strictEqual(await read(reader, request()), `before ${killed}`)
    await write(writer, request(), response(), [`without ${killed}`])
    strictEqual(await read(reader, request()), `without ${killed}`)
    await sleep(500)

    // Tracking is enabled again: a value is remembered, and a write invalidates it
    strictEqual(await read(reader, request()), `without ${killed}`)
    const lookups = await commandCalls(redis, 'hmget')
    strictEqual(await read(reader, request()), `without ${killed}`)
    strictEqual(await commandCalls(redis, 'hmget'), lookups)
    await write(writer, request(), response(), [`after ${killed}`])
    await sleep(100)
    strictEqual(await read(reader, request()), `after ${killed}`)
  }
})

test('the manager pages through the keys, deletes single entries, and skips what a tag lists but is gone', async (t) => {
  await cleanValkey()
  const redis = new Redis()
  t.after(() => redis.quit())
  const keyPrefix = 'manager:'
  const store = createStore(t, { keyPrefix })
  const manager = new ValkeyCacheManager()
  t.after(() => manager.close())

  const variant = (path: string, encoding: string, tags?: string[]) =>
    write(store, request(path, { 'accept-encoding': encoding }), response({ tags, vary: { 'accept-encoding': encoding } }), [encoding])
  await Promise.all([
    variant('/tagged', 'gzip', ['foo', 'bar']),
    variant('/tagged', 'br', ['foo', 'bar']),
    write(store, request('/evicted'), response({ tags: ['foo', 'bar'] })),
    write(store, request('/untagged-later'), response({ tags: ['foo', 'bar'] })),
    variant('/untagged', 'gzip'),
    variant('/untagged', 'br'),
    // More keys than one SCAN returns
    ...Array.from({ length: 1500 }, (_, i) => write(store, request(`/filler/${i}`), response()))
  ])

  const entries: CacheEntry[] = []
  await manager.streamEntries(entry => entries.push(entry), keyPrefix)
  strictEqual(entries.length, 1506)
  const find = (path: string) => entries.filter(entry => entry.path === path)

  // The tags still list an entry that was evicted, and one written again without one of them
  await redis.del(`${keyPrefix}entries:{${find('/evicted')[0].id.slice(0, 32)}}`)
  await write(store, request('/untagged-later'), response({ tags: ['foo'] }))
  const [tagged, sibling] = find('/tagged')
  deepStrictEqual((await manager.getDependentEntries(tagged.id, keyPrefix)).map(entry => entry.id), [sibling.id])
  deepStrictEqual(await manager.getDependentEntries(find('/evicted')[0].id, keyPrefix), [])

  const [deleted, kept] = find('/untagged')
  await manager.deleteIds([deleted.id], keyPrefix)
  strictEqual(await manager.getResponseById(deleted.id, keyPrefix), null)
  ok(await manager.getResponseById(kept.id, keyPrefix))

  const calls = await commandCalls(redis, 'hgetall')
  await manager.deleteIds([tagged.id, sibling.id], keyPrefix)
  strictEqual(await commandCalls(redis, 'hgetall'), calls + 1)
  strictEqual(await manager.getResponseById(sibling.id, keyPrefix), null)

  // Closing twice is fine
  await manager.close()
})
