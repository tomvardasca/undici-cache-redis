// @ts-check
'use strict'

const { test } = require('node:test')
const { strictEqual, deepStrictEqual, ok, fail } = require('node:assert')
const { once } = require('node:events')
const { setTimeout: sleep } = require('node:timers/promises')
const { Redis } = require('iovalkey')
const ValkeyCacheStore = require('../lib/valkey-cache-store')
const { defineScripts, writeEntry } = require('../lib/entries.js')
const { getAllKeys, cleanValkey } = require('./helper.js')

const ORIGIN = 'http://test-origin-1'

/**
 * @param {import('node:test').TestContext} t
 * @param {import('../index.d.ts').ValkeyCacheStoreOpts} [opts]
 */
function createStore (t, opts) {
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

function response ({ ttl = 20_000, tags = [], vary = undefined, headers = {} } = {}) {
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

async function write (store, key, value, body = ['body']) {
  const writeStream = store.createWriteStream(key, value)
  for (const chunk of body) writeStream.write(chunk)
  writeStream.end()
  await once(writeStream, 'close')
}

/**
 * @returns {Promise<string | undefined>} the cached body
 */
async function read (store, key) {
  const result = await store.get(structuredClone(key))
  return result && Buffer.concat(result.body).toString()
}

test('does not cache server error responses by default', (t) => {
  const store = createStore(t)
  strictEqual(store.createWriteStream(request(), { ...response(), statusCode: 502 }), undefined)
})

test('can opt into caching server error responses', async (t) => {
  const store = createStore(t, { cacheErrorResponses: true })

  await write(store, request(), { ...response(), statusCode: 502 })
  strictEqual((await store.get(request())).statusCode, 502)
})

test('write stream fails when the write to valkey fails', async (t) => {
  const reportedErrors = []
  const store = createStore(t, {
    clientOpts: { port: 1, retryStrategy: () => null, maxRetriesPerRequest: 0 },
    errorCallback: err => {
      reportedErrors.push(err)
    }
  })
  const writeStream = store.createWriteStream(request(), response())
  writeStream.end(Buffer.from('body'))
  const [streamError] = await once(writeStream, 'error')

  deepStrictEqual(reportedErrors, [streamError])
  strictEqual(writeStream.destroyed, true)
})

test('returns what was stored', async (t) => {
  await cleanValkey()
  const store = createStore(t)

  strictEqual(await store.get(request()), undefined)

  const value = response({ headers: { etag: '"abc"', 'x-héader': 'vàlue\n' }, vary: { 'Accept-Encoding': 'gzip' } })
  const key = request('/', { 'accept-encoding': 'gzip' })
  const body = [Buffer.from([0, 255, 10, 13]), Buffer.from('second chunk\n')]
  await write(store, key, value, body)

  const { body: cachedBody, ...cached } = await store.get(key)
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
  const headers = { 'accept-encoding': 'gzip', 'accept-language': ['en', 'pt'], 'user-agent': 'test' }

  await write(store, request(), response({ vary: { 'accept-encoding': 'gzip' } }), ['encoding'])
  strictEqual(await read(store, request('/', headers)), 'encoding')
  strictEqual(await read(store, request('/', { 'Accept-Encoding': 'gzip' })), 'encoding')
  strictEqual(await read(store, request('/', { 'accept-encoding': 'br' })), undefined)
  strictEqual(await read(store, request()), undefined)

  await write(store, request(), response(), ['no vary'])
  await write(store, request(), response({ vary: { 'accept-language': ['en', 'pt'], 'accept-encoding': 'gzip' } }), ['both'])
  // The request did not have the header
  await write(store, request(), response({ vary: { 'accept-encoding': null } }), ['no encoding'])

  strictEqual(await read(store, request('/', headers)), 'both')
  strictEqual(await read(store, request('/', { ...headers, 'accept-language': 'en' })), 'encoding')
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
  const redis = new Redis()
  t.after(() => redis.quit())
  const store = createStore(t, { client: redis })

  await write(store, request(), response())
  strictEqual(await read(store, request()), 'body')

  await store.close()
  strictEqual(redis.status, 'ready')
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

  const writeVariant = (encoding, ttl) =>
    write(store, request('/', { 'accept-encoding': encoding }), response({ ttl, tags: ['foo'], vary: { 'accept-encoding': encoding } }))
  // The server's clock can differ from this one by some milliseconds
  const between = (ttl, min, max) => ok(ttl > min && ttl <= max + 1000, `ttl ${ttl} is not in ${min}..${max}`)
  const fieldTtls = async (key) => {
    const fields = (await redis.hkeys(key)).filter(field => field !== 'names')
    return (await redis.call('HPTTL', key, 'FIELDS', fields.length, ...fields)).sort((a, b) => a - b)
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
  const writeVariant = (vary, deleteAt) =>
    writeEntry({ client: redis, keyPrefix: '' }, 'GET', { origin: ORIGIN, path: '/', vary, tags: [], deleteAt }, [])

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
  await store.deleteTags([['x', 'y']])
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
  const reader = createStore(t, { keyPrefix, tracking: true })
  const writer = createStore(t, { keyPrefix })

  const lookups = async () => {
    const stats = await redis.info('commandstats')
    return Number(stats.match(/cmdstat_hmget:calls=(\d+)/)?.[1] ?? 0)
  }
  const readLocally = async () => {
    const before = await lookups()
    const body = await read(reader, request())
    strictEqual(await lookups(), before, 'answered without a lookup')
    return body
  }

  // Wait for tracking to be enabled
  await sleep(100)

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

    const clients = await redis.call('CLIENT', 'LIST')
    const line = clients.split('\n').find(line =>
      killed === 'tracked' ? line.includes('flags=t') : line.includes('cmd=subscribe')
    )
    ok(line, `no ${killed} connection found`)
    await redis.call('CLIENT', 'KILL', 'ID', line.match(/id=(\d+)/)[1])
    await sleep(500)

    // Tracking is enabled again, so a cached value is invalidated by a write
    ok((await redis.call('CLIENT', 'LIST')).includes('flags=t'))
    strictEqual(await read(reader, request()), `before ${killed}`)
    await write(writer, request(), response(), [`after ${killed}`])
    await sleep(100)
    strictEqual(await read(reader, request()), `after ${killed}`)
  }
})
