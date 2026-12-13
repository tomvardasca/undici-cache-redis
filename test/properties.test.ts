// Property tests. The first one runs random sequences of writes, lookups,
// deletes, purges and expirations against three stores that share one Valkey,
// two of them with client-side tracking, and compares every lookup with a
// model. The URLs, methods, Vary headers and tags come from a small space, so
// the operations collide.
//
//   VALKEY_ALLOW_FLUSH=1 FC_SEED=$RANDOM FC_NUM_RUNS=50 node --test test/properties.test.ts

import { test } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'
import fc from 'fast-check'
import { flushTestServer } from './helper.ts'
import { Redis } from 'iovalkey'
import ValkeyCacheStore from '../lib/valkey-cache-store.ts'
import { entriesKey, entryField, entryId, parseEntryId, parseEntriesKey, invalidatedEntriesKeys } from '../lib/keys.ts'
import { normalizeVary, normalizeHeaders, varyMatches } from '../lib/vary.ts'
import type { Headers, Vary } from '../lib/vary.ts'

// The default seed found a bug: the tracking cache served a less specific
// variant than the server would (write no Vary, write Vary x-a, read x-a).
const runs = (fallback: number) => ({
  numRuns: Number(process.env.FC_NUM_RUNS ?? fallback),
  seed: Number(process.env.FC_SEED ?? -1023308228)
})

const ORIGIN = 'http://properties.test'
const KEY_PREFIX = 'properties:'
const SHORT_TTL = 300
const LONG_TTL = 600_000
// Lookups never run this close to an expiration, where the clocks of the
// process and of the server could disagree
const CLOCK_MARGIN = 60
// Time for an invalidation to reach the other stores
const INVALIDATION_DELAY = 15

// Every combination of request headers. A lookup tries them all, in a random
// order: what a store remembers from one must not change the answer to another.
const headerValues = [undefined, '1', '2']
const allHeaders: Headers[] = headerValues.flatMap(a => headerValues.map(b => ({ ...(a && { 'x-a': a }), ...(b && { 'x-b': b }) })))
const headerOrder = fc.shuffledSubarray(allHeaders, { minLength: allHeaders.length })
// A response varies on none, one or both headers. null: the request did not have it.
const varyValue = fc.constantFrom('1', '1', '2', null)
const vary = fc.record({ 'x-a': varyValue, 'x-b': varyValue }, { requiredKeys: [] })
const tags = fc.subarray(['t1', 't2'])

/** A cached response */
interface Variant {
  path: string
  method: string
  vary?: Vary
  tags: string[]
  body: string
  deleteAt: number
}

/**
 * What the stores should hold. `tagged` has, for each tag, the time until
 * which it lists each variant.
 */
class Model {
  variants = new Map<string, Variant>()
  tagged = new Map<string, Map<string, number>>()
  writes = 0

  /** Waits until no expiration is too close to tell what the server did */
  async settle () {
    for (;;) {
      const now = Date.now()
      const times = [...this.variants.values()].map(variant => variant.deleteAt)
      for (const members of this.tagged.values()) times.push(...members.values())

      const close = times.filter(time => Math.abs(time - now) <= CLOCK_MARGIN)
      if (close.length === 0) return now
      await sleep(Math.max(...close) + CLOCK_MARGIN + 1 - now)
    }
  }

  live (now: number) {
    return [...this.variants.entries()].filter(([, variant]) => variant.deleteAt > now)
  }

  /** Deletes the variants listed by all the tags */
  purge (purgedTags: string[], now: number) {
    if (purgedTags.length === 0) return

    const [first, ...others] = purgedTags.map(tag => this.tagged.get(tag) ?? new Map<string, number>())
    for (const [id, until] of first) {
      if (until > now && others.every(members => (members.get(id) ?? 0) > now)) this.variants.delete(id)
    }
  }

  /** Deletes variants and, like the store, what shares all the tags of one */
  delete (ids: string[], now: number) {
    const deleted = ids.map(id => this.variants.get(id)!)
    for (const id of ids) this.variants.delete(id)
    for (const variant of deleted) this.purge(variant.tags, now)
  }
}

type Command = fc.AsyncCommand<Model, { stores: ValkeyCacheStore[] }>

const command = (name: string, run: Command['run']): Command => ({ check: () => true, run, toString: () => name })

const write = (store: number, path: string, method: string, varyValues: Vary, tags: string[], short: boolean) =>
  command(`write(${store}, ${method} ${path}, vary ${JSON.stringify(varyValues)}, tags ${tags}, ${short ? 'short' : 'long'})`, async (model, { stores }) => {
    const now = await model.settle()
    const deleteAt = now + (short ? SHORT_TTL : LONG_TTL)
    const body = `write ${++model.writes}`
    const vary = Object.keys(varyValues).length > 0 ? varyValues : undefined

    const stream = stores[store].createWriteStream(
      { origin: ORIGIN, path, method, headers: {} },
      { statusCode: 200, statusMessage: 'OK', headers: { 'cache-tag': tags.join(',') }, vary, cachedAt: now, staleAt: deleteAt, deleteAt, cacheControlDirectives: {} }
    )!
    stream.end(body)
    await once(stream, 'close')
    await sleep(INVALIDATION_DELAY)

    const id = JSON.stringify([path, method, normalizeVary(vary)])
    model.variants.set(id, { path, method, vary: normalizeVary(vary), tags, body, deleteAt })
    for (const tag of tags) {
      const members = model.tagged.get(tag) ?? new Map<string, number>()
      model.tagged.set(tag, members.set(id, Math.max(members.get(id) ?? 0, deleteAt)))
    }
  })

const get = (path: string, method: string, headerOrder: Headers[]) =>
  command(`get(${method} ${path}, ${JSON.stringify(headerOrder)})`, async (model, { stores }) => {
    const now = await model.settle()
    const variants = model.live(now)
      .map(([, variant]) => variant)
      .filter(variant => variant.path === path && variant.method === method)

    for (const headers of headerOrder) {
      // The live variants that match on the most headers. Any of them will do.
      const matching = variants.filter(variant => !variant.vary || varyMatches(variant.vary, headers))
      const specificity = (variant: Variant) => Object.keys(variant.vary ?? {}).length
      const most = Math.max(...matching.map(specificity))
      const expected = matching.filter(variant => specificity(variant) === most).map(variant => variant.body)

      for (const [i, store] of stores.entries()) {
        const result = await store.get({ origin: ORIGIN, path, method, headers: { ...headers } })
        const body = result && Buffer.concat(result.body).toString()
        const request = `${method} ${path} ${JSON.stringify(headers)}`

        if (expected.length === 0) {
          assert.equal(body, undefined, `store ${i} returned a deleted or expired response for ${request}`)
        } else {
          assert.ok(body !== undefined && expected.includes(body), `store ${i} returned ${body} for ${request}, expected ${expected.join(' or ')}`)
        }
      }
    }
  })

// delete() is for every method of the URL, deleteKeys() for one
const del = (store: number, path: string, method?: string) =>
  command(method ? `deleteKeys(${store}, ${method} ${path})` : `delete(${store}, ${path})`, async (model, { stores }) => {
    const now = await model.settle()
    const key = { origin: ORIGIN, path, method: method ?? 'GET' }

    await (method ? stores[store].deleteKeys([key]) : stores[store].delete(key))
    await sleep(INVALIDATION_DELAY)

    model.delete(model.live(now)
      .filter(([, variant]) => variant.path === path && (!method || variant.method === method))
      .map(([id]) => id), now)
  })

const deleteTags = (store: number, items: Array<string | string[]>) =>
  command(`deleteTags(${store}, ${JSON.stringify(items)})`, async (model, { stores }) => {
    const now = await model.settle()

    await stores[store].deleteTags(items)
    await sleep(INVALIDATION_DELAY)

    for (const item of items) model.purge([item].flat(), now)
  })

const expire = command('expire()', async () => { await sleep(SHORT_TTL) })

test('stores that share a server behave like the model', { timeout: 600_000 }, async (t) => {
  const redis = new Redis()
  const stores = [true, true, false].map(tracking => new ValkeyCacheStore({
    keyPrefix: KEY_PREFIX,
    cacheTagsHeader: 'cache-tag',
    tracking,
    errorCallback: (err) => { throw err }
  }))
  t.after(() => Promise.all([redis.quit(), ...stores.map(store => store.close())]))

  const store = fc.nat(stores.length - 1)
  const path = fc.constantFrom('/a', '/a', '/b')
  const method = fc.constantFrom('GET', 'GET', 'GET', 'OPTIONS')
  const short = fc.constantFrom(false, false, false, true)

  const writes = fc.tuple(store, path, method, vary, tags, short).map(args => write(...args))
  const gets = fc.tuple(path, method, headerOrder).map(args => get(...args))
  const commands = fc.commands([
    writes, writes, writes,
    gets, gets, gets,
    fc.tuple(store, path, fc.option(method, { nil: undefined })).map(args => del(...args)),
    fc.tuple(store, fc.array(fc.oneof(fc.constantFrom('t1', 't2'), tags), { maxLength: 2 })).map(args => deleteTags(...args)),
    fc.constant(expire)
  ], { maxCommands: 40, size: 'max' })

  await fc.assert(fc.asyncProperty(commands, async (cmds) => {
    // The stores clear their tracking caches when the server is flushed
    await flushTestServer(redis)
    await sleep(INVALIDATION_DELAY)

    await fc.asyncModelRun(() => ({ model: new Model(), real: { stores } }), cmds)

    // Whatever was run, every entry and every tag membership expires, and
    // `names` lists the method and Vary header names of every entry. An
    // entries key expires too. A tags key is removed with its last field.
    for (const key of await redis.keys('*')) {
      const { names, ...fields } = await redis.hgetall(key)
      for (const field in fields) {
        assert.notEqual((await redis.call('HPTTL', key, 'FIELDS', 1, field) as number[])[0], -1, `${field} of ${key} does not expire`)
      }

      if (key.includes('entries:')) {
        assert.notEqual(await redis.pttl(key), -1, `${key} does not expire`)
        for (const field in fields) {
          assert.ok(names.split('\n').includes(field.slice(0, field.lastIndexOf(':'))), `${field} is not listed in ${JSON.stringify(names)}`)
        }
      }
    }
  }), runs(40))
})

test('binary writes and local hits are isolated from caller mutations', { timeout: 60_000 }, async (t) => {
  const ready = Promise.withResolvers<void>()
  const totals = new Map<string, number>()
  let localHits = 0
  const keyPrefix = crypto.randomUUID()
  // A tracked writer's own invalidation can arrive after the write finishes.
  const writer = new ValkeyCacheStore({ keyPrefix, tracking: false })
  const store = new ValkeyCacheStore({
    keyPrefix,
    maxCount: 3,
    maxSize: 1024,
    meter: {
      createCounter: name => ({
        add (value, labels) {
          if (labels?.outcome === 'ready') ready.resolve()
          if (name === 'undici.cache.local.hits') localHits += value
        }
      }),
      createHistogram: () => ({ record () {} }),
      createUpDownCounter: name => ({ add: delta => totals.set(name, (totals.get(name) ?? 0) + delta) })
    }
  })
  t.after(() => Promise.all([store.close(), writer.close()]))

  await ready.promise
  const chunks = fc.oneof(
    fc.array(fc.uint8Array({ maxLength: 512 }), { minLength: 1, maxLength: 5 }),
    fc.tuple(fc.uint8Array({ minLength: 1023, maxLength: 1025 }))
  )
  let id = 0
  await fc.assert(fc.asyncProperty(chunks, fc.string(), async (parts, text) => {
    const key = { origin: ORIGIN, path: `/${id++}`, method: 'GET' }
    const now = Date.now()
    const stream = writer.createWriteStream(key, {
      statusCode: 200,
      statusMessage: 'OK',
      headers: { example: [text] },
      cachedAt: now,
      staleAt: now + LONG_TTL,
      deleteAt: now + LONG_TTL,
      cacheControlDirectives: { 'no-cache': ['example'] }
    })!
    const expected = Buffer.concat(parts)
    const before = localHits
    for (const part of parts) {
      const chunk = Buffer.from(part)
      await new Promise<void>((resolve, reject) => stream.write(chunk, err => err ? reject(err) : resolve()))
      chunk.fill(0)
    }
    stream.end()
    await once(stream, 'finish')
    for (let i = 0; i < 3; i++) {
      const result = await store.get(key)
      assert.ok(result)
      assert.deepEqual(result.body[0], expected)
      assert.deepEqual(result.headers.example, [text])
      assert.deepEqual(result.cacheControlDirectives['no-cache'], ['example'])
      result.body[0].fill(42)
      assert.ok(Array.isArray(result.headers.example))
      result.headers.example.push('changed')
      const names = result.cacheControlDirectives['no-cache']
      assert.ok(Array.isArray(names))
      names.push('changed')
    }
    assert.equal(localHits - before, expected.length <= 1024 ? 2 : 0)
    assert.ok((totals.get('undici.cache.memory.entries') ?? 0) <= 3)
    assert.ok((totals.get('undici.cache.memory.size') ?? 0) <= 1024)
  }), runs(50))
  await store.close()
  assert.equal(totals.get('undici.cache.memory.entries') ?? 0, 0)
  assert.equal(totals.get('undici.cache.memory.size') ?? 0, 0)
})

test('normalizeVary gives the same result for any order and case of the header names', () => {
  const vary = fc.dictionary(fc.constantFrom('a', 'B', 'c-d', 'E-f', 'constructor', '__proto__'), fc.oneof(fc.string(), fc.array(fc.string()), fc.constant(null)))

  fc.assert(fc.property(vary, fc.boolean(), (vary, upper) => {
    const shuffled = Object.fromEntries(Object.entries(vary).reverse().map(([name, value]) => [upper ? name.toUpperCase() : name.toLowerCase(), value]))
    assert.equal(JSON.stringify(normalizeVary(shuffled)), JSON.stringify(normalizeVary(vary)))
    assert.deepEqual(normalizeVary(normalizeVary(vary)), normalizeVary(vary))
  }), runs(200))
})

test('a request matches a Vary, and gets its field, exactly when it has the same header values', () => {
  const value = fc.oneof(fc.constantFrom('1', '2', ''), fc.array(fc.constantFrom('1', '2'), { maxLength: 2 }), fc.constant(undefined))
  const record = fc.record({ 'x-a': value, 'x-b': value, 'x-c': value })
  const names = fc.subarray<'x-a' | 'x-b' | 'x-c'>(['x-a', 'x-b', 'x-c'], { minLength: 1 })

  fc.assert(fc.property(record, record, names, (stored, requested, names) => {
    // What Undici stores as Vary: the request's values for the names, null when absent
    const vary = normalizeVary(Object.fromEntries(names.map(name => [name, stored[name] ?? null])))!
    const requestHeaders = normalizeHeaders(Object.fromEntries(Object.entries(requested).filter(([, value]) => value !== undefined)) as Headers)
    const same = names.every(name => JSON.stringify(stored[name] ?? null) === JSON.stringify(requested[name] ?? null))

    assert.equal(varyMatches(vary, requestHeaders), same)
    assert.equal(entryField('GET', names.join(','), vary) === entryField('GET', names.join(','), requestHeaders), same)
  }), runs(500))
})

test('ids and keys parse back to what they were built from', () => {
  const url = fc.record({ origin: fc.webUrl(), path: fc.webPath() })
  const names = fc.subarray(['accept', 'accept-encoding', 'x-a']).map(names => names.join(','))

  fc.assert(fc.property(fc.string(), url, fc.constantFrom('GET', 'OPTIONS', 'M-SEARCH'), names, fc.string(), (keyPrefix, url, method, names, value) => {
    const key = entriesKey(keyPrefix, url)
    const field = entryField(method, names, { accept: value, 'accept-encoding': value })
    const id = entryId(key, field)

    assert.deepEqual(parseEntryId(keyPrefix, id), { key, field })
    assert.deepEqual(parseEntriesKey(key), { keyPrefix, urlHash: id.slice(0, 32) })
    assert.deepEqual(invalidatedEntriesKeys(keyPrefix, `other,${key},${key.replace('entries:', 'tags:')}`), [key, key])
  }), runs(300))
})
