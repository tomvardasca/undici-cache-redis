'use strict'

// Property tests. The first one runs random sequences of writes, lookups,
// deletes, purges and expirations against three stores that share one Valkey,
// two of them with client-side tracking, and compares every lookup with a
// model. The URLs, methods, Vary headers and tags come from a small space, so
// the operations collide.
//
//   FC_SEED=$RANDOM FC_NUM_RUNS=500 node --test test/properties.test.js

const { test } = require('node:test')
const assert = require('node:assert/strict')
const { once } = require('node:events')
const { setTimeout: sleep } = require('node:timers/promises')
const fc = require('fast-check')
const { Redis } = require('iovalkey')
const ValkeyCacheStore = require('../lib/valkey-cache-store.js')
const { entriesKey, entryField, entryId, parseEntryId, parseEntriesKey, invalidatedEntriesKeys } = require('../lib/keys.js')
const { normalizeVary, normalizeHeaders, varyMatches } = require('../lib/vary.js')

// The default seed found a bug: the tracking cache served a less specific
// variant than the server would (write no Vary, write Vary x-a, read x-a).
const runs = (fallback) => ({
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
const allHeaders = headerValues.flatMap(a => headerValues.map(b => ({ ...(a && { 'x-a': a }), ...(b && { 'x-b': b }) })))
const headerOrder = fc.shuffledSubarray(allHeaders, { minLength: allHeaders.length })
// A response varies on none, one or both headers. null: the request did not have it.
const varyValue = fc.constantFrom('1', '1', '2', null)
const vary = fc.record({ 'x-a': varyValue, 'x-b': varyValue }, { requiredKeys: [] })
const tags = fc.subarray(['t1', 't2'])

/**
 * What the stores should hold. A variant is a cached response. `tagged` has,
 * for each tag, the time until which it lists each variant.
 */
class Model {
  variants = new Map()
  tagged = new Map()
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

  live (now) {
    return [...this.variants.entries()].filter(([, variant]) => variant.deleteAt > now)
  }

  /** Deletes the variants listed by all the tags */
  purge (purgedTags, now) {
    if (purgedTags.length === 0) return

    const [first, ...others] = purgedTags.map(tag => this.tagged.get(tag) ?? new Map())
    for (const [id, until] of first) {
      if (until > now && others.every(members => members.get(id) > now)) this.variants.delete(id)
    }
  }

  /** Deletes variants and, like the store, what shares all the tags of one */
  delete (ids, now) {
    const deleted = ids.map(id => this.variants.get(id))
    for (const id of ids) this.variants.delete(id)
    for (const variant of deleted) this.purge(variant.tags, now)
  }
}

class Write {
  constructor (store, path, method, vary, tags, short) {
    Object.assign(this, { store, path, method, vary, tags, short })
  }

  check () { return true }

  async run (model, { stores }) {
    const now = await model.settle()
    const deleteAt = now + (this.short ? SHORT_TTL : LONG_TTL)
    const body = `write ${++model.writes}`
    const vary = Object.keys(this.vary).length > 0 ? this.vary : undefined

    const stream = stores[this.store].createWriteStream(
      { origin: ORIGIN, path: this.path, method: this.method, headers: {} },
      { statusCode: 200, statusMessage: 'OK', headers: { 'cache-tag': this.tags.join(',') }, vary, cachedAt: now, staleAt: deleteAt, deleteAt, cacheControlDirectives: {} }
    )
    stream.end(body)
    await once(stream, 'close')
    await sleep(INVALIDATION_DELAY)

    const id = JSON.stringify([this.path, this.method, normalizeVary(vary)])
    model.variants.set(id, { path: this.path, method: this.method, vary: normalizeVary(vary), tags: this.tags, body, deleteAt })
    for (const tag of this.tags) {
      const members = model.tagged.get(tag) ?? new Map()
      model.tagged.set(tag, members.set(id, Math.max(members.get(id) ?? 0, deleteAt)))
    }
  }

  toString () { return `write(${this.store}, ${this.method} ${this.path}, vary ${JSON.stringify(this.vary)}, tags ${this.tags}, ${this.short ? 'short' : 'long'})` }
}

class Get {
  constructor (path, method, headerOrder) {
    Object.assign(this, { path, method, headerOrder })
  }

  check () { return true }

  async run (model, { stores }) {
    const now = await model.settle()
    const variants = model.live(now)
      .map(([, variant]) => variant)
      .filter(variant => variant.path === this.path && variant.method === this.method)

    for (const headers of this.headerOrder) {
      // The live variants that match on the most headers. Any of them will do.
      const matching = variants.filter(variant => !variant.vary || varyMatches(variant.vary, headers))
      const specificity = variant => Object.keys(variant.vary ?? {}).length
      const most = Math.max(...matching.map(specificity))
      const expected = matching.filter(variant => specificity(variant) === most).map(variant => variant.body)

      for (const [i, store] of stores.entries()) {
        const result = await store.get({ origin: ORIGIN, path: this.path, method: this.method, headers: { ...headers } })
        const body = result && Buffer.concat(result.body).toString()
        const request = `${this.method} ${this.path} ${JSON.stringify(headers)}`

        if (expected.length === 0) {
          assert.equal(body, undefined, `store ${i} returned a deleted or expired response for ${request}`)
        } else {
          assert.ok(expected.includes(body), `store ${i} returned ${body} for ${request}, expected ${expected.join(' or ')}`)
        }
      }
    }
  }

  toString () { return `get(${this.method} ${this.path}, ${JSON.stringify(this.headerOrder)})` }
}

class Delete {
  constructor (store, path, method) {
    Object.assign(this, { store, path, method })
  }

  check () { return true }

  async run (model, { stores }) {
    const now = await model.settle()
    const key = { origin: ORIGIN, path: this.path, method: this.method ?? 'GET' }

    // delete() is for every method of the URL, deleteKeys() for one
    await (this.method ? stores[this.store].deleteKeys([key]) : stores[this.store].delete(key))
    await sleep(INVALIDATION_DELAY)

    model.delete(model.live(now)
      .filter(([, variant]) => variant.path === this.path && (!this.method || variant.method === this.method))
      .map(([id]) => id), now)
  }

  toString () { return this.method ? `deleteKeys(${this.store}, ${this.method} ${this.path})` : `delete(${this.store}, ${this.path})` }
}

class DeleteTags {
  constructor (store, items) {
    Object.assign(this, { store, items })
  }

  check () { return true }

  async run (model, { stores }) {
    const now = await model.settle()

    await stores[this.store].deleteTags(this.items)
    await sleep(INVALIDATION_DELAY)

    for (const item of this.items) model.purge([item].flat(), now)
  }

  toString () { return `deleteTags(${this.store}, ${JSON.stringify(this.items)})` }
}

class Expire {
  check () { return true }

  async run () {
    await sleep(SHORT_TTL)
  }

  toString () { return 'expire()' }
}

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

  const write = fc.tuple(store, path, method, vary, tags, short).map(args => new Write(...args))
  const get = fc.tuple(path, method, headerOrder).map(args => new Get(...args))
  const commands = fc.commands([
    write, write, write,
    get, get, get,
    fc.tuple(store, path, fc.option(method, { nil: undefined })).map(args => new Delete(...args)),
    fc.tuple(store, fc.array(fc.oneof(fc.constantFrom('t1', 't2'), tags), { maxLength: 2 })).map(args => new DeleteTags(...args)),
    fc.constant(new Expire())
  ], { maxCommands: 40, size: 'max' })

  await fc.assert(fc.asyncProperty(commands, async (cmds) => {
    // The stores clear their tracking caches when the server is flushed
    await redis.flushall()
    await sleep(INVALIDATION_DELAY)

    await fc.asyncModelRun(() => ({ model: new Model(), real: { stores } }), cmds)

    // Whatever was run, every entry and every tag membership expires, and
    // `names` lists the method and Vary header names of every entry. An
    // entries key expires too. A tags key is removed with its last field.
    for (const key of await redis.keys('*')) {
      const { names, ...fields } = await redis.hgetall(key)
      for (const field in fields) {
        assert.notEqual((await redis.call('HPTTL', key, 'FIELDS', 1, field))[0], -1, `${field} of ${key} does not expire`)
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

test('normalizeVary gives the same result for any order and case of the header names', () => {
  const vary = fc.dictionary(fc.constantFrom('a', 'B', 'c-d', 'E-f'), fc.oneof(fc.string(), fc.array(fc.string()), fc.constant(null)))

  fc.assert(fc.property(vary, fc.boolean(), (vary, upper) => {
    const shuffled = Object.fromEntries(Object.entries(vary).reverse().map(([name, value]) => [upper ? name.toUpperCase() : name.toLowerCase(), value]))
    assert.equal(JSON.stringify(normalizeVary(shuffled)), JSON.stringify(normalizeVary(vary)))
    assert.deepEqual(normalizeVary(normalizeVary(vary)), normalizeVary(vary))
  }), runs(200))
})

test('a request matches a Vary, and gets its field, exactly when it has the same header values', () => {
  const value = fc.oneof(fc.constantFrom('1', '2', ''), fc.array(fc.constantFrom('1', '2'), { maxLength: 2 }), fc.constant(undefined))
  const record = fc.record({ 'x-a': value, 'x-b': value, 'x-c': value })
  const names = fc.subarray(['x-a', 'x-b', 'x-c'], { minLength: 1 })

  fc.assert(fc.property(record, record, names, (stored, requested, names) => {
    // What Undici stores as Vary: the request's values for the names, null when absent
    const vary = normalizeVary(Object.fromEntries(names.map(name => [name, stored[name] ?? null])))
    const requestHeaders = normalizeHeaders(Object.fromEntries(Object.entries(requested).filter(([, value]) => value !== undefined)))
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
    const id = entryId(url, field)

    assert.deepEqual(parseEntryId(keyPrefix, id), { key, field })
    assert.deepEqual(parseEntriesKey(key), { keyPrefix, urlHash: id.slice(0, 32) })
    assert.deepEqual(invalidatedEntriesKeys(keyPrefix, `other,${key},${key.replace('entries:', 'tags:')}`), [key, key])
  }), runs(300))
})
