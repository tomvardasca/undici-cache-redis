import { test } from 'node:test'
import assert from 'node:assert/strict'
import { entryField } from '../lib/keys.ts'
import TrackingCache from '../lib/tracking-cache.ts'
import type { Result } from '../lib/tracking-cache.ts'
import type { Vary } from '../lib/vary.ts'

const request = (headers = {}, method = 'GET') => ({ origin: 'http://test.com', path: '/', method, headers })

function entry ({ body = 'body', vary = undefined as Vary | undefined, method = 'GET', deleteAt = Date.now() + 10_000 } = {}) {
  // The cache only reads these fields of a result
  return { method, result: { statusCode: 200, vary, deleteAt, body: [Buffer.from(body)] } as Result }
}

test('returns the entry of the group that matches the method and the Vary values', () => {
  const cache = new TrackingCache()
  cache.set('group', 'gzip', entry({ body: 'gzip', vary: { 'accept-encoding': 'gzip' } }))
  cache.set('group', 'none', entry({ body: 'none', vary: { 'accept-encoding': null } }))
  cache.set('group', 'options', entry({ body: 'options', method: 'OPTIONS' }))

  const body = (...args: Parameters<typeof request>) => cache.get('group', request(...args))?.body.toString()
  assert.equal(body({ 'Accept-Encoding': 'gzip' }), 'gzip')
  assert.equal(body({}), 'none')
  assert.equal(body({ 'accept-encoding': 'br' }), undefined)
  assert.equal(body({}, 'OPTIONS'), 'options')
  assert.equal(cache.get('other', request()), undefined)
})

test('large groups also match variants with a different Vary shape', () => {
  const cache = new TrackingCache()
  for (let i = 0; i < 80; i++) {
    const vary = { lang: String(i) }
    cache.set('g', entryField('GET', 'lang', vary), entry({ vary, body: vary.lang }))
  }
  const vary = { encoding: 'gzip' }
  cache.set('g', entryField('GET', 'encoding', vary), entry({ vary, body: 'gzip' }))
  assert.equal(cache.get('g', request({ LANG: '79' }))?.body.toString(), '79')
  assert.equal(cache.get('g', request(vary))?.body.toString(), 'gzip')
  assert.equal(cache.get('g', request({ lang: '80' })), undefined)
})

test('an entry replaces the one with the same id', () => {
  const cache = new TrackingCache()
  cache.set('group', 'id', entry({ body: 'old' }))
  cache.set('group', 'id', entry({ body: 'newer' }))

  assert.equal(cache.get('group', request())?.body.toString(), 'newer')
  assert.equal(cache.count, 1)
  assert.equal(cache.size, 5)
})

test('an oversized response cannot evict other groups or leave an old variant', () => {
  const cache = new TrackingCache({ maxSize: 8 })
  cache.set('a', 'id', entry())
  cache.set('b', 'id', entry())
  cache.set('b', 'id', entry({ body: 'oversized' }))
  assert.ok(cache.get('a', request()))
  assert.equal(cache.get('b', request()), undefined)
  assert.equal(cache.size, 4)
})

test('drops the least recently used groups above maxCount or maxSize', () => {
  for (const opts of [{ maxCount: 3 }, { maxSize: 12 }]) {
    const cache = new TrackingCache(opts)
    for (const group of ['a', 'b', 'c']) cache.set(group, 'id', entry({ body: 'four' }))
    cache.get('a', request())
    cache.set('d', 'id', entry({ body: 'four' }))

    assert.equal(cache.count, 3)
    assert.equal(cache.size, 12)
    assert.equal(cache.get('b', request()), undefined)
    for (const group of ['a', 'c', 'd']) assert.ok(cache.get(group, request()), `group ${group} was dropped`)
  }
})

test('does not return expired entries, and drops them', () => {
  const cache = new TrackingCache()
  cache.set('group', 'id', entry({ deleteAt: Date.now() }))

  assert.equal(cache.get('group', request()), undefined)
  assert.equal(cache.get('group', request()), undefined)
  assert.equal(cache.count, 0)
  assert.equal(cache.size, 0)
})

test('deleteGroup drops the entries, the miss and the version of one group', () => {
  const cache = new TrackingCache()
  cache.set('a', 'id', entry())
  cache.set('b', 'id', entry())
  cache.setMiss('c')
  cache.setMiss('d')
  const versions = ['a', 'b', 'c', 'd'].map(group => cache.version(group))

  cache.deleteGroup('a')
  cache.deleteGroup('c')

  assert.equal(cache.get('a', request()), undefined)
  assert.ok(cache.get('b', request()))
  assert.equal(cache.count, 1)
  assert.equal(cache.size, 4)
  assert.deepEqual([cache.hasMiss('c'), cache.hasMiss('d')], [false, true])
  assert.deepEqual(['a', 'b', 'c', 'd'].map(group => cache.version(group) !== versions[['a', 'b', 'c', 'd'].indexOf(group)]), [true, false, true, false])
})

test('a write to a group forgets its miss', () => {
  const cache = new TrackingCache()
  cache.setMiss('group')
  cache.set('group', 'id', entry())

  assert.equal(cache.hasMiss('group'), false)
})

test('clear drops everything and changes every version', () => {
  const cache = new TrackingCache()
  cache.set('a', 'id', entry())
  cache.setMiss('b')
  cache.deleteGroup('c')
  const versions = [cache.version('a'), cache.version('b'), cache.version('c')]

  cache.clear()

  assert.equal(cache.get('a', request()), undefined)
  assert.equal(cache.hasMiss('b'), false)
  assert.deepEqual([cache.count, cache.size], [0, 0])
  for (const [i, group] of ['a', 'b', 'c'].entries()) assert.notEqual(cache.version(group), versions[i])
})

test('versions still change after the invalidations of many groups', () => {
  const cache = new TrackingCache()
  const version = cache.version('first')
  cache.deleteGroup('first')
  const invalidated = cache.version('first')
  assert.notEqual(invalidated, version)

  // The per-group versions are reset to stay bounded, here by the
  // invalidation of the group that was invalidated last
  for (let i = 0; i < 9_999; i++) cache.deleteGroup(`group ${i}`)
  const last = cache.version('group 9998')
  cache.deleteGroup('group 9998')
  assert.notEqual(cache.version('group 9998'), last)
  assert.ok(cache.version('first') >= invalidated)
  assert.notEqual(cache.version('never invalidated'), version)
})
