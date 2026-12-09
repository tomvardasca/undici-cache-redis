import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { createServer } from 'node:http'
import { once } from 'node:events'
import { Client, interceptors } from 'undici'
import { ValkeyCacheStore, ValkeyCacheManager } from '../index.ts'
import type { CacheEntry } from '../index.ts'
import { cleanValkey } from './helper.ts'
import type { AddressInfo } from 'node:net'

test('lists the other entries of the key prefix that have all the tags of an entry', async (t) => {
  await cleanValkey()

  let requestsToOrigin = 0

  const server = createServer((req, res) => {
    requestsToOrigin++
    res.setHeader('cache-control', 'public, s-maxage=100')
    res.setHeader('cache-tags', req.headers['cache-tags']!)
    res.end('asd')
  }).listen(0)

  await once(server, 'listening')
  t.after(() => server.close())

  const origin = `http://localhost:${(server.address() as AddressInfo).port}`

  const keyPrefix1 = 'foo:bar:1:'
  const store1 = new ValkeyCacheStore({
    clientOpts: { keyPrefix: keyPrefix1 },
    cacheTagsHeader: 'cache-tags'
  })
  {
    // Make requests from the first client
    const client = new Client(origin).compose(interceptors.cache({ store: store1 }))

    t.after(async () => {
      await store1.close()
      await client.close()
    })

    {
      const { statusCode } = await client.request({
        origin, method: 'GET', path: '/foo', headers: { 'cache-tags': 'tag1,tag2' }
      })
      assert.strictEqual(statusCode, 200)
    }

    {
      const { statusCode } = await client.request({
        origin, method: 'GET', path: '/bar', headers: { 'cache-tags': 'tag1,tag2,tag4' }
      })
      assert.strictEqual(statusCode, 200)
    }

    {
      const { statusCode } = await client.request({
        origin, method: 'GET', path: '/bak', headers: { 'cache-tags': 'tag1,tag3,tag5' }
      })
      assert.strictEqual(statusCode, 200)
    }
  }

  const keyPrefix2 = 'foo:bar:2:'
  const store2 = new ValkeyCacheStore({
    clientOpts: { keyPrefix: keyPrefix2 },
    cacheTagsHeader: 'cache-tags'
  })
  {
    // Make requests from the second client
    const client = new Client(origin).compose(interceptors.cache({ store: store2 }))

    t.after(async () => {
      await store2.close()
      await client.close()
    })

    {
      const { statusCode } = await client.request({
        origin, method: 'GET', path: '/baz', headers: { 'cache-tags': 'tag1,tag2' }
      })
      assert.strictEqual(statusCode, 200)
    }

    {
      const { statusCode } = await client.request({
        origin, method: 'GET', path: '/boa', headers: { 'cache-tags': 'tag2,tag1,tag6' }
      })
      assert.strictEqual(statusCode, 200)
    }
    {
      const { statusCode } = await client.request({
        origin, method: 'GET', path: '/boz', headers: { 'cache-tags': 'tag3,tag1,tag7' }
      })
      assert.strictEqual(statusCode, 200)
    }
  }

  assert.strictEqual(requestsToOrigin, 6)

  // Wait for redis to save the response
  await sleep(1000)

  // Getting all request from the manager
  const manager = new ValkeyCacheManager()
  t.after(() => manager.close())

  const allEntries: CacheEntry[] = []
  await manager.streamEntries(entry => allEntries.push(entry), '*')
  assert.strictEqual(allEntries.length, 6)

  const entry = allEntries.find(entry => entry.path === '/foo')!
  assert.strictEqual(entry.headers['cache-tags'], 'tag1,tag2')

  // Only the entries of the same key prefix, with at least the same tags
  const dependentEntries = await manager.getDependentEntries(entry.id, entry.keyPrefix)
  assert.deepStrictEqual(dependentEntries, [allEntries.find(entry => entry.path === '/bar')])
  assert.deepStrictEqual(dependentEntries[0].cacheTags, ['tag1', 'tag2', 'tag4'])

  const otherPrefixEntry = allEntries.find(entry => entry.path === '/baz')!
  assert.deepStrictEqual(
    await manager.getDependentEntries(otherPrefixEntry.id, otherPrefixEntry.keyPrefix),
    [allEntries.find(entry => entry.path === '/boa')]
  )
})
