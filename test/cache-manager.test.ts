import assert from 'node:assert/strict'
import { test } from 'node:test'
import { once } from 'node:events'
import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { createServer } from 'node:http'
import { Client, interceptors } from 'undici'
import { ValkeyCacheManager, ValkeyCacheStore } from '../index.ts'
import type { CacheEntry } from '../index.ts'
import { cleanValkey } from './helper.ts'
import type { AddressInfo } from 'node:net'

test('invalidates response from cache manager', async (t) => {
  await cleanValkey()

  const keyPrefix = `${randomUUID()}:`

  // One manager serves every application: the key prefix is an argument of
  // its methods, and the one of its client options is ignored
  const manager = new ValkeyCacheManager({ clientOpts: { keyPrefix: 'ignored:' } })
  t.after(() => manager.close())

  let requestsToOrigin = 0

  const server = createServer((_, res) => {
    requestsToOrigin++
    res.setHeader('cache-control', 'public, s-maxage=20000')
    res.end('asd')
  }).listen(0)

  await once(server, 'listening')

  const store = new ValkeyCacheStore({
    clientOpts: { keyPrefix }
  })

  const origin = `http://localhost:${(server.address() as AddressInfo).port}`
  const client = new Client(origin).compose(interceptors.cache({ store }))

  t.after(async () => {
    server.close()
    await store.close()
    await client.close()
  })

  assert.strictEqual(requestsToOrigin, 0)

  {
    // Send initial request. This should reach the origin
    const { statusCode, body } = await client.request({
      origin, method: 'GET', path: '/'
    })
    assert.strictEqual(statusCode, 200)
    assert.strictEqual(requestsToOrigin, 1)

    const text = await body.text()
    assert.strictEqual(text, 'asd')
  }

  // Wait for redis to save the response
  await sleep(1000)

  {
    // Send second request that should be handled by cache
    const { statusCode, body, headers } = await client.request({
      origin, method: 'GET', path: '/'
    })
    assert.strictEqual(statusCode, 200)
    assert.strictEqual(requestsToOrigin, 1)

    const text = await body.text()
    assert.strictEqual(text, 'asd')
    assert.strictEqual(headers.age, '1')
  }

  const foundEntries: CacheEntry[] = []
  await manager.streamEntries(entry => {
    foundEntries.push(entry)
  }, keyPrefix)
  assert.strictEqual(foundEntries.length, 1)

  const foundEntity = foundEntries[0]
  assert.ok(foundEntity.id)

  await manager.deleteIds([foundEntity.id], keyPrefix)
  await sleep(1000)

  {
    // Send third request that should reach the origin again
    const { statusCode, body } = await client.request({
      origin, method: 'GET', path: '/'
    })
    assert.strictEqual(statusCode, 200)
    assert.strictEqual(requestsToOrigin, 2)

    const text = await body.text()
    assert.strictEqual(text, 'asd')
  }
})
