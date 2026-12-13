// Multi-pod benchmark: several processes, each with its own store and
// tracking cache, share one server and the same hot URLs, like the replicas
// of a deployment. Prints one JSON line per workload and hit ratio.
//
//   node benchmarks/pods.ts --allow-flush [--host localhost] [--pods 4] [--concurrency 16]
//     [--duration 4] [--noise 100000] [--ratios 0.2,0.45,0.75,0.95]
//     [--workloads longtail,refresh,uncacheable] [--tracking on|off] [--lib path/to/another/version/index.js]
//     [--variants 1] [--body 2048]
//
// With --variants above 1, every hot URL has that many Vary variants and a
// lookup asks for one of them.
//
// Workloads, by what a request that is not a hit does:
//   longtail     a new URL of this pod, fetched and cached
//   refresh      a hot URL shared by every pod changed, and is cached again
//   uncacheable  a URL shared by every pod whose responses are never cached

import { parseArgs } from 'node:util'
import { fork } from 'node:child_process'
import { once } from 'node:events'
import { AsyncLocalStorage } from 'node:async_hooks'
import { resolve } from 'node:path'
import { Redis } from 'iovalkey'
import type ValkeyCacheStore from '../lib/valkey-cache-store.ts'

// Another version of the library takes other options, so its store is only
// known by the methods the benchmark calls
type Store = Pick<ValkeyCacheStore, 'get' | 'createWriteStream' | 'close'>
type StoreClass = new (opts: object) => Store

interface PodResult {
  ops: number
  hits: number
  lookups: number
  localLookups: number | null
  sent: number | null
  latencies: number[]
}

const { values: args } = parseArgs({
  options: {
    'allow-flush': { type: 'boolean', default: false },
    lib: { type: 'string', default: resolve(import.meta.dirname, '../index.ts') },
    host: { type: 'string', default: 'localhost' },
    pods: { type: 'string', default: '4' },
    concurrency: { type: 'string', default: '16' },
    duration: { type: 'string', default: '4' },
    noise: { type: 'string', default: '100000' },
    keys: { type: 'string', default: '1000' },
    ratios: { type: 'string', default: '0.2,0.45,0.75,0.95' },
    workloads: { type: 'string', default: 'longtail,refresh,uncacheable' },
    tracking: { type: 'string', default: 'on' },
    variants: { type: 'string', default: '1' },
    body: { type: 'string', default: '2048' },
    worker: { type: 'boolean', default: false },
    pod: { type: 'string', default: '0' }
  }
})

const workloads = args.workloads.split(',')
const ratios = args.ratios.split(',').map(Number)
if (!args['allow-flush']) throw new Error('This benchmark erases every database. Pass --allow-flush only for a disposable Valkey server.')
if (!['on', 'off'].includes(args.tracking) || workloads.some(name => !['longtail', 'refresh', 'uncacheable'].includes(name)) ||
    ratios.some(r => !(r >= 0 && r <= 1)) || !args.ratios.trim()) throw new Error('Invalid tracking mode, workloads or hit ratios')
for (const name of ['pods', 'concurrency', 'keys', 'variants', 'noise', 'body'] as const) {
  const value = Number(args[name])
  if (!Number.isSafeInteger(value) || value < (name === 'noise' || name === 'body' ? 0 : 1)) throw new Error(`Invalid --${name}`)
}
if (!(Number(args.duration) > 0 && Number.isFinite(Number(args.duration)))) throw new Error('Invalid --duration')

function fail (error: Error): never {
  console.error(error)
  process.exit(1)
}

const KEYS = Number(args.keys)
const VARIANTS = Number(args.variants)
const BODY = Buffer.alloc(Number(args.body), 'x')
const ORIGIN = 'http://bench.local'

// Half of the URLs vary on accept-encoding. With --variants they also all
// vary on accept-language.
const varyHeaders = (i: number, variant: number): Record<string, string> => ({
  ...(i % 2 === 0 ? { 'accept-encoding': 'gzip' } : undefined),
  ...(VARIANTS > 1 ? { 'accept-language': `l${variant}` } : undefined)
})

const cacheKey = (path: string, i: number, variant = 0) => ({
  origin: ORIGIN,
  method: 'GET',
  path,
  headers: { ...varyHeaders(i, variant), 'user-agent': 'bench' }
})

function cachedValue (i: number, variant: number) {
  const now = Date.now()
  const vary = varyHeaders(i, variant)
  return {
    statusCode: 200,
    statusMessage: 'OK',
    headers: { 'content-type': 'text/plain', 'cache-tags': `t${i % 10},all` },
    vary: Object.keys(vary).length > 0 ? vary : undefined,
    cachedAt: now,
    staleAt: now + 600_000,
    deleteAt: now + 600_000,
    cacheControlDirectives: {}
  }
}

async function write (store: Store, path: string, i: number, variant = 0) {
  const stream = store.createWriteStream(cacheKey(path, i, variant), cachedValue(i, variant))!
  stream.end(BODY)
  await once(stream, 'finish')
}

async function loadStore (): Promise<StoreClass> {
  const lib = await import(resolve(args.lib))
  return lib.ValkeyCacheStore ?? lib.RedisCacheStore ?? lib.default
}

// A store whose commands are attributed to the lookup that sent them, to
// know which lookups were answered from the pod's own memory
async function createCountingStore (RedisCacheStore: StoreClass, requestContext: AsyncLocalStorage<{ commands: number }>, counters: { sent: number }) {
  let sent = 0
  const redis = new Redis({ host: args.host, enableAutoPipelining: true })
  const counter: ProxyHandler<Redis> = {
    get (target, prop) {
      if (prop === 'duplicate') return (opts: Parameters<Redis['duplicate']>[0]) => new Proxy(target.duplicate(opts), counter)
      const value = Reflect.get(target, prop)
      if (typeof value !== 'function') return value
      return (...commandArgs: unknown[]) => {
        sent++
        counters.sent++
        const context = requestContext.getStore()
        if (context) context.commands++
        return value.apply(target, commandArgs)
      }
    }
  }
  const client = new Proxy(redis, counter)

  const opts = { tracking: args.tracking === 'on', cacheTagsHeader: 'cache-tags', errorCallback: fail }
  // clientOpts too: some versions connect their tracking subscriber with it
  const store = new RedisCacheStore({ ...opts, client, clientOpts: { host: args.host } })
  await store.get(cacheKey('/probe', 0))
  if (sent > 0) return { store, countsCommands: true }

  // This version doesn't support `client`
  await store.close().catch(() => {})
  redis.disconnect()
  return { store: new RedisCacheStore({ ...opts, clientOpts: { host: args.host } }), countsCommands: false }
}

async function worker () {
  const pod = Number(args.pod)
  const requestContext = new AsyncLocalStorage<{ commands: number }>()
  const counters = { sent: 0 }
  const { store, countsCommands } = await createCountingStore(await loadStore(), requestContext, counters)

  // Let tracking start
  await new Promise(resolve => setTimeout(resolve, 300))
  process.send!({ ready: true })

  process.on('disconnect', () => process.exit())
  let fresh = 0
  const workloads: Record<string, (i: number) => Promise<unknown>> = {
    longtail: async () => {
      const path = `/new/${pod}/${fresh++}`
      if (!await store.get(cacheKey(path, fresh))) await write(store, path, fresh)
    },
    refresh: async () => {
      const n = Math.floor(Math.random() * KEYS)
      await write(store, `/item/${n}`, n, Math.floor(Math.random() * VARIANTS))
    },
    uncacheable: async (i) => store.get(cacheKey(`/uncacheable/${i % KEYS}`, i))
  }

  process.on('message', async ({ workload, ratio, until }: { workload: string, ratio: number, until: number }) => {
    const latencies: number[] = []
    let ops = 0
    let hits = 0
    let lookups = 0
    let localLookups = 0
    counters.sent = 0

    await Promise.all(Array.from({ length: Number(args.concurrency) }, async () => {
      while (Date.now() < until) {
        const i = ops++
        const start = process.hrtime.bigint()
        if (Math.random() < ratio) {
          const context = { commands: 0 }
          const n = i % KEYS
          const result = await requestContext.run(context, () => store.get(cacheKey(`/item/${n}`, n, Math.floor(i / KEYS) % VARIANTS)))
          lookups++
          if (result) hits++
          if (context.commands === 0) localLookups++
        } else {
          await workloads[workload](i)
        }
        latencies.push(Number(process.hrtime.bigint() - start) / 1e6)
        // Yield like a server between requests: lookups answered from memory
        // only use microtasks
        if (i % 16 === 0) await new Promise(resolve => setImmediate(resolve))
      }
    }))

    process.send!({ ops, hits, lookups, localLookups: countsCommands ? localLookups : null, sent: countsCommands ? counters.sent : null, latencies })
  })
}

async function coordinator () {
  const RedisCacheStore = await loadStore()
  const admin = new Redis({ host: args.host })
  await admin.flushall()
  for (let i = 0; i < Number(args.noise); i += 10_000) {
    await Promise.all(Array.from({ length: Math.min(10_000, Number(args.noise) - i) }, (_, j) => admin.set(`noise:${i + j}`, 'x')))
  }

  // The hot URLs every pod requests
  const seeder = new RedisCacheStore({ clientOpts: { host: args.host }, tracking: false, cacheTagsHeader: 'cache-tags', errorCallback: fail })
  for (let i = 0; i < KEYS; i += 100) {
    for (let variant = 0; variant < VARIANTS; variant++) {
      await Promise.all(Array.from({ length: Math.min(100, KEYS - i) }, (_, j) => write(seeder, `/item/${i + j}`, i + j, variant)))
    }
  }
  await seeder.close()

  const pods = Array.from({ length: Number(args.pods) }, (_, pod) =>
    fork(import.meta.filename, [...process.argv.slice(2), '--worker', '--pod', String(pod)], { execArgv: ['--max-old-space-size=4096'] }))
  let finished = false
  for (const pod of pods) {
    pod.once('exit', (code, signal) => {
      if (!finished) fail(new Error(`pod exited (code ${code}, signal ${signal})`))
    })
  }
  await Promise.all(pods.map(pod => once(pod, 'message')))

  const commandCalls = async () => {
    const stats = await admin.info('commandstats')
    let total = 0
    for (const [, name, calls] of stats.matchAll(/cmdstat_([a-z|]+):calls=(\d+)/g)) {
      if (name !== 'info' && name !== 'flushall') total += Number(calls)
    }
    return total
  }

  const duration = Number(args.duration) * 1000
  for (const workload of workloads) {
    for (const ratio of ratios) {
      const before = await commandCalls()
      const until = Date.now() + duration
      const results = await Promise.all(pods.map(async (pod) => {
        pod.send({ workload, ratio, until })
        const [result] = await once(pod, 'message')
        return result as PodResult
      }))
      const calls = await commandCalls() - before

      const sum = (key: 'ops' | 'hits' | 'lookups' | 'localLookups' | 'sent') => results.reduce((total, result) => total + (result[key] ?? 0), 0)
      const ops = sum('ops')
      const latencies = results.flatMap(result => result.latencies).sort((a, b) => a - b)
      console.log(JSON.stringify({
        workload,
        ratio,
        ops: Math.round(ops / (duration / 1000)),
        p50: latencies[Math.floor(latencies.length * 0.5)],
        p99: latencies[Math.floor(latencies.length * 0.99)],
        hitRatio: sum('hits') / ops,
        lookupHitRatio: sum('hits') / sum('lookups'),
        localLookupRatio: results.every(result => result.localLookups !== null) ? sum('localLookups') / sum('lookups') : null,
        // Commands the server ran, including those run by scripts, and
        // commands the pods sent
        commandsPerRequest: calls / ops,
        sentPerRequest: results.every(result => result.sent !== null) ? sum('sent') / ops : null
      }))
    }
  }

  finished = true
  for (const pod of pods) pod.kill()
  await admin.quit()
}

(args.worker ? worker() : coordinator()).catch(fail)
