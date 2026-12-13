# undici-cache-valkey

Share cached HTTP responses across Node.js processes with [Undici](https://github.com/nodejs/undici) and [Valkey](https://valkey.io) 9.0 or later. Valkey expires each response independently. On a standalone server, [client-side tracking](#client-side-caching) lets each process serve repeat lookups from memory.

A local hit sends no commands. A Valkey lookup usually takes one `HMGET`. A write takes one script call, plus one per [cache tag](#cache-tags) on a [Cluster](#cluster).

[Version 2.0.0](./CHANGELOG.md#200) adds optional [OpenTelemetry metrics](#monitoring) and [Undici span attributes](#attributes-on-undici-http-spans). Read the [upgrade notes](#upgrade-notes) before moving from 1.0.0.

## Install

```bash
npm install undici@8 undici-cache-valkey@2
```

Undici 8 requires Node.js 22.19 or later. For Node.js 20.19 or 22.18, use the [Undici 7 install command](#requirements).

## Usage

Start Valkey 9 and the [example server](./example/README.md) on ports 6379 and 3000. Run this as an ES module:

```js
import { Agent, interceptors, request } from 'undici'
import { ValkeyCacheStore } from 'undici-cache-valkey'

const store = new ValkeyCacheStore({
  clientOpts: { host: 'localhost', port: 6379 },
  keyPrefix: 'my-app:',
  cacheTagsHeader: 'cache-tags',
  maxCount: 1000,
  maxSize: 64 * 1024 * 1024,
  maxEntrySize: 4 * 1024 * 1024
})
const dispatcher = new Agent().compose(interceptors.cache({ store }))

try {
  const { body } = await request('http://localhost:3000/api/products/1', { dispatcher })
  console.log(await body.json())
} finally {
  await dispatcher.close()
  await store.close()
}
```

In a service, reuse the dispatcher and store until shutdown. Consume the response body so Undici can finish the cache write. The origin sets `Cache-Control`. Undici decides when to reuse or revalidate a response.

## Options

| Option | Default | Behavior |
| --- | --- | --- |
| `clientOpts` | `{}` | Options for the iovalkey client. |
| `client` | | An existing iovalkey client. The store duplicates a standalone client for tracking. You close the original client. |
| `clusterUrl`, `startupNodes`, `clusterOptions` | | Connect to a Valkey Cluster. `clusterUrl` can be the configuration endpoint of AWS ElastiCache. |
| `keyPrefix` | `clientOpts.keyPrefix` or `''` | Prefix of every key. |
| `tracking` | `true` | Client-side caching. Not available with a cluster. |
| `maxCount`, `maxSize` | no limit | Maximum number of local responses and total bytes of their bodies, respectively. Remembered misses have a separate limit. |
| `maxEntrySize` | no limit | A limit in bytes. The store skips bodies at or above this size. Zero disables writes. |
| `cacheTagsHeader` | | Response header with the cache tags of a response, separated by commas. |
| `cacheErrorResponses` | `false` | Allow 5xx responses that Undici marks as cacheable. |
| `errorCallback` | logs the error | Reports store operation errors and errors from both private tracking connections. |
| `meter` | disabled | An application-owned [OpenTelemetry meter](#monitoring). |

## Monitoring

Pass an [OpenTelemetry](https://opentelemetry.io/docs/languages/js/instrumentation/#metrics) meter to enable metrics for one store. The package has no OpenTelemetry dependency. Omit `meter` to skip metric collection. You can enable tracing separately.

Configure your application's meter provider and exporter before creating the store. A default provider without an SDK discards measurements.

```js
import { metrics } from '@opentelemetry/api'
import { ValkeyCacheStore } from 'undici-cache-valkey'

const store = new ValkeyCacheStore({
  meter: metrics.getMeter('my-app')
})
```

| Instrument | What it measures |
| --- | --- |
| `undici.cache.local.hits` | Lookups that found a response in local memory, including responses that need revalidation. |
| `undici.cache.local.misses` | Lookups answered by a remembered empty URL. |
| `undici.cache.events` | Count by `operation` and `outcome` (below). |
| `undici.cache.duration` | Histogram in milliseconds by `operation` and `outcome` for Valkey lookups, writes and purges. Write timing starts after the body arrives. |
| `undici.cache.memory.entries` | Up/down counter of entries held locally. |
| `undici.cache.memory.size` | Up/down counter of local body bytes. Excludes metadata and remembered misses. |

Local lookups update a single counter without attributes. To calculate the store hit rate, divide local hits plus `get:hit` events by all local lookups plus all `get` events. Undici can revalidate a hit with the origin before serving it.

| `operation` | `outcome` |
| --- | --- |
| `get` | `hit`, `miss`, `error` |
| `write` | `success`, `error`, or a skip reason: `status`, `head`, `size`, `expired`, `vary` |
| `delete`, `deleteKeys`, `deleteTags` | `success`, `error` |
| `tracking` | `ready`, `disconnected`, `invalidate`, `flush`, `error` |
| `memory` | `store`, `evict`, `skipped` |

Stores sharing a meter contribute to the same totals. Metrics omit URLs, headers and tags. Call `store.close()` to release local counts. Your application owns SDK shutdown.

A lookup error counts separately and returns a miss to Undici. The store calls `errorCallback(err)` on failure. A failed write also fails its stream. Await purges and handle rejection. A multi-key purge can fail after some deletes succeed.

The existing `store.on('write', listener)` hook receives entry metadata when the write script succeeds.

### Attributes on Undici HTTP spans

To annotate existing HTTP client spans, configure `startSpanHook` on your application's `UndiciInstrumentation` and wrap the cache interceptor with `traceCache`. Register the instrumentation once. If you already have a start hook, merge `cacheSpanAttributes()` into the attributes it returns.

```js
import { UndiciInstrumentation } from '@opentelemetry/instrumentation-undici'
import { Agent, interceptors } from 'undici'
import { ValkeyCacheStore, cacheSpanAttributes, traceCache } from 'undici-cache-valkey'

const instrumentation = new UndiciInstrumentation({
  startSpanHook: cacheSpanAttributes
})
// Include instrumentation in your application's OpenTelemetry SDK setup.
const store = new ValkeyCacheStore()
const dispatcher = new Agent().compose(traceCache(interceptors.cache({ store })))
```

- `undici.cache.lookup`: `hit`, `miss`, `local-hit`, `local-miss`, `error` or `bypass`.
- `undici.cache.lookup.duration_ms`: time spent in the store before the network span starts. Omitted on bypass.

A `miss` means Valkey had no matching response. A `local-miss` means the process remembered an empty URL. A `bypass` means Undici dispatched without a store lookup. A `hit` or `local-hit` can still trigger revalidation. If the cache serves the entire response, Undici creates no network span. Use the counters to measure those hits.

The hook reads the lookup during synchronous network dispatch. Put `traceCache(...)` closest to the agent, before retry, redirect or other interceptors that can defer dispatch. Later attempts outside that dispatch may lack cache attributes. The hook adds no URLs, keys or tags.

## Cache tags

```js
// The origin answers with `cache-tags: product:42,products`
await store.deleteTags(['product:42'])

// Responses that have both tags
await store.deleteTags([['products', 'category:shoes']])
```

`store.delete(key)` deletes every response of the URL. Undici calls it after an unsafe request, for example a `POST`, to the URL. It also deletes the responses that have all the cache tags of a deleted response.

`deleteTags()` operates within the store's key prefix. Top-level items match independently. For example, `['a', 'b']` purges either tag and `[['a', 'b']]` requires both.

The store splits each header value on commas, trims whitespace and drops empty or duplicate tags. Tags are case-sensitive. See [Limits](#limits) for expiration and eviction rules.

## Client-side caching

With `tracking: true`, the store keeps the responses it reads in memory. Valkey records which URLs each process read and sends an invalidation when one changes, so a write, a delete or a purge in one process reaches every other process. The store also remembers the URLs that have nothing cached.

The store clears its memory when it loses one of its two connections. It trusts its memory again when tracking is restored.

Each tracking store owns two connections. One reads and writes entries. The other receives invalidations. When you pass a standalone `client`, the store duplicates it for both connections so each store has its own redirect. Set `tracking: false` to use the supplied connection directly. Cluster mode disables tracking automatically.

Set `maxCount` and `maxSize` to bound local storage. The store evicts all variants of the least recently used URL together. Bodies larger than `maxSize` bypass local storage. Valkey still stores them if they fit under `maxEntrySize`. Each store remembers up to 10,000 empty URLs separately.

Local hits return independent copies of response buffers and metadata. Copy time increases with body size. Measure your payloads with [the multi-process benchmark](./benchmarks/README.md#multi-process-store).

## Cluster

```js
const store = new ValkeyCacheStore({ clusterUrl: 'rediss://my-cluster.cache.amazonaws.com:6379' })
```

All the responses of a URL are in one key, so they are in one slot. Each tag is one key.

## Manager

`ValkeyCacheManager` connects to a standalone server. Use it for administrative tasks. Pass the prefix to each method. The manager ignores `clientOpts.keyPrefix`.

```js
import { ValkeyCacheManager } from 'undici-cache-valkey'

const manager = new ValkeyCacheManager({ clientOpts: { host: 'localhost' } })

const prefix = 'my-app:'
try {
  let id
  await manager.streamEntries((entry) => {
    id ??= entry.id
    console.log(entry.id, entry.statusCode)
  }, prefix)

  if (id) {
    const body = await manager.getResponseById(id, prefix)
    const related = await manager.getDependentEntries(id, prefix)
    console.log({ bodyLength: body?.length, related: related.length })
  }
} finally {
  await manager.close()
}
```

`streamEntries()` scans the whole keyspace and reads the bodies. Only this method accepts a glob such as `'*'` for every prefix. Use the exact `entry.keyPrefix` for other methods. `getResponseById()` decodes the body as UTF-8 and returns `null` if the entry is gone.

`manager.deleteIds([id], prefix)` can also delete other entries that share all the selected entry's tags.

## How it is stored

`{u}` is a hash of the origin and the path. `{t}` is a hash of a tag. Both are cluster hash tags.

| Key | Type | Content |
| --- | --- | --- |
| `entries:{u}` | hash | One field for each cached response of the URL. A field holds the head of the response as JSON, a newline and the body. It expires at the `deleteAt` of the response. The `names` field lists the method and `Vary` header names of the responses written to the key. |
| `tags:{t}` | hash | One field for each response written with the tag, named by the id of the response. It expires at the latest `deleteAt` the response was written with. |

The field of a response is `method:names:hash`. `names` are the header names of its `Vary`, and `hash` covers the values the request had for them. Each store remembers up to eight sets of names. A lookup reads the predicted fields and `names` in one `HMGET`. If `names` lists an unfamiliar set for this method, the store sends one more `HMGET`.

An `entries:{u}` key also expires as a whole, with its last field. The `volatile-*` policies can then evict it. A `tags:{t}` key has no expiration of its own, so they never evict it. Valkey removes it with its last field.

## Limits

- An `allkeys-*` policy can evict a `tags:{t}` key. Responses with that tag are then not purged by `deleteTags()`, until they are written again. Use a `volatile-*` policy, or `noeviction`, when you purge by tag.
- `deleteTags()` also deletes a response that was written again without the tag, while the old one could still exist.
- `delete()` and `deleteKeys()` read the responses of the URL to find their tags, bodies included.
- `deleteTags()` reads every member of the tag with one `HKEYS`.
- Keep application and Valkey clocks in sync. Each checks `deleteAt` against its own clock. On a Cluster, a fast tag node can expire a tag before the entry node expires its response. A purge during that interval misses the response.

## Upgrade notes

### From 1.0.0 to 2.0.0

Version 2 uses the same keys and response fields as 1.0.0. We tested reads and purges in both directions with a single comma-separated tag header. Check these settings before rollout:

| Change | Action |
| --- | --- |
| Purges can reject | Await `delete()`, `deleteKeys()` and `deleteTags()`. Propagate the error or catch it and retry as appropriate. The store still calls `errorCallback`. Some entries may already be gone when a purge fails. |
| Zero and invalid limits | Remove `maxEntrySize: 0` if you want unlimited writes. Zero now disables writes. Use non-negative safe integers or `Infinity` for all three limits. Invalid limits throw at construction. |
| Injected standalone clients | Budget two private connections per tracked store in addition to the client you supplied. Commands and connection events now run on the private clients. Use `errorCallback` to receive their errors. Close the store and the original client separately. Set `tracking: false` to reuse your connection directly. |
| Repeated or spaced tag headers | Version 2 trims each tag and combines repeated headers. Old memberships keep their original spelling until expiry. If purges must use normalized tags immediately, switch all readers, writers and purge jobs to a fresh `keyPrefix` together. |

Local hits return independent copies of response data. Check [throughput with your body sizes](./benchmarks/README.md#multi-process-store) if you serve large cached responses.

## Coming from undici-cache-redis

This package started as a fork of [undici-cache-redis](https://github.com/platformatic/undici-cache-redis) and uses [iovalkey](https://github.com/valkey-io/iovalkey).

- A response is one hash field that expires on the server (`HSETEX`, new in Valkey 9). There are no index keys and no key per response, so nothing needs a cleanup job.
- At 20% hits on `longtail` with tracking, the [benchmark](#benchmarks) sends 1.6 commands per request, down from 14.5.
- The sources are TypeScript. The package is an ES module with type declarations, and `require()` loads it too.
- Property tests, mutation testing and TLA+ models check the store. See [How it is verified](#how-it-is-verified).

What changes for callers:

- `RedisCacheStore` is `ValkeyCacheStore`. `RedisCacheManager` is `ValkeyCacheManager`.
- The keys are different. Responses stored by undici-cache-redis are not found, and expire on their own.
- Redis is not supported. Valkey 8 and older are not supported.
- `CacheKey.id` is gone. The id of an entry is derived from its URL, method and `Vary` values.
- `ValkeyCacheManager.subscribe()` and its `add-entry` and `delete-entry` events are gone. They needed one key per entry.
- The manager no longer deletes by tag across key prefixes, and `getDependentEntries()` only returns entries of the given prefix.

## How it is verified

| Method | What it covers | Result |
| --- | --- | --- |
| Tests on a real server | `npm test` runs 67 tests on Valkey 9. `npm run test:cluster` runs 5 on a 3-node Cluster. | CI runs standalone tests on Node.js 22 and 24 with Valkey 9.0 and 9.1. The Cluster job uses Node.js 24 and Valkey 9.1. |
| Several processes | 5 of those tests start processes that share one server. A write, a rewrite, a more specific variant and a purge in one process must reach the memory of every other. | Part of `npm test`. |
| Property tests ([fast-check](https://fast-check.dev)) | 40 random sequences of writes, lookups, deletes, purges and expirations run on three stores that share one server. Every lookup is compared with a model. Another 50 cases check binary chunks, response isolation and local memory accounting. Three more properties cover `Vary` normalization, `Vary` matching, and the key and id formats, with 200 to 500 cases each. | Found one bug: memory served a less specific variant than the server would. |
| Mutation testing ([Stryker](https://stryker-mutator.io)) | `npm run test:mutation` changes the code of `lib/` one place at a time. A test must fail for each change. | 90.08% of 665 changes were detected: 578 killed, 21 timed out, 52 survived, 14 had no test. The survivors are equivalent code, error logging, and guards that need control of the clock or of a dying connection. |
| TLA+ models | Four models of the race rules: the version check of the memory cache, cache tags, client-side tracking, and the lookup of a variant. `npm run test:tla` checks 14 properties over every order of events the bounds allow. | 30 of 30 checks. The 10 baseline runs pass. Each of the 20 injected mistakes breaks its expected property. |
| Types and lint | `npm run test:typescript` checks the library, tests, benchmarks and examples. `npm run lint` runs ESLint. | Clean. |
| The package | Installed the 2.0.0 tarball in clean projects. Checked hits across two stores, tag normalization, a manager listing and a purge. | Passed on Node.js 20.19 with Undici 7.30.5 and Node.js 24.14 with Undici 7.30.5 and 8.14.1. On Node.js 24, we checked 38 exported HTTP spans per Undici version, covering all six lookup outcomes. |

The models are bounded: [tla/README.md](./tla/README.md) lists the bounds, the mistakes and the assumptions. The mutation score is historical (commit `f18ce50`). It predates 2.0.0.

## Benchmarks

See the [OpenTelemetry and local lookup checks](./benchmarks/README.md#opentelemetry-and-local-lookup-checks). The earlier [comparison with 1.0.0](./benchmarks/README.md#comparison-with-100) measured the buffer isolation and deletion changes. Deleting 16 variants of one URL transferred 1.06 MB instead of 16.86 MB. With tracking, isolated response buffers cost 3% to 51% of throughput in the multi-process run. The single-process test of 512 variants per URL ran 3.2 times as fast.

### Historical results: 1.0.0 vs the Redis store

`benchmarks/pods.ts` measures store operations without HTTP. Four processes share one server, each with its own store and 16 operations in flight. The hit percentage selects lookups of preloaded URLs. The remaining operations depend on the workload.

**Use a disposable server.** `pods.ts` runs `FLUSHALL` before it seeds the data. See the [benchmark guide](./benchmarks/README.md) for commands and metric definitions.

| Workload | A request that is not a hit |
| --- | --- |
| `longtail` | asks for a new URL of its process, which is then cached |
| `refresh` | writes a replacement for a shared hot URL without a preceding lookup |
| `uncacheable` | asks for a URL whose responses are never cached |

The baseline is the Redis store this package started from (`@tomvardasca/undici-cache-redis`, commit `3973170`), on the same server and machine: Valkey 9.1, Node.js 24 in Docker, Apple M2 Pro. Each number is the mean of 2 interleaved rounds of 4 seconds. Rounds differ by 1% to 10%.

With client-side tracking, the default:

| Workload | Hits | Redis store req/s | This store req/s | Change | p99 ms, before / now | Commands sent per request, before / now |
| --- | --- | --- | --- | --- | --- | --- |
| longtail | 20% | 19,329 | 36,051 | x1.87 | 21.98 / 11.44 | 14.50 / 1.63 |
| longtail | 45% | 31,028 | 56,816 | x1.83 | 19.24 / 9.13 | 9.91 / 1.10 |
| longtail | 75% | 69,638 | 122,681 | x1.76 | 13.42 / 6.85 | 4.49 / 0.50 |
| longtail | 95% | 288,986 | 471,770 | x1.63 | 6.38 / 2.34 | 0.90 / 0.10 |
| refresh | 20% | 19,290 | 49,437 | x2.56 | 20.36 / 9.19 | 15.62 / 1.00 |
| refresh | 45% | 27,648 | 69,069 | x2.50 | 17.01 / 7.40 | 11.28 / 0.97 |
| refresh | 75% | 46,138 | 100,839 | x2.19 | 13.71 / 5.75 | 5.77 / 0.77 |
| refresh | 95% | 161,669 | 322,347 | x1.99 | 8.50 / 4.43 | 1.32 / 0.23 |
| uncacheable | 20% | 2,162,901 | 2,492,370 | x1.15 | under 0.01 | 0 / 0 |
| uncacheable | 45% | 2,142,873 | 2,489,252 | x1.16 | under 0.01 | 0 / 0 |
| uncacheable | 75% | 1,910,224 | 2,206,024 | x1.15 | under 0.01 | 0 / 0 |
| uncacheable | 95% | 1,794,614 | 2,215,906 | x1.23 | under 0.01 | 0 / 0 |

With `tracking: false`, `longtail` is x1.62 to x1.89 and `refresh` x1.60 to x2.39. `uncacheable` goes from x0.97 at 20% hits to x1.60 at 95%. At x0.97 this store measured 3% slower. Both stores send one command for a miss. One `refresh` round at 20% hits stalled while the host paused the server. Four clean reruns gave 54.6k to 56.8k req/s, against 19.1k to 21.6k for the Redis store.

`npm run bench` puts the store behind an HTTP proxy and loads it with [autocannon](https://github.com/mcollina/autocannon): 10 connections for 30 seconds. One run on the same machine:

| Proxy cache | req/s | p99 ms |
| --- | --- | --- |
| None | 621 | 33 |
| Undici memory cache | 16,498 | 4 |
| This store, `tracking: false` | 11,870 | 8 |
| This store, with tracking | 14,627 | 7 |

See [benchmarks/README.md](./benchmarks/README.md).

## Requirements

- Node.js 20.19 or later with Undici 7 or later. For Undici 7, run `npm install undici@7 undici-cache-valkey@2`. Undici 8 requires Node.js 22.19 or later.
- Valkey 9.0 or later. Allow `EVAL` and `EVALSHA` for writes. Standalone tracking also uses `CLIENT ID`, `CLIENT TRACKING` and `SUBSCRIBE` on `__redis__:invalidate`.

## Development

Node.js 22.18 or later runs the TypeScript sources directly. Use Node.js 24 to match the build environment.

**Use disposable Valkey instances.** The tests run `FLUSHALL` on localhost:6379. The Cluster tests clear every primary of the cluster selected by `CLUSTER_URL` (default `redis://127.0.0.1:7000`). A key prefix offers no protection.

```bash
npm ci
npm run valkey        # Valkey 9 and a 3-node cluster, with Docker
VALKEY_ALLOW_FLUSH=1 npm test
VALKEY_ALLOW_FLUSH=1 npm run test:cluster
npm run test:typescript   # type-checks everything
npm run test:tla      # model-checks the TLA+ models, needs tla-checker
VALKEY_ALLOW_FLUSH=1 npm run test:mutation # Stryker, about 90 minutes with one worker
npm run lint
npm run build         # JavaScript and type declarations in dist/
npm run bench         # the proxy benchmark
```

To reproduce a fast-check run on a disposable instance, set the seed and number of cases per property:

```bash
VALKEY_ALLOW_FLUSH=1 FC_SEED=38101 FC_NUM_RUNS=50 node --test test/properties.test.ts
```

[tla/](./tla/README.md) has the TLA+ models. They are checked with [tla-checker](https://github.com/fabracht/tla-rs), which installs with `cargo install tla-checker --version 0.24.11`.

### Publishing a release

1. Run `npm version --no-git-tag-version <version>` on a release branch. Update [the changelog](./CHANGELOG.md) and commit both package files with the docs.
2. Run the tests above, inspect `npm pack --dry-run` and install the tarball in a clean project. Merge after CI passes.
3. Check npm trusted publishing for `tomvardasca/undici-cache-redis`, workflow `publish-release.yml`, environment `main`.
4. Run [Publish release](https://github.com/tomvardasca/undici-cache-redis/actions/workflows/publish-release.yml) on `main`. Enter the committed version. Select **Release as pre-release** only for the `next` dist-tag. The workflow publishes to npm before creating the GitHub release and tag.
5. Check `npm view undici-cache-valkey dist-tags` and the GitHub tag `undici-cache-valkey-v<version>`. If only the GitHub release failed, create it at the published commit. npm versions are immutable.

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE).
