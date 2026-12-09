# undici-cache-valkey

A [Valkey](https://valkey.io) cache store for the cache interceptor of [Undici](https://github.com/nodejs/undici). It needs Valkey 9.0 or later.

It started as a fork of [undici-cache-redis](https://github.com/platformatic/undici-cache-redis). It uses [iovalkey](https://github.com/valkey-io/iovalkey).

- One command per lookup and one script call per write. On a Cluster a write sends one more for each cache tag.
- Responses expire on the server. The store never scans the keyspace.
- Client-side caching: a process answers repeated lookups from memory, and the server tells it when a URL changes.
- Cache tags: delete every response that has a tag.
- Valkey Cluster.

## Install

```bash
npm install undici-cache-valkey
```

## Usage

```js
import { Agent, interceptors, setGlobalDispatcher } from 'undici'
import { ValkeyCacheStore } from 'undici-cache-valkey'

const store = new ValkeyCacheStore({
  clientOpts: { host: 'localhost', port: 6379 },
  keyPrefix: 'my-app:',
  cacheTagsHeader: 'cache-tags'
})

setGlobalDispatcher(new Agent().compose(interceptors.cache({ store })))

// fetch() and undici.request() now use the cache
const response = await fetch('https://api.example.com/users/123')

await store.close()
```

## Options

| Option | Default | |
| --- | --- | --- |
| `clientOpts` | `{}` | Options for the iovalkey client. |
| `client` | | An iovalkey `Redis` or `Cluster` client to use. `close()` does not close it. |
| `clusterUrl`, `startupNodes`, `clusterOptions` | | Connect to a Valkey Cluster. `clusterUrl` can be the configuration endpoint of AWS ElastiCache. |
| `keyPrefix` | `clientOpts.keyPrefix` or `''` | Prefix of every key. |
| `tracking` | `true` | Client-side caching. Not available with a cluster. |
| `maxCount`, `maxSize` | no limit | Entries, and bytes of bodies, kept in the memory of the process by client-side caching. |
| `maxEntrySize` | no limit | Responses with a body of this size or larger are not stored. |
| `cacheTagsHeader` | | Response header with the cache tags of a response, separated by commas. |
| `cacheErrorResponses` | `false` | Store responses with status 500 or higher. |
| `errorCallback` | logs the error | Called with every error of the store. A failed lookup is a miss. |

## Cache tags

```js
// The origin answers with `cache-tags: product:42,products`
await store.deleteTags(['product:42'])

// Responses that have both tags
await store.deleteTags([['products', 'category:shoes']])
```

`store.delete(key)` deletes every response of the URL. Undici calls it after an unsafe request, for example a `POST`, to the URL. It also deletes the responses that have all the cache tags of a deleted response.

`deleteTags()` deletes the responses of the key prefix of the store.

A tag lists a response until the response expires. If the origin answers a URL again without one of its tags, a purge of that tag still deletes the response. A purge can delete too much. It does not leave a tagged response behind.

## Client-side caching

With `tracking: true`, the store keeps the responses it reads in memory. Valkey records which URLs each process read and sends an invalidation when one changes, so a write, a delete or a purge in one process reaches every other process. The store also remembers the URLs that have nothing cached.

The store clears its memory when it loses one of its two connections. It trusts its memory again when tracking is restored.

Client-side caching needs a standalone server. The store turns it off for a cluster.

## Cluster

```js
const store = new ValkeyCacheStore({ clusterUrl: 'rediss://my-cluster.cache.amazonaws.com:6379' })
```

All the responses of a URL are in one key, so they are in one slot. Each tag is one key.

## Manager

`ValkeyCacheManager` lists and deletes entries. It is meant for tools, not for the request path.

```js
import { ValkeyCacheManager } from 'undici-cache-valkey'

const manager = new ValkeyCacheManager({ clientOpts: { host: 'localhost' } })

// The key prefix is a glob pattern here. '*' lists the entries of every prefix.
await manager.streamEntries((entry) => {
  console.log(entry.id, entry.keyPrefix, entry.origin, entry.path, entry.cacheTags)
}, 'my-app:')

const body = await manager.getResponseById(id, 'my-app:')
const sameTags = await manager.getDependentEntries(id, 'my-app:')
await manager.deleteIds([id], 'my-app:')

await manager.close()
```

`streamEntries()` scans the whole keyspace. The other methods do not.

## How it is stored

`{u}` is a hash of the origin and the path. `{t}` is a hash of a tag. Both are cluster hash tags.

| Key | Type | Content |
| --- | --- | --- |
| `entries:{u}` | hash | One field for each cached response of the URL. A field holds the head of the response as JSON, a newline and the body. It expires at the `deleteAt` of the response. The `names` field lists the method and `Vary` header names of the responses written to the key. |
| `tags:{t}` | hash | One field for each response written with the tag, named by the id of the response. It expires at the latest `deleteAt` the response was written with. |

The field of a response is `method:names:hash`. `names` are the header names of its `Vary`, and `hash` covers the values the request had for them. A lookup computes the field for each set of names it has seen and reads them, with `names`, in one `HMGET`. A URL that varies on other names costs one more command, once for each process.

An `entries:{u}` key also expires as a whole, with its last field. The `volatile-*` policies can then evict it. A `tags:{t}` key has no expiration of its own, so they never evict it. Valkey removes it with its last field.

## Limits

- An `allkeys-*` policy can evict a `tags:{t}` key. Responses with that tag are then not purged by `deleteTags()`, until they are written again. Use a `volatile-*` policy, or `noeviction`, when you purge by tag.
- `deleteTags()` also deletes a response that was written again without the tag, while the old one could still exist.
- `delete()` and `deleteKeys()` read the responses of the URL to find their tags, bodies included.
- `deleteTags()` reads every member of the tag with one `HKEYS`.
- Clocks: a response is served until its `deleteAt` on the clock of the process, and removed at `deleteAt` on the clock of the server.

## Coming from undici-cache-redis

What is new:

- A response is one hash field that expires on the server (`HSETEX`, new in Valkey 9). There are no index keys and no key per response, so nothing needs a cleanup job.
- A lookup sends one command and a write one script call. At 20% hits the [benchmark](#benchmarks) sends 1.6 commands per request, down from 14.5.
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
| Tests on a real server | `npm test` runs 59 tests on Valkey 9. `npm run test:cluster` runs 5 on a 3-node Cluster. | CI runs them on Node.js 22 and 24, with Valkey 9.0 and 9.1. |
| Several processes | 5 of those tests start processes that share one server. A write, a rewrite, a more specific variant and a purge in one process must reach the memory of every other. | Part of `npm test`. |
| Property tests ([fast-check](https://fast-check.dev)) | 40 random sequences of writes, lookups, deletes, purges and expirations run on three stores that share one server. Every lookup is compared with a model. Three more properties cover `Vary` normalization, `Vary` matching, and the key and id formats, with 200 to 500 cases each. | Found one bug: memory served a less specific variant than the server would. |
| Mutation testing ([Stryker](https://stryker-mutator.io)) | `npm run test:mutation` changes the code of `lib/` one place at a time. A test must fail for each change. | 90.08% of 665 changes were detected: 578 killed, 21 timed out, 52 survived, 14 had no test. The survivors are equivalent code, error logging, and guards that need control of the clock or of a dying connection. |
| TLA+ models | Four models of the race rules: the version check of the memory cache, cache tags, client-side tracking, and the lookup of a variant. `npm run test:tla` checks 14 properties over every order of events the bounds allow. | 30 of 30 checks. 10 run a model as the code is. 20 switch on one mistake, and each breaks its property. No bug found in the code. |
| Types and lint | `npm run test:typescript` checks the library, tests, benchmarks and examples. `npm run lint` runs ESLint. | Clean. |
| The package | The 1.0.0 tarball was installed in an empty project and ran a miss, a hit, a hit in a second store, a purge and a manager listing through Undici. | Passed on Node.js 20.19 with Undici 7, and on 22.18 and 24 with Undici 8. |

The models are bounded: [tla/README.md](./tla/README.md) lists the bounds, the mistakes and the assumptions. The mutation score is from the commit that converted the package to TypeScript.

## Benchmarks

`benchmarks/pods.ts` measures the store without HTTP. Four processes share one server, each with its own store and 16 requests in flight. A request is a lookup, and a write when the lookup misses.

| Workload | A request that is not a hit |
| --- | --- |
| `longtail` | asks for a new URL of its process, which is then cached |
| `refresh` | asks for a hot URL that changed, which is cached again for every process |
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

With `tracking: false`, `longtail` is x1.62 to x1.89 and `refresh` x1.60 to x2.39. `uncacheable` goes from x0.97 at 20% hits to x1.60 at 95%. The x0.97 is a tie: both stores send one command for a miss. One `refresh` round at 20% hits stalled while the host paused the server. Four clean reruns gave 54.6k to 56.8k req/s, against 19.1k to 21.6k for the Redis store.

`node benchmarks/pods.ts --lib path/to/another/index.js` runs the same workloads on another version.

`npm run bench` puts the store behind an HTTP proxy and loads it with [autocannon](https://github.com/mcollina/autocannon): 10 connections for 30 seconds. One run on the same machine:

| Proxy cache | req/s | p99 ms |
| --- | --- | --- |
| None | 621 | 33 |
| Undici memory cache | 16,498 | 4 |
| This store, `tracking: false` | 11,870 | 8 |
| This store, with tracking | 14,627 | 7 |

See [benchmarks/README.md](./benchmarks/README.md).

## Requirements

- Node.js 20.19 or later. The package is an ES module. CommonJS code loads it with `require()`.
- Valkey 9.0 or later, with scripts (`EVALSHA`) allowed
- Undici 7 or later

## Development

The sources, tests, benchmarks and examples are TypeScript. Node.js 22.18 or later runs them directly, so only a release needs a build.

```bash
npm run valkey        # Valkey 9 and a 3-node cluster, with Docker
npm test
npm run test:cluster
npm run test:typescript   # type-checks everything
npm run test:tla      # model-checks the TLA+ models, needs tla-checker
npm run test:mutation # Stryker, about 90 minutes with one worker
npm run lint
npm run build         # JavaScript and type declarations in dist/
npm run bench         # the proxy benchmark
```

[tla/](./tla/README.md) has the TLA+ models. They are checked with [tla-checker](https://github.com/fabracht/tla-rs), which installs with `cargo install tla-checker --version 0.24.11`.

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE).
