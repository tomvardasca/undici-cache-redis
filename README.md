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

- `RedisCacheStore` is `ValkeyCacheStore`. `RedisCacheManager` is `ValkeyCacheManager`.
- The keys are different. Responses stored by undici-cache-redis are not found, and expire on their own.
- Redis is not supported. Valkey 8 and older are not supported.
- `CacheKey.id` is gone. The id of an entry is derived from its URL, method and `Vary` values.
- `ValkeyCacheManager.subscribe()` and its `add-entry` and `delete-entry` events are gone. They needed one key per entry.
- The manager no longer deletes by tag across key prefixes, and `getDependentEntries()` only returns entries of the given prefix.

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
npm run lint
npm run build         # JavaScript and type declarations in dist/
```

[tla/](./tla/README.md) has TLA+ models of the tag, tracking and lookup rules. They are checked with [tla-checker](https://github.com/fabracht/tla-rs).

`node benchmarks/pods.ts` measures the store alone, with several processes that share one server. See [benchmarks/README.md](./benchmarks/README.md).

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE).
