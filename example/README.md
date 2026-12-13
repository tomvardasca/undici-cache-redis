# Run the cache examples

The examples use a Fastify origin on port 3000 and Valkey 9 on port 6379. Use Node.js 24 and run the commands from the repository root.

**Use a disposable Valkey instance.** The examples share the empty key prefix. The advanced client deletes existing entries under that prefix before its concurrent request demo. The manager example also deletes entries.

## Start the services

```sh
npm ci
docker compose up -d plain-valkey
docker compose exec plain-valkey valkey-cli ping
npm run example:server
```

Wait for `PONG` from Valkey and the server's listening message. In a second terminal, check the origin:

```sh
curl -sS -D - -o /dev/null http://localhost:3000/api/products/1
```

Look for `Cache-Control: public, max-age=600` and `Cache-Tags: products,product:1`. The origin sets the freshness lifetime. The client sets `cacheTagsHeader: 'Cache-Tags'` to index the tags.

## Choose a client

| Command | What to look for |
| --- | --- |
| `npm run example:client` | Compares requests through an Undici agent and `fetch()`. It purges the `products` tag and requests the products again. |
| `npm run example:advanced` | Sends five concurrent requests to `/api/stats` on an empty cache. Concurrent misses can each reach the origin. Later requests reuse the cached response. |
| `node example/cache-manager-example.ts` | Lists entries, purges by tag, deletes selected IDs and reads a cached body. |

### How to check a hit

Undici adds an `Age` response header when it serves a cached response. Even `Age: 0` counts. This check works here because the example origin never sends `Age`. The header cannot distinguish a local hit from a Valkey hit.

Read the full body with `await response.json()` or `await response.text()`. For a response you want to discard, use `await body.dump()` with `undici.request()`. The cache write can still be in progress when the response headers arrive.

### How to check a purge

The basic client calls `await cacheStore.deleteTags(['products'])`. The next request for a product should reach the origin. Version 2 trims whitespace and combines repeated tag headers. If you still run 1.0.0 clients, send one comma-separated header without spaces. See [upgrade notes](../README.md#upgrade-notes) for existing entries.

The example server's `POST /api/admin/invalidate-cache` only echoes the requested tags. Its `PUT /api/products/:id` returns an `X-Cache-Invalidate` hint. The store does not process this header. For related URLs, call [deleteTags()](../README.md#cache-tags) in the application.

## Shut down

Stop the origin with Ctrl+C. If you started Valkey for this example, run:

```sh
docker compose stop plain-valkey
```

See [Monitoring](../README.md#monitoring) for local and Valkey hit counters. [Undici span attributes](../README.md#attributes-on-undici-http-spans) show why a request reached the origin. A fully cached response has no network span.
