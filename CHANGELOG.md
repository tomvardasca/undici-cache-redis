# Changelog

## 2.0.0

See the [migration guide](./README.md#upgrade-notes) before deploying. Existing Valkey keys and response fields keep their format.

### Breaking changes

- Store purges reject on failure. Callers must handle errors even when they supply `errorCallback`.
- `maxEntrySize: 0` disables writes. The store rejects invalid limits at construction.
- Each tracked store creates two private connections when you supply a standalone client. You still own the original client.
- The store trims tag names and combines repeated response headers. Existing tag memberships keep their old spelling until expiry.

### Fixes

- Callers can reuse write buffers and modify local responses without corrupting cached data.
- Stores that share a client now receive independent invalidations. Both tracking connections report errors to `errorCallback`. Closing a store clears its local cache.
- A response larger than the local byte budget leaves other cached responses in place.
- Tag purges and manager deletions group variants by URL. Lookups bound the number of remembered `Vary` name sets.

### OpenTelemetry

Pass a [meter](./README.md#monitoring) to collect cache metrics. Use [`traceCache` and `cacheSpanAttributes`](./README.md#attributes-on-undici-http-spans) to add the lookup result and elapsed time to Undici HTTP spans. Both integrations are optional.

## 1.0.0

[Initial Valkey release](https://github.com/tomvardasca/undici-cache-redis/tree/undici-cache-valkey-v1.0.0) with per-response expiration, client-side tracking, tag purges and Cluster support.
