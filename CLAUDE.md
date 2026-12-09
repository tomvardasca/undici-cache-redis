# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is `undici-cache-valkey`, a Valkey cache store for Undici's cache interceptor. It needs Valkey 9.0 or later: entries are hash fields with their own expiration (`HSETEX`).

### Core Architecture

- **ValkeyCacheStore** (lib/valkey-cache-store.ts): The cache store, implements Undici's cache store interface
- **ValkeyCacheManager** (lib/valkey-cache-manager.ts): Lists and deletes entries, for tools
- **TrackingCache** (lib/tracking-cache.ts): In-memory cache of the entries and misses a process read, kept valid by client-side tracking invalidations
- **lib/entries.ts**: Reads, writes and deletes entries, shared by the store and the manager. Holds the two Lua scripts.
- **lib/keys.ts**: The key layout, and the functions that build and parse keys, fields and ids
- **lib/vary.ts**: Vary normalization and matching
- **lib/types.ts**: The types of an Undici cache store, taken from Undici

### TypeScript

Everything is TypeScript. Node.js runs the files directly and removes the types, so:
- Use only syntax that can be erased: no enums, namespaces or parameter properties.
- Write the `.ts` extension in relative imports, and `import type` for types.
- `npm run build` writes the published JavaScript and declarations to `dist/`. Tests and benchmarks run the sources.

### Key Storage Patterns

`{u}` is a hash of origin + path and `{t}` a hash of a cache tag. Both are Cluster hash tags.

- `entries:{u}` - Hash with one field per response variant: head as JSON, a newline, the body. A field expires at its `deleteAt`. The `names` field lists the `method:names` of the variants written to the key.
- `tags:{t}` - Hash with one field per entry written with the tag, named by the entry id (`{u}:{field}`). A field lives at least as long as its entry. The key has no expiration of its own, so the `volatile-*` eviction policies never evict it.

The field of an entry is `method:names:hash`, built from the Vary header names and a hash of the request's values for them. A lookup computes the fields a request can match and reads them and `names` with one `HMGET`.

Rules that keep it race-safe:
- An entry is one field, written by one command. There is no index that can point at a missing value.
- Tag fields are only removed by expiration, and their expiration is only extended. A purge deletes every entry a tag lists, so it can delete an entry that was written again without the tag. It never leaves a tagged entry behind.
- A write or delete invalidates the process's own tracking cache before it sends anything.
- The tag fields of an entry are written before the entry: in the same script on a standalone server, in earlier script calls on a Cluster.
- The tracking cache only keeps an entry when no more specific variant can exist (`mostSpecific` of `findEntry`), because it does not see the other variants of the URL.

### TLA+ Models

`tla/` has four models of the rules above: `Versions` (the version check of the tracking cache), `Tags`, `Tracking` and `Lookup`. `tla/check.ts` runs each model as the code is, which must pass, and with one mistake switched on, which must break a named property. A change to the scripts, `findEntry()`, the tracking cache or `#subscribe()` needs the same change in the model. See tla/README.md.

## Development Commands

### Testing
```bash
# Run all tests (requires Valkey running)
npm test

# Start Valkey containers for testing
npm run valkey

# Run the cluster tests (requires the valkey-cluster container)
npm run test:cluster

# Type-check the library, tests, benchmarks and examples
npm run test:typescript

# Build the published package in dist/
npm run build

# Run mutation testing on lib/ (Stryker, about 90 minutes with one worker)
npm run test:mutation

# Model-check the TLA+ models in tla/ (needs `cargo install tla-checker --version 0.24.11`)
npm run test:tla
```

### Benchmarking
```bash
# Run the complete benchmark suite
npm run bench
```

The benchmark script automatically:
- Checks prerequisites (Node.js, dependencies, Valkey connection)
- Starts Valkey if needed: `npm run valkey`
- Starts the backend server if not already running
- Runs all three benchmark scenarios (No Cache, Memory Cache, Valkey Cache)
- Provides comprehensive performance comparison and analysis
- Cleans up all processes when finished

**Manual benchmarking** (for debugging):
```bash
# Start backend server manually
node example/server.ts

# Run individual benchmark scenarios
node benchmarks/bench-proxy-no-cache.ts      # No caching baseline
node benchmarks/bench-proxy-memory-cache.ts  # In-memory caching  
node benchmarks/bench-proxy-valkey-cache-only.ts   # Valkey caching
```

### Code Quality
```bash
# Run ESLint
npm run lint

# Fix ESLint issues automatically
npm run lint:fix
```

## Testing Setup

Tests require a running Valkey instance. The project includes Docker Compose configurations:
- `plain-valkey` on port 6379 (default test target)
- `valkey-cluster` on ports 7000-7002 (three-master cluster for `npm run test:cluster`)

Test helper functions are available in test/helper.ts:8 for Valkey cleanup and data compression utilities.

## Code Patterns

### Error Handling
Store methods catch errors and pass them to `opts.errorCallback` (default: log to console). A failed lookup is a miss. A failed write fails the write stream.

### Client-Side Tracking
Enabled by default on a standalone server (`tracking: false` disables it). Invalidations are redirected to a second connection. When either connection drops the tracking cache is cleared, and it is only used again once tracking is restored.

### Cache Tagging
`cacheTagsHeader` names the response header with the tags. `deleteTags()` reads the tag hashes and deletes the listed entries.

### Scripts
Writes go through scripts defined with `defineCommand`. `ucvSetEntry` writes the entry and, on a standalone server, its tag fields. On a Cluster the tag keys are in other slots, so `ucvTagEntry` writes each of them first. iovalkey does not know the Valkey 9 hash commands, so it can only route them to a Cluster node through the keys of a script.
