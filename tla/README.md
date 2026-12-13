# TLA+ models

Four models of the rules that keep the store race-safe. A model checker runs every order of events the bounds allow and reports the first one that breaks a property.

```bash
cargo install tla-checker --version 0.24.11 --locked   # the `tla` binary, written in Rust
npm run test:tla
```

`check.ts` runs 30 checks in about 3 minutes. 10 run a model as the code is, and must pass. 20 switch on one mistake, and must break the property named in the table. A property that no mistake can break proves nothing, so each one has a mistake that breaks it.

## What is checked

| Model | Code | Property | Meaning |
| --- | --- | --- | --- |
| `Versions` | `version()`, `deleteGroup()`, `clear()` of `lib/tracking-cache.ts` | `VersionChanges` | An invalidation of a URL changes its version, also when the bounded map of versions was emptied in between. |
| | | `MapIsBounded` | The map never grows past its bound. |
| `Tags` | the scripts and `deleteTags()` of `lib/entries.ts` | `TagCoversEntry` | Every tag of a live entry lists it for at least as long as it lives. |
| | | `PurgeComplete` | A purge deletes every entry that had all its tags when it started and was not written again. |
| `Tracking` | `get()`, the writes, `#subscribe()` and `close()` of `lib/valkey-cache-store.ts` | `Coherent` | Memory holds what the server holds, except while an invalidation is on its way or a connection died and the store has not noticed. |
| | | `ReadYourWrites` | Memory never holds something older than an own write the server acknowledged. |
| | | `CacheOnlyWhenReady`, `ReadyMeansTracking` | Memory is only used while the server tracks the connection and redirects to the live subscriber. |
| | | `NothingAfterQuit` | Nothing is sent after the `QUIT` of `close()`. |
| | | `Recovers` (liveness) | When the connections stop dying, tracking comes back. |
| `Lookup` | `ucvSetEntry` and `findEntry()` of `lib/entries.ts`, `get()` of the store | `NamesComplete` | `names` lists the Vary header names of every live variant. |
| | | `LookupsAreRight` | A lookup during which nothing changed returns the most specific live variant of its request. |
| | | `MemoryIsRight` | A variant in memory is the most specific one for every request it matches. A remembered miss means the URL has nothing. |
| | | `KnownIsBounded` | The store trims its remembered name sets before the second lookup and when a lookup finishes. |

## Mistakes the models catch

| Model | `Bug` | Breaks |
| --- | --- | --- |
| `Versions` | `resetKeepsVersions`: emptying the map does not change the versions | `VersionChanges` |
| | `mapKeepsGrowing`: the map is never emptied | `MapIsBounded` |
| `Tags` | `entryBeforeTags`: a Cluster write stores the entry before its tags | `TagCoversEntry` |
| | `tagExpiryShrinks`: a write can shorten the life of a tag field | `TagCoversEntry` |
| | `purgeRemovesTagFields`: a purge removes the tag fields it read | `TagCoversEntry` |
| | `AllKeysEviction = TRUE`: the server evicts a tag key | `TagCoversEntry`, `PurgeComplete` |
| `Tracking` | `keepsOwnWrite`: a write does not invalidate the store's own memory | `ReadYourWrites` |
| | `remembersStaleLookup`: a lookup ignores the version check | `Coherent` |
| | `trustsCancelledSetup`: a reply of an old subscriber enables tracking | `ReadyMeansTracking` |
| | `disableKeepsMemory`: a dropped connection stops tracking and keeps memory | `CacheOnlyWhenReady` |
| | `keepsCacheOnMainClose`, `keepsCacheOnSubClose`: a dropped connection leaves memory in use | `ReadyMeansTracking` |
| | `resendsSubscribe`: the `SUBSCRIBE` of a dead subscriber is sent again on the next | `ReadyMeansTracking` |
| | `sendsAfterQuit`: a command is sent after `close()` | `NothingAfterQuit` |
| | `forgetsRedirectOnReconnect`: a reconnect does not set up tracking again | `Recovers` |
| `Lookup` | `expiredWriteResetsNames`: a write that is already expired rewrites `names` | `NamesComplete` |
| | `remembersLessSpecific`: memory keeps an entry that a more specific one can override | `MemoryIsRight` |
| | `sharesKnownNames`: a lookup reads its candidates after the reply, when other lookups changed them | `LookupsAreRight` |
| | `neverForgetsNames`: the remembered name sets are never trimmed | `KnownIsBounded` |

## Bounds

The checks are exhaustive inside these bounds, and say nothing outside them. They are model checks of finite models. Nothing here is a machine-checked proof for every size.

| Model | Bounds | States |
| --- | --- | --- |
| `Versions` | 3 URLs, a map of 2, 8 invalidations | 7,818 |
| `Tags`, standalone | 2 tags, 2 writers, clock 0 to 3 | 18,336 |
| `Tags`, Cluster | 2 tags, 1 writer, clock 0 to 2 | 118,215 |
| `Tags`, Cluster | 1 tag, 2 writers, clock 0 to 2 | 18,599 |
| `Tracking` | 3 writes, 2 connection deaths, 3 commands in flight | 343,092 |
| `Tracking`, liveness | 1 write, 2 connection deaths, 1 command in flight | 3,764 |
| `Lookup` | 3 variants, 2 request values, 1 lookup, 1 or 2 remembered name sets | 1,582 and 1,709 |
| `Lookup` | 2 variants, 1 request value, 2 lookups, 1 or 2 remembered name sets | 32,568 and 24,870 |

## What the models assume

- A script runs alone on the server, and a command of a connection runs after the earlier ones of that connection.
- The server sends one invalidation for a tracked key that changes, to the connection `CLIENT TRACKING` redirects to. A field that expires sends none.
- Clocks agree. Entries carry `deleteAt` and the store compares it with its own clock. On a Cluster a tag and its entry expire by the clocks of two nodes: if the tag's node runs ahead, a purge misses the entry for that long at the end of its life.
- One URL, one method and one entry id are enough: URLs only share the bounded version map (`Versions`), and entries only meet through the tag fields of their own id.
- `Lookup` treats tracking as ideal. `Tracking` checks how the store gets there.
- `HLEN` may count fields that expired and were not removed yet. `Lookup` checks both cases.

The models describe the code by hand. A change to the scripts, to `findEntry()`, to the tracking cache or to `#subscribe()` needs the same change here.

## Connection ownership

Each tracking store owns the connection whose redirect it sets. An injected standalone client supplies the settings for a duplicate. This keeps another store from taking over the redirect. The shared-client regression test checks this assumption against Valkey.

`close()` clears memory and cancels in-flight admissions before `QUIT`. `CacheOnlyWhenReady` also applies after close. The models treat response bytes as immutable and allow eviction. Tests check buffer isolation, oversized entries and batched purges.
