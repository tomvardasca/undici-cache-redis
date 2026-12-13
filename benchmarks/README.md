# Benchmark the cache

Use [pods.ts](./pods.ts) to measure store operations across processes. Use the [proxy suite](#http-proxy) to include HTTP and Undici. The [published measurements](../README.md#benchmarks) include the hardware and run settings.

**Use a disposable standalone Valkey 9 server.** `pods.ts` runs `FLUSHALL` on the selected host before each invocation. This deletes every database on that server, including unrelated keys. The proxy suite uses a new key prefix per process. Its entries expire on the server.

Run these commands from the repository root with Node.js 24 and Docker Compose. Check that port 6379 is free before starting the container.

```sh
npm ci
docker compose up -d plain-valkey
docker compose exec plain-valkey valkey-cli ping
```

Continue when Valkey returns `PONG`.

## Multi-process store

Start with a short run. Each line of output describes one workload at one target hit ratio.

```sh
node benchmarks/pods.ts --allow-flush --pods 2 --duration 1 --noise 1000 --ratios 0.45
```

For the full matrix, run each tracking mode separately:

```sh
node benchmarks/pods.ts --allow-flush --tracking on > tracking-on.jsonl
node benchmarks/pods.ts --allow-flush --tracking off > tracking-off.jsonl
```

The defaults use four processes, 16 concurrent operations per process, 1,000 hot URLs and 100,000 unrelated keys. Each combination runs for four seconds with 2,048-byte bodies. The same processes and database serve successive combinations within one invocation.

The target ratio selects a lookup of a preloaded URL. The other operations depend on `--workloads`:

| Workload | Other operation |
| --- | --- |
| `longtail` | Look up a new URL for this process and write it on a miss. |
| `refresh` | Write a replacement for a random shared hot URL. |
| `uncacheable` | Look up a shared URL that never gets a write. Tracking can answer repeated misses locally. |

### Read the JSON

| Field | Meaning |
| --- | --- |
| `ops` | Operations per second across all processes. A lookup followed by a write counts as one operation. |
| `p50`, `p99` | Median and 99th percentile latency in milliseconds across all operations. |
| `ratio`, `hitRatio` | Target fraction of hot lookups and observed hot hits divided by all operations. |
| `lookupHitRatio` | Fraction of hot lookups that returned an entry. |
| `localLookupRatio` | Fraction of hot lookups that sent no client command, including local misses. |
| `sentPerRequest` | Client command calls per operation. This is the command metric in the main README. |
| `commandsPerRequest` | Server command calls per operation from `INFO commandstats`, including commands inside scripts. Other clients can affect this number. |

A `null` client metric can mean the version lacks support for an injected client. Worker failures and store errors stop the benchmark with a nonzero exit code. Check `lookupHitRatio` before comparing throughput.

### Compare versions

Use `--lib /path/to/index.js` to load a different store. Keep the runner and server fixed. Run A, B, B, A and report both rounds. Use the same `--ratios`, `--duration`, `--pods`, `--concurrency` and `--body` for both versions.

Use `--keys 1000 --variants 4` to seed four variants per hot URL. Hot lookups rotate the language after each pass over the URLs. Refresh writes select the URL and variant independently.

## HTTP proxy

Leave ports 3000–3003 free. The runner starts its own origin and proxy processes and stops them by process ID.

```sh
npm run bench
```

The runner starts the example origin and runs four scenarios in sequence. Autocannon uses 10 connections for 30 seconds per scenario. The cache scenarios warm up before measurement.

To run one scenario, start `npm run example:server` in a separate terminal first. Then run one command:

```sh
node benchmarks/bench-proxy-no-cache.ts
node benchmarks/bench-proxy-memory-cache.ts
node benchmarks/bench-proxy-valkey-cache-only.ts
node benchmarks/bench-proxy-valkey-cache-tracking.ts
```

The output reports average, p97.5 and p99 latency in milliseconds. Each cache scenario checks a warmed response before measurement. Connection errors and non-2xx responses fail the run.

Stop any origin you started manually. To stop the disposable server, run `docker compose stop plain-valkey`.

## OpenTelemetry and local lookup checks

These local checks used Node.js 24.14, Undici 7.28 and Valkey 9.1. The application supplied a meter from OpenTelemetry API 1.10.0 and SDK Metrics 3.1.2 with an in-memory exporter.

For the warm-hit test, two stores used separate prefixes. One supplied a meter. Eight concurrent Undici requests consumed every byte and changed the first byte of each response. The next request had to return the original content. No measured request reached the origin.

| Body | No meter, req/s | With meter, req/s |
| --- | ---: | ---: |
| 2 KiB | 107,560 | 107,736 |
| 64 KiB | 53,018 | 52,844 |

Medians of 24 windows per mode, 225 ms each, alternating off/on/on/off. The 12 paired comparisons ranged from −5.8% to +3.9% at 2 KiB and −2.4% to +2.1% at 64 KiB. Longer runs on this host varied substantially. These figures cover local hits. Remote calls also record histograms. Test with your own exporter.

Direct store lookups with 64 warmed variants of one URL and three-element array header values averaged 703k lookups/s, up from 138k before this pass. This was a targeted check of array matching with 2 KiB bodies, two 550 ms rounds per version. Single-string headers skip that comparison.

## Comparison with 1.0.0

These historical measurements compare an intermediate build with 1.0.0. They predate the optional meter, tracing and the hash and array matching changes. Use the [comparison procedure](#compare-versions) to measure 2.0.0 on your hardware. Baseline: fork commit `af5b172` (1.0.0 library). Both versions used the runner in this tree, Node.js 24.24 and Valkey 9.1 in Docker on the same machine. Each tracking mode ran in baseline, current, current, baseline order. Each cell ran for two seconds per round with the defaults above. Numbers are means of two runs. All hot lookups hit. Short runs have host and startup noise.

The baseline reuses response buffers. The current store copies them so a caller cannot change the next response. The cost is largest when most hits come from memory. With tracking off, throughput ranged from 13% below to 13% above baseline.

| Tracking | Workload | Target | 1.0.0 ops/s | Intermediate ops/s | Change | p99 ms, old / new | Sent/op, old / new |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| on | longtail | 20% | 27786 | 26940 | -3.0% | 14.679 / 14.427 | 1.664 / 1.675 |
| on | longtail | 45% | 54910 | 48612 | -11.5% | 9.224 / 10.631 | 1.103 / 1.106 |
| on | longtail | 75% | 119427.5 | 97260 | -18.6% | 7.015 / 9.763 | 0.500 / 0.499 |
| on | longtail | 95% | 450829.5 | 320183 | -29.0% | 3.010 / 5.283 | 0.100 / 0.101 |
| on | refresh | 20% | 56220 | 46366.5 | -17.5% | 8.169 / 9.956 | 0.996 / 0.995 |
| on | refresh | 45% | 62987 | 54824.5 | -13.0% | 7.690 / 10.459 | 0.973 / 0.975 |
| on | refresh | 75% | 95538.5 | 80766.5 | -15.5% | 7.537 / 8.125 | 0.763 / 0.767 |
| on | refresh | 95% | 314090 | 262901 | -16.3% | 4.486 / 5.652 | 0.228 / 0.227 |
| on | uncacheable | 20% | 2549268.5 | 1915497.5 | -24.9% | 0.002 / 0.003 | 0.001 / 0.001 |
| on | uncacheable | 45% | 2075230.5 | 1444554.5 | -30.4% | 0.002 / 0.003 | 0.000 / 0.000 |
| on | uncacheable | 75% | 2066116.5 | 1254945 | -39.3% | 0.003 / 0.003 | 0.000 / 0.000 |
| on | uncacheable | 95% | 2061273 | 1012619 | -50.9% | 0.002 / 0.004 | 0.000 / 0.000 |
| off | longtail | 20% | 32570 | 34051 | +4.5% | 14.107 / 12.721 | 1.802 / 1.802 |
| off | longtail | 45% | 51883.5 | 45288.5 | -12.7% | 8.799 / 11.754 | 1.550 / 1.548 |
| off | longtail | 75% | 67078.5 | 69879 | +4.2% | 7.534 / 7.260 | 1.250 / 1.252 |
| off | longtail | 95% | 120956.5 | 122915.5 | +1.6% | 5.066 / 4.702 | 1.050 / 1.050 |
| off | refresh | 20% | 53880 | 59409 | +10.3% | 8.720 / 8.291 | 1.000 / 1.000 |
| off | refresh | 45% | 72692 | 74098.5 | +1.9% | 8.046 / 7.178 | 1.000 / 1.000 |
| off | refresh | 75% | 100615 | 105122.5 | +4.5% | 5.746 / 5.503 | 1.000 / 1.000 |
| off | refresh | 95% | 129275.5 | 126436 | -2.2% | 4.804 / 4.590 | 1.000 / 1.000 |
| off | uncacheable | 20% | 206231.5 | 202446.5 | -1.8% | 2.811 / 2.857 | 1.000 / 1.000 |
| off | uncacheable | 45% | 167958 | 189930.5 | +13.1% | 3.405 / 2.997 | 1.000 / 1.000 |
| off | uncacheable | 75% | 171239 | 158541.5 | -7.4% | 3.065 / 3.568 | 1.000 / 1.000 |
| off | uncacheable | 95% | 158332 | 160839.5 | +1.6% | 3.547 / 3.453 | 1.000 / 1.000 |

### Focused checks

- Deleting 16 untagged variants of one URL with 64 KiB bodies transferred 16,856,031 bytes before grouping and 1,055,452 bytes after. These are deltas of `INFO stats` → `total_net_output_bytes` on an isolated server.
- For one URL with 512 warmed language variants and 2 KiB bodies, one process averaged 184k lookups/s before and 593k after. A single 2 KiB variant went from 2.99M to 1.79M. With one 64 KiB body the rate went from 2.85M to 340k. These are direct sequential `store.get()` calls, two 550 ms rounds per version on Node.js 24.14. The baseline returned the same buffer on each hit.
- One run of the HTTP suite with per-request logging removed: 555 req/s without a cache, 31,457 with Undici memory, 23,110 with Valkey and 28,893 with tracking. The corresponding p99 latencies were 35, 1, 4 and 2 ms. Use the same runner for comparisons.
