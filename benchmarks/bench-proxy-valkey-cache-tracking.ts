import { runProxyBenchmark } from './benchmark-utils.ts'

async function benchmarkProxyRedisTrackingCache () {
  const result = await runProxyBenchmark({
    cacheType: 'redis-tracking',
    proxyPort: 3003,
    scenarioName: 'Redis Cache + Tracking Cache',
    needsWarmup: true,
    needsCacheCleanup: true
  })

  return result
}

if (import.meta.main) {
  benchmarkProxyRedisTrackingCache().catch(console.error)
}

export default benchmarkProxyRedisTrackingCache
