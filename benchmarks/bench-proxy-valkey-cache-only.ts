import { runProxyBenchmark } from './benchmark-utils.ts'

async function benchmarkProxyRedisOnlyCache () {
  const result = await runProxyBenchmark({
    cacheType: 'redis-only',
    proxyPort: 3003,
    scenarioName: 'Redis Cache',
    needsWarmup: true,
    needsCacheCleanup: true
  })

  return result
}

if (import.meta.main) {
  benchmarkProxyRedisOnlyCache().catch(console.error)
}

export default benchmarkProxyRedisOnlyCache
