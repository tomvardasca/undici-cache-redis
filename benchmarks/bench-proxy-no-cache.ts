import { runProxyBenchmark } from './benchmark-utils.ts'

async function benchmarkProxyNoCache () {
  const result = await runProxyBenchmark({
    cacheType: 'none',
    proxyPort: 3001,
    scenarioName: 'No Cache',
    needsWarmup: false,
    needsCacheCleanup: false
  })

  return result
}

if (import.meta.main) {
  benchmarkProxyNoCache().catch(console.error)
}

export default benchmarkProxyNoCache
