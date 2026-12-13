import { withServer } from './benchmark-utils.ts'
import noCache from './bench-proxy-no-cache.ts'
import memory from './bench-proxy-memory-cache.ts'
import valkey from './bench-proxy-valkey-cache-only.ts'
import tracking from './bench-proxy-valkey-cache-tracking.ts'

await withServer('example/server.ts', { PORT: '3000' }, async () => {
  const results = [await noCache(), await memory(), await valkey(), await tracking()]
  console.table(results.map(result => ({
    ...result,
    speedup: (result.reqPerSec / results[0].reqPerSec).toFixed(2)
  })))
})
