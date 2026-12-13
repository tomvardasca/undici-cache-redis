import autocannon from 'autocannon'
import { fork } from 'node:child_process'
import { once } from 'node:events'

const paths = [
  '/api/products',
  '/api/products/category/electronics',
  '/api/stats',
  ...Array.from({ length: 500 }, (_, i) => `/api/products/${i + 1}`)
]

export async function withServer<T> (script: string, env: NodeJS.ProcessEnv, run: () => Promise<T>): Promise<T> {
  const child = fork(script, { env: { ...process.env, ...env } })
  const exited = once(child, 'exit')
  const stop = () => child.kill()
  process.once('exit', stop)
  try {
    return await Promise.race([
      exited.then(([code]) => { throw new Error(`${script} exited early (${code})`) }),
      once(child, 'message', { signal: AbortSignal.timeout(30000) }).then(run)
    ])
  } finally {
    process.off('exit', stop)
    child.kill()
    await exited
  }
}

export async function runProxyBenchmark (cacheType: string, port: number, scenario: string) {
  const url = `http://localhost:${port}`
  const env = { CACHE_TYPE: cacheType, PROXY_PORT: String(port), BACKEND_URL: 'http://localhost:3000' }
  return withServer('benchmarks/proxy-server.ts', env, async () => {
    if (cacheType !== 'none') {
      for (const path of paths) {
        const response = await fetch(url + path)
        if (!response.ok) throw new Error(`Warmup failed: ${path} returned ${response.status}`)
        await response.arrayBuffer()
      }
      const probe = await fetch(url + paths[0])
      await probe.arrayBuffer()
      if (probe.headers.get('x-proxy-cache') !== 'HIT') throw new Error('Cache warmup missed')
    }

    const result = await autocannon({
      url,
      connections: 10,
      pipelining: 1,
      duration: 30,
      requests: paths.map(path => ({ method: 'GET', path }))
    })
    if (result.errors || result.non2xx || !result.requests.total) {
      throw new Error(`${scenario}: ${result.errors} connection errors, ${result.non2xx} non-2xx responses`)
    }
    const { average, p99 } = result.latency
    const row = { scenario, reqPerSec: result.requests.average, avgMs: average, 'p97.5Ms': result.latency.p97_5, p99Ms: p99, requests: result.requests.total }
    console.log(row)
    return row
  })
}
