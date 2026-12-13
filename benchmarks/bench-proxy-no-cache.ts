import { runProxyBenchmark } from './benchmark-utils.ts'

export default function run () {
  return runProxyBenchmark('none', 3001, 'No cache')
}

if (import.meta.main) await run()
