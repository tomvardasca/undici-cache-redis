import { runProxyBenchmark } from './benchmark-utils.ts'

export default function run () {
  return runProxyBenchmark('tracking', 3003, 'Valkey with tracking')
}

if (import.meta.main) await run()
