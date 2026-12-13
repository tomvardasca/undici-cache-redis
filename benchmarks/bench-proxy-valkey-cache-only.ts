import { runProxyBenchmark } from './benchmark-utils.ts'

export default function run () {
  return runProxyBenchmark('valkey', 3003, 'Valkey')
}

if (import.meta.main) await run()
