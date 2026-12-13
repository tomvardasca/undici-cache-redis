import { runProxyBenchmark } from './benchmark-utils.ts'

export default function run () {
  return runProxyBenchmark('memory', 3002, 'Undici memory')
}

if (import.meta.main) await run()
