// A structural subset keeps the optional OpenTelemetry API out of consumer dependencies.
type Labels = { operation: string, outcome: string }

export interface Meter {
  createCounter(name: string): { add(value: number, labels?: Labels): void }
  createHistogram(name: string, options: { unit: string }): { record(value: number, labels: Labels): void }
  createUpDownCounter(name: string, options: { unit: string }): { add(value: number): void }
}

export type Metrics = ReturnType<typeof createMetrics>

export function createMetrics (meter: Meter) {
  const events = meter.createCounter('undici.cache.events')
  const duration = meter.createHistogram('undici.cache.duration', { unit: 'ms' })
  const entries = meter.createUpDownCounter('undici.cache.memory.entries', { unit: '{entry}' })
  const bytes = meter.createUpDownCounter('undici.cache.memory.size', { unit: 'By' })

  return {
    // Avoid attribute hashing and clock reads on the hottest path.
    localHits: meter.createCounter('undici.cache.local.hits'),
    localMisses: meter.createCounter('undici.cache.local.misses'),
    report (operation: string, outcome: string, started?: number) {
      const labels = { operation, outcome }
      if (started !== undefined) duration.record(performance.now() - started, labels)
      events.add(1, labels)
    },
    resize (count: number, size: number) {
      if (count) entries.add(count)
      if (size) bytes.add(size)
    }
  }
}
