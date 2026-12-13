import { entryField } from './keys.ts'
import type { Metrics } from './metrics.ts'
import lruMap from 'lru_map'
import type { LRUMap as LRUMapType } from 'lru_map'
import { normalizeHeaders, varyMatches } from './vary.ts'
import type { Headers } from './vary.ts'
import type { CacheKey, GetResult } from './types.ts'

// lru_map is a UMD module: Node does not see its named exports
const { LRUMap } = lruMap

/**
 * What the store answers a lookup with
 */
export type Result = GetResult & { body: [Buffer] }

function copyFields<T extends object> (fields: T): T {
  const copy = { ...fields }
  for (const name in copy) {
    const value = copy[name]
    if (Array.isArray(value)) copy[name] = value.slice() as T[typeof name]
  }
  return copy
}

// Undici can pass response chunks directly to application code.
function copyResult (result: Result): Result {
  return {
    ...result,
    headers: copyFields(result.headers),
    vary: result.vary && copyFields(result.vary),
    cacheControlDirectives: copyFields(result.cacheControlDirectives),
    body: [Buffer.from(result.body[0])]
  }
}

interface CachedEntry {
  method: string
  result: Result
}

/**
 * What a process read from the server, by group: the key of a URL. A group is
 * dropped when the server says the key changed.
 */
class TrackingCache {
  /**
   * Entries by group, then by id
   */
  #data: LRUMapType<string, Map<string, CachedEntry>>

  #metrics?: Metrics

  #maxCount: number

  #maxSize: number

  #count = 0

  #size = 0

  /**
   * Groups known to have nothing cached, bounded so that misses for rarely
   * requested URLs can't grow without limit
   */
  #misses = new LRUMap<string, true>(10_000)

  /**
   * Invalidation counter. A lookup only stores its result if its group was
   * not invalidated while it was in flight, see version().
   */
  #invalidations = 0

  /**
   * The last invalidation of each recently invalidated group
   */
  #groupInvalidations = new Map<string, number>()

  /**
   * Invalidations of every group: on clear(), or when #groupInvalidations is
   * reset to stay bounded
   */
  #clearedAt = 0

  constructor (opts: { maxCount?: number, maxSize?: number, metrics?: Metrics } = {}) {
    this.#metrics = opts.metrics
    this.#maxCount = opts.maxCount ?? Infinity
    this.#maxSize = opts.maxSize ?? Infinity
    this.#data = new LRUMap(this.#maxCount + 1)
  }

  get count (): number {
    return this.#count
  }

  get size (): number {
    return this.#size
  }

  /**
   * Changes whenever the group is invalidated
   */
  version (groupKey: string): number {
    return Math.max(this.#clearedAt, this.#groupInvalidations.get(groupKey) ?? 0)
  }

  /**
   * A live entry of the group that matches the request
   */
  get (groupKey: string, request: CacheKey): Result | undefined {
    const entries = this.#data.get(groupKey)
    if (entries === undefined) return undefined

    const now = Date.now()
    let headers: Headers | undefined

    // Hashing costs more than a short scan. Try the first Vary shape on large groups.
    if (entries.size > 64) {
      const first = entries.values().next().value!
      const names = Object.keys(first.result.vary ?? {}).join(',')
      headers = normalizeHeaders(request.headers)
      const match = entries.get(entryField(request.method, names, headers))
      if (match && match.result.deleteAt > now) return copyResult(match.result)
    }

    for (const [id, entry] of entries) {
      if (entry.result.deleteAt <= now) {
        this.#removeEntry(entries, id)
      } else if (entry.method === request.method && (!entry.result.vary || varyMatches(entry.result.vary, headers ??= normalizeHeaders(request.headers)))) {
        return copyResult(entry.result)
      }
    }

    if (entries.size === 0) this.#data.delete(groupKey)
  }

  /**
   * @param id replaces the entry of the group with the same id
   */
  set (groupKey: string, id: string, entry: CachedEntry): void {
    this.#misses.delete(groupKey)

    const size = entry.result.body[0].length

    let entries = this.#data.get(groupKey)
    if (entries?.has(id)) this.#removeEntry(entries, id)
    if (size > this.#maxSize || this.#maxCount === 0) {
      if (entries?.size === 0) this.#data.delete(groupKey)
      this.#metrics?.report('memory', 'skipped')
      return
    }

    if (!entries) {
      entries = new Map()
      this.#data.set(groupKey, entries)
    }
    entries.set(id, { method: entry.method, result: copyResult(entry.result) })

    this.#resize(1, size)

    // The least recently used groups go first
    while (this.#count > this.#maxCount || this.#size > this.#maxSize) {
      const evicted = this.#data.shift()![1]
      this.#dropGroup(evicted)
      this.#metrics?.report('memory', 'evict')
    }
    this.#metrics?.report('memory', 'store')
  }

  deleteGroup (groupKey: string): void {
    if (this.#groupInvalidations.size >= 10_000) {
      this.#groupInvalidations.clear()
      this.#clearedAt = ++this.#invalidations
    }
    this.#groupInvalidations.set(groupKey, ++this.#invalidations)
    this.#misses.delete(groupKey)

    const entries = this.#data.get(groupKey)
    if (entries === undefined) return

    this.#data.delete(groupKey)
    this.#dropGroup(entries)
  }

  hasMiss (groupKey: string): boolean {
    return this.#misses.get(groupKey) !== undefined
  }

  setMiss (groupKey: string): void {
    this.#misses.set(groupKey, true)
  }

  clear (): void {
    this.#groupInvalidations.clear()
    this.#clearedAt = ++this.#invalidations
    this.#misses.clear()
    this.#data.clear()
    this.#resize(-this.#count, -this.#size)
  }

  #dropGroup (entries: Map<string, CachedEntry>): void {
    let size = 0
    for (const entry of entries.values()) size += entry.result.body[0].length
    this.#resize(-entries.size, -size)
  }

  #removeEntry (entries: Map<string, CachedEntry>, id: string): void {
    this.#resize(-1, -entries.get(id)!.result.body[0].length)
    entries.delete(id)
  }

  #resize (count: number, size: number): void {
    this.#count += count
    this.#size += size
    this.#metrics?.resize(count, size)
  }
}

export default TrackingCache
