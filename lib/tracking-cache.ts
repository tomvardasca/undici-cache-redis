import lruMap from 'lru_map'
import type { LRUMap as LRUMapType } from 'lru_map'
import { normalizeHeaders, varyMatches } from './vary.ts'
import type { Headers, Vary } from './vary.ts'
import type { CacheKey, GetResult } from './types.ts'

// lru_map is a UMD module: Node does not see its named exports
const { LRUMap } = lruMap

/**
 * What the store answers a lookup with
 */
export type Result = GetResult & { body: Buffer[] }

interface CachedEntry {
  method: string
  vary?: Vary
  result: Result
  size: number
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

  constructor (opts: { maxCount?: number, maxSize?: number } = {}) {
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

    for (const [id, entry] of entries) {
      if (entry.result.deleteAt <= now) {
        this.#removeEntry(entries, id)
      } else if (entry.method === request.method && (!entry.vary || varyMatches(entry.vary, headers ??= normalizeHeaders(request.headers)))) {
        return entry.result
      }
    }

    if (entries.size === 0) this.#data.delete(groupKey)
  }

  /**
   * @param id replaces the entry of the group with the same id
   */
  set (groupKey: string, id: string, entry: Omit<CachedEntry, 'size'>): void {
    this.#misses.delete(groupKey)

    let entries = this.#data.get(groupKey)
    if (entries === undefined) {
      entries = new Map()
      this.#data.set(groupKey, entries)
    }
    if (entries.has(id)) this.#removeEntry(entries, id)

    let size = 0
    for (const chunk of entry.result.body) size += chunk.length
    entries.set(id, { ...entry, size })

    this.#count++
    this.#size += size

    // The least recently used groups go first
    while (this.#count > this.#maxCount || this.#size > this.#maxSize) {
      const evicted = this.#data.shift()![1]
      for (const id of evicted.keys()) this.#removeEntry(evicted, id)
    }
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

    for (const id of entries.keys()) this.#removeEntry(entries, id)
    this.#data.delete(groupKey)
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
    this.#count = 0
    this.#size = 0
  }

  #removeEntry (entries: Map<string, CachedEntry>, id: string): void {
    this.#count--
    this.#size -= entries.get(id)!.size
    entries.delete(id)
  }
}

export default TrackingCache
