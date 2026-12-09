// @ts-check
'use strict'

const { LRUMap } = require('lru_map')
const { normalizeHeaders, varyMatches } = require('./vary.js')

/**
 * What a process read from the server, by group: the key of a URL. A group is
 * dropped when the server says the key changed.
 *
 * @typedef {import('./internal-types.d.ts').GetResult} GetResult
 * @typedef {{
 *  method: string
 *  vary?: Record<string, string | string[] | null>
 *  result: GetResult
 *  size: number
 * }} CachedEntry
 */
class TrackingCache {
  /**
   * Entries by group, then by id
   * @type {LRUMap<string, Map<string, CachedEntry>>}
   */
  #data

  /**
   * @type {number}
   */
  #maxCount

  /**
   * @type {number}
   */
  #maxSize

  #count = 0

  #size = 0

  /**
   * Groups known to have nothing cached, bounded so that misses for rarely
   * requested URLs can't grow without limit
   * @type {LRUMap<string, true>}
   */
  #misses = new LRUMap(10_000)

  /**
   * Invalidation counter. A lookup only stores its result if its group was
   * not invalidated while it was in flight, see version().
   */
  #invalidations = 0

  /**
   * The last invalidation of each recently invalidated group
   * @type {Map<string, number>}
   */
  #groupInvalidations = new Map()

  /**
   * Invalidations of every group: on clear(), or when #groupInvalidations is
   * reset to stay bounded
   */
  #clearedAt = 0

  /**
   * @param {{ maxCount?: number, maxSize?: number }} [opts]
   */
  constructor (opts = {}) {
    this.#maxCount = opts.maxCount ?? Infinity
    this.#maxSize = opts.maxSize ?? Infinity
    this.#data = new LRUMap(this.#maxCount + 1)
  }

  get count () {
    return this.#count
  }

  get size () {
    return this.#size
  }

  /**
   * Changes whenever the group is invalidated
   * @param {string} groupKey
   * @returns {number}
   */
  version (groupKey) {
    return Math.max(this.#clearedAt, this.#groupInvalidations.get(groupKey) ?? 0)
  }

  /**
   * A live entry of the group that matches the request
   * @param {string} groupKey
   * @param {import('./internal-types.d.ts').CacheKey} request
   * @returns {GetResult | undefined}
   */
  get (groupKey, request) {
    const entries = this.#data.get(groupKey)
    if (entries === undefined) return undefined

    const now = Date.now()
    let headers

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
   * @param {string} groupKey
   * @param {string} id replaces the entry of the group with the same id
   * @param {Omit<CachedEntry, 'size'>} entry
   * @returns {void}
   */
  set (groupKey, id, entry) {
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
      const evicted = this.#data.shift()[1]
      for (const id of evicted.keys()) this.#removeEntry(evicted, id)
    }
  }

  /**
   * @param {string} groupKey
   * @returns {void}
   */
  deleteGroup (groupKey) {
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

  /**
   * @param {string} groupKey
   * @returns {boolean}
   */
  hasMiss (groupKey) {
    return this.#misses.get(groupKey) !== undefined
  }

  /**
   * @param {string} groupKey
   * @returns {void}
   */
  setMiss (groupKey) {
    this.#misses.set(groupKey, true)
  }

  clear () {
    this.#groupInvalidations.clear()
    this.#clearedAt = ++this.#invalidations
    this.#misses.clear()
    this.#data.clear()
    this.#count = 0
    this.#size = 0
  }

  /**
   * @param {Map<string, CachedEntry>} entries
   * @param {string} id
   */
  #removeEntry (entries, id) {
    this.#count--
    this.#size -= /** @type {CachedEntry} */ (entries.get(id)).size
    entries.delete(id)
  }
}

module.exports = TrackingCache
