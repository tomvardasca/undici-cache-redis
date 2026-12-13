import { Redis } from 'iovalkey'
import type { RedisOptions } from 'iovalkey'
import { parseEntriesKey, parseEntryId } from './keys.ts'
import { parseEntry, taggedIds, deleteEntries, groupIds } from './entries.ts'
import type { Entry } from './entries.ts'

export interface ValkeyCacheManagerOpts {
  clientOpts?: RedisOptions
}

export interface CacheEntry {
  id: string
  keyPrefix: string
  origin: string
  path: string
  method: string
  statusCode: number
  headers: Record<string, string | string[]>
  cacheTags: string[]
  cachedAt: number
  staleAt: number
  deleteAt: number
}

/**
 * Lists and deletes the entries written by ValkeyCacheStore.
 */
class ValkeyCacheManager {
  #client: Redis

  constructor (opts?: ValkeyCacheManagerOpts) {
    // The methods take the key prefix: the client must not add one of its own
    this.#client = new Redis({ enableAutoPipelining: true, ...opts?.clientOpts, keyPrefix: '' })
  }

  /**
   * Calls back with every entry. This scans the whole keyspace.
   * @param keyPrefix a glob pattern, `*` for every prefix
   */
  async streamEntries (callback: (entry: CacheEntry) => Promise<unknown> | unknown, keyPrefix = ''): Promise<void> {
    let cursor = '0'

    do {
      const [nextCursor, keys] = await this.#client.scan(cursor, 'MATCH', `${keyPrefix}entries:{*}`, 'COUNT', 1000, 'TYPE', 'hash')
      await Promise.all(keys.map(async (key) => {
        const fields = await this.#client.hgetallBuffer(key)
        delete fields.names

        for (const field in fields) {
          await callback(toCacheEntry(key, parseEntry(field, fields[field])))
        }
      }))
      cursor = nextCursor
    } while (cursor !== '0')
  }

  async getResponseById (id: string, keyPrefix = ''): Promise<string | null> {
    const { key, field } = parseEntryId(keyPrefix, id)
    const value = await this.#client.hgetBuffer(key, field)
    return value && parseEntry(field, value).body.toString()
  }

  /**
   * The other entries of the key prefix that have all the cache tags of an entry
   */
  async getDependentEntries (id: string, keyPrefix = ''): Promise<CacheEntry[]> {
    const entry = await this.#getEntry(id, keyPrefix)
    if (!entry) return []

    const ids = await taggedIds({ client: this.#client, keyPrefix }, entry.cacheTags)
    const entries = await Promise.all(ids.filter(other => other !== id).map(other => this.#getEntry(other, keyPrefix)))

    // A tag can still list an entry that was written again without it
    return entries.filter((other): other is CacheEntry => other !== undefined && entry.cacheTags.every(tag => other.cacheTags.includes(tag)))
  }

  async deleteIds (ids: string[], keyPrefix = ''): Promise<void> {
    const ctx = { client: this.#client, keyPrefix }
    await Promise.all(Array.from(groupIds(keyPrefix, ids), ([key, fields]) => {
      const selected = new Set(fields)
      return deleteEntries(ctx, key, field => selected.has(field))
    }))
  }

  async close (): Promise<void> {
    if (this.#client.status !== 'end') await this.#client.quit()
  }

  async #getEntry (id: string, keyPrefix: string): Promise<CacheEntry | undefined> {
    const { key, field } = parseEntryId(keyPrefix, id)
    const value = await this.#client.hgetBuffer(key, field)
    return value ? toCacheEntry(key, parseEntry(field, value)) : undefined
  }
}

function toCacheEntry (key: string, { field, head }: Entry): CacheEntry {
  const { keyPrefix, urlHash } = parseEntriesKey(key)

  return {
    id: `${urlHash}:${field}`,
    keyPrefix,
    origin: head.origin,
    path: head.path,
    method: field.slice(0, field.indexOf(':')),
    statusCode: head.statusCode,
    headers: head.headers,
    cacheTags: head.tags,
    cachedAt: head.cachedAt,
    staleAt: head.staleAt,
    deleteAt: head.deleteAt
  }
}

export default ValkeyCacheManager
