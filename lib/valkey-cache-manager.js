// @ts-check
'use strict'

const { Redis } = require('iovalkey')
const { parseEntriesKey, parseEntryId } = require('./keys.js')
const { parseEntry, taggedIds, deleteEntries } = require('./entries.js')

/**
 * Lists and deletes the entries written by ValkeyCacheStore.
 */
class ValkeyCacheManager {
  /**
   * @type {import('iovalkey').Redis}
   */
  #client

  /**
   * @param {import('../index.d.ts').ValkeyCacheManagerOpts} [opts]
   */
  constructor (opts) {
    if (opts !== undefined && typeof opts !== 'object') {
      throw new TypeError('expected opts to be an object')
    }

    this.#client = new Redis({ enableAutoPipelining: true, ...opts?.clientOpts })
  }

  /**
   * Calls back with every entry. This scans the whole keyspace.
   * @param {(entry: import('../index.d.ts').CacheEntry) => Promise<unknown> | unknown} callback
   * @param {string} keyPrefix a glob pattern, `*` for every prefix
   * @returns {Promise<void>}
   */
  async streamEntries (callback, keyPrefix = '') {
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

  /**
   * @param {string} id
   * @param {string} keyPrefix
   * @returns {Promise<string | null>}
   */
  async getResponseById (id, keyPrefix = '') {
    const { key, field } = parseEntryId(keyPrefix, id)
    const value = await this.#client.hgetBuffer(key, field)
    return value && parseEntry(field, value).body.toString()
  }

  /**
   * The other entries of the key prefix that have all the cache tags of an entry
   * @param {string} id
   * @param {string} keyPrefix
   * @returns {Promise<import('../index.d.ts').CacheEntry[]>}
   */
  async getDependentEntries (id, keyPrefix = '') {
    const entry = await this.#getEntry(id, keyPrefix)
    if (!entry || entry.cacheTags.length === 0) return []

    const ids = await taggedIds({ client: this.#client, keyPrefix }, entry.cacheTags)
    const entries = await Promise.all(ids.filter(other => other !== id).map(other => this.#getEntry(other, keyPrefix)))

    // A tag can still list an entry that was written again without it
    return entries.filter(other => other !== undefined && entry.cacheTags.every(tag => other.cacheTags.includes(tag)))
  }

  /**
   * @param {string[]} ids
   * @param {string} keyPrefix
   * @returns {Promise<void>}
   */
  async deleteIds (ids, keyPrefix = '') {
    await Promise.all(ids.map((id) => {
      const { key, field } = parseEntryId(keyPrefix, id)
      return deleteEntries({ client: this.#client, keyPrefix }, key, other => other === field)
    }))
  }

  /**
   * @returns {Promise<void>}
   */
  async close () {
    if (this.#client.status !== 'end') await this.#client.quit()
  }

  /**
   * @param {string} id
   * @param {string} keyPrefix
   * @returns {Promise<import('../index.d.ts').CacheEntry | undefined>}
   */
  async #getEntry (id, keyPrefix) {
    const { key, field } = parseEntryId(keyPrefix, id)
    const value = await this.#client.hgetBuffer(key, field)
    return value ? toCacheEntry(key, parseEntry(field, value)) : undefined
  }
}

/**
 * @param {string} key
 * @param {import('./entries.js').Entry} entry
 * @returns {import('../index.d.ts').CacheEntry}
 */
function toCacheEntry (key, { field, head }) {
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

module.exports = ValkeyCacheManager
