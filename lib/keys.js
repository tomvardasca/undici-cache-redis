// @ts-check
'use strict'

const { createHash } = require('node:crypto')

/**
 * Key layout. `{u}` is a hash of origin + path and `{t}` a hash of a cache
 * tag. Both are Cluster hash tags.
 *
 *  entries:{u}   hash: field -> entry, see entries.js. One field per response
 *                variant, expiring at its deleteAt. The `names` field lists
 *                the `${method}:${names}` of the entries written to the key.
 *  tags:{t}      hash: entry id -> ''. The entries written with the tag. A
 *                field lives at least as long as its entry.
 *
 * The field of an entry is `${method}:${names}:${valuesHash}`. `names` are the
 * header names of its Vary, joined by commas, and `valuesHash` is a hash of
 * the values the request had for them. So the field that answers a request
 * can be computed from the request and the names, without reading the entry.
 *
 * The id of an entry is `${u}:${field}`. It is the same for every write of a
 * variant.
 */

/**
 * @param {{ origin: string, path: string }} url
 * @returns {string}
 */
function urlHash ({ origin, path }) {
  return hash(`${origin}\n${path}`)
}

/**
 * Recently built keys, so hot URLs are not hashed on every lookup. A lookup
 * gets the same string every time, with its hash already computed.
 * @type {Map<string, string>}
 */
const entriesKeys = new Map()

/**
 * @param {string} keyPrefix
 * @param {{ origin: string, path: string }} url
 * @returns {string}
 */
function entriesKey (keyPrefix, url) {
  // An origin and a path have no newline, so the three parts can't mix
  const id = `${url.origin}\n${url.path}\n${keyPrefix}`
  let key = entriesKeys.get(id)

  if (key === undefined) {
    key = `${keyPrefix}entries:{${urlHash(url)}}`
    if (entriesKeys.size >= 10_000) {
      entriesKeys.delete(entriesKeys.keys().next().value)
    }
    entriesKeys.set(id, key)
  }

  return key
}

/**
 * The entries keys listed in a tracking invalidation
 * @param {string} keyPrefix
 * @param {string} invalidatedKeys
 * @returns {string[]}
 */
function invalidatedEntriesKeys (keyPrefix, invalidatedKeys) {
  const hashTags = invalidatedKeys.match(/\{[0-9a-f]{32}\}/g) ?? []
  return hashTags.map(hashTag => `${keyPrefix}entries:${hashTag}`)
}

/**
 * @param {string} method
 * @param {string} names lower-cased header names joined by commas, or ''
 * @param {Record<string, string | string[] | null | undefined>} headers their
 *  values, by lower-cased name
 * @returns {string}
 */
function entryField (method, names, headers) {
  if (names === '') return `${method}::`

  const values = names.split(',').map(name => headers[name] ?? null)
  return `${method}:${names}:${hash(JSON.stringify(values))}`
}

/**
 * @param {{ origin: string, path: string }} url
 * @param {string} field
 * @returns {string}
 */
function entryId (url, field) {
  return `${urlHash(url)}:${field}`
}

/**
 * @param {string} keyPrefix
 * @param {string} id
 * @returns {{ key: string, field: string }}
 */
function parseEntryId (keyPrefix, id) {
  return { key: `${keyPrefix}entries:{${id.slice(0, 32)}}`, field: id.slice(33) }
}

/**
 * @param {string} key
 * @returns {{ keyPrefix: string, urlHash: string }}
 */
function parseEntriesKey (key) {
  const prefixEnd = key.lastIndexOf('entries:{')
  return { keyPrefix: key.slice(0, prefixEnd), urlHash: key.slice(prefixEnd + 9, -1) }
}

/**
 * @param {string} keyPrefix
 * @param {string} tag
 * @returns {string}
 */
function tagKey (keyPrefix, tag) {
  return `${keyPrefix}tags:{${hash(tag)}}`
}

/**
 * @param {string} value
 * @returns {string}
 */
function hash (value) {
  return createHash('sha256').update(value).digest('hex').slice(0, 32)
}

module.exports = {
  entriesKey,
  invalidatedEntriesKeys,
  entryField,
  entryId,
  parseEntryId,
  parseEntriesKey,
  tagKey
}
