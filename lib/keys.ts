import { createHash } from 'node:crypto'

/**
 * Key layout. `{u}` is a hash of origin + path and `{t}` a hash of a cache
 * tag. Both are Cluster hash tags.
 *
 *  entries:{u}   hash: field -> entry, see entries.ts. One field per response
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

interface Url {
  origin: string
  path: string
}

function urlHash ({ origin, path }: Url): string {
  return hash(`${origin}\n${path}`)
}

/**
 * Recently built keys, so hot URLs are not hashed on every lookup. A lookup
 * gets the same string every time, with its hash already computed.
 */
const entriesKeys = new Map<string, string>()

function entriesKey (keyPrefix: string, url: Url): string {
  // An origin and a path have no newline, so the three parts can't mix
  const id = `${url.origin}\n${url.path}\n${keyPrefix}`
  let key = entriesKeys.get(id)

  if (key === undefined) {
    key = `${keyPrefix}entries:{${urlHash(url)}}`
    if (entriesKeys.size >= 10_000) {
      entriesKeys.delete(entriesKeys.keys().next().value!)
    }
    entriesKeys.set(id, key)
  }

  return key
}

/**
 * The entries keys listed in a tracking invalidation
 */
function invalidatedEntriesKeys (keyPrefix: string, invalidatedKeys: string): string[] {
  const hashTags = invalidatedKeys.match(/\{[0-9a-f]{32}\}/g) ?? []
  return hashTags.map(hashTag => `${keyPrefix}entries:${hashTag}`)
}

/**
 * @param names lower-cased header names joined by commas, or ''
 * @param headers their values, by lower-cased name
 */
function entryField (method: string, names: string, headers: Record<string, string | string[] | null | undefined>): string {
  if (names === '') return `${method}::`

  const values = names.split(',').map(name => headers[name] ?? null)
  return `${method}:${names}:${hash(JSON.stringify(values))}`
}

function entryId (url: Url, field: string): string {
  return `${urlHash(url)}:${field}`
}

function parseEntryId (keyPrefix: string, id: string): { key: string, field: string } {
  return { key: `${keyPrefix}entries:{${id.slice(0, 32)}}`, field: id.slice(33) }
}

function parseEntriesKey (key: string): { keyPrefix: string, urlHash: string } {
  const prefixEnd = key.lastIndexOf('entries:{')
  return { keyPrefix: key.slice(0, prefixEnd), urlHash: key.slice(prefixEnd + 9, -1) }
}

function tagKey (keyPrefix: string, tag: string): string {
  return `${keyPrefix}tags:{${hash(tag)}}`
}

function hash (value: string): string {
  return createHash('sha256').update(value).digest('hex').slice(0, 32)
}

export {
  entriesKey,
  invalidatedEntriesKeys,
  entryField,
  entryId,
  parseEntryId,
  parseEntriesKey,
  tagKey
}
