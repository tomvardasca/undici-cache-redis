// @ts-check
'use strict'

const { entriesKey, entryField, entryId, parseEntryId, tagKey } = require('./keys.js')
const { normalizeHeaders } = require('./vary.js')

/**
 * An entry is stored as its head, serialized as JSON, a newline and the body.
 *
 * @typedef {{
 *  origin: string
 *  path: string
 *  vary?: Record<string, string | string[] | null>
 *  tags: string[]
 *  statusCode: number
 *  statusMessage: string
 *  headers: Record<string, string | string[]>
 *  cachedAt: number
 *  staleAt: number
 *  deleteAt: number
 *  cacheControlDirectives?: Record<string, string | string[]>
 * }} Head
 *
 * @typedef {{ field: string, head: Head, body: Buffer }} Entry
 *
 * @typedef {{
 *  client: import('iovalkey').Redis | import('iovalkey').Cluster
 *  keyPrefix: string
 *  trackingCache?: import('./tracking-cache.js')
 * }} Context
 */

// How many sets of Vary header names a lookup guesses the field for
const MAX_KNOWN_NAMES = 8

// A hash only counts as volatile for the volatile-* eviction policies if the
// key itself expires, so the key is kept alive until its last field expires.
const EXTEND_KEY = "if redis.call('PEXPIRETIME', KEYS[1]) < tonumber(ARGV[1]) then redis.call('PEXPIREAT', KEYS[1], ARGV[1]) end"

// The commands are scripts because the client can only route a command it
// doesn't know to its Cluster node through the keys of a script.
const SCRIPTS = {
  // (key, deleteAt, field, value, methodAndNames) stores a field that expires
  // at deleteAt, and lists its method and Vary header names in `names`
  ucvSetEntry: `
    redis.call('HSETEX', KEYS[1], 'PXAT', ARGV[1], 'FIELDS', 1, ARGV[2], ARGV[3])
    local names = redis.call('HGET', KEYS[1], 'names') or '\\n'
    if not string.find(names, '\\n' .. ARGV[4] .. '\\n', 1, true) then
      redis.call('HSET', KEYS[1], 'names', names .. ARGV[4] .. '\\n')
    end
    ${EXTEND_KEY}`,
  // (key, deleteAt, field) adds a field that expires at deleteAt, or keeps it
  // until then if it expires earlier
  ucvTagEntry: `if redis.call('HSETEX', KEYS[1], 'FNX', 'PXAT', ARGV[1], 'FIELDS', 1, ARGV[2], '') == 0 then redis.call('HPEXPIREAT', KEYS[1], ARGV[1], 'GT', 'FIELDS', 1, ARGV[2]) end ${EXTEND_KEY}`
}

/**
 * @param {Context['client']} client
 */
function defineScripts (client) {
  for (const [name, lua] of Object.entries(SCRIPTS)) {
    client.defineCommand(name, { numberOfKeys: 1, lua })
  }
}

/**
 * @param {string} field
 * @param {Buffer} value
 * @returns {Entry}
 */
function parseEntry (field, value) {
  const headEnd = value.indexOf(10)
  return { field, head: JSON.parse(value.toString('utf8', 0, headEnd)), body: value.subarray(headEnd + 1) }
}

/**
 * Finds the most specific live entry of a URL that matches the request.
 *
 * One command reads the Vary header names of the URL's entries and the fields
 * the request would have for the names seen before. A URL that varies on
 * other names costs a second command, once.
 * @param {Context['client']} client
 * @param {Set<string>} knownNames sets of Vary header names seen before, see
 *  entryField(). Updated with the names of the URL.
 * @param {string} key
 * @param {import('./internal-types.d.ts').CacheKey} request
 * @returns {Promise<{ entry?: Entry, empty: boolean }>} `empty` when nothing
 *  at all is cached for the URL
 */
async function findEntry (client, knownNames, key, request) {
  const { method } = request
  const headers = normalizeHeaders(request.headers)
  const candidates = [...knownNames]
  const fields = candidates.map(names => entryField(method, names, headers))
  const [listed, ...values] = await client.hmgetBuffer(key, 'names', ...fields)
  if (!listed) return { empty: true }

  const unknown = []
  for (const methodAndNames of listed.toString().split('\n')) {
    if (!methodAndNames.startsWith(`${method}:`)) continue

    const names = methodAndNames.slice(method.length + 1)
    if (!knownNames.has(names)) {
      knownNames.add(names)
      unknown.push(names)
    }
  }
  if (unknown.length > 0) {
    candidates.push(...unknown)
    fields.push(...unknown.map(names => entryField(method, names, headers)))
    values.push(...await client.hmgetBuffer(key, ...fields.slice(-unknown.length)))
  }

  // The entry that matches the request on the most header names
  let best = -1
  let bestSize = -1
  for (let i = 0; i < candidates.length; i++) {
    const size = candidates[i] === '' ? 0 : candidates[i].split(',').length
    if (values[i] && size > bestSize) {
      best = i
      bestSize = size
    }
  }
  if (best === -1) return { empty: false }

  // The names used last are kept
  knownNames.delete(candidates[best])
  knownNames.add(candidates[best])
  while (knownNames.size > MAX_KNOWN_NAMES) knownNames.delete(knownNames.values().next().value)

  const entry = parseEntry(fields[best], values[best])
  return { entry: entry.head.deleteAt > Date.now() ? entry : undefined, empty: false }
}

/**
 * Stores an entry, replacing the previous entry for the same variant.
 * @param {Context} ctx
 * @param {string} method
 * @param {Head} head
 * @param {Buffer[]} body
 * @returns {Promise<string>} the id of the entry
 */
async function writeEntry ({ client, keyPrefix, trackingCache }, method, head, body) {
  const key = entriesKey(keyPrefix, head)
  const names = Object.keys(head.vary ?? {}).join(',')
  const field = entryField(method, names, head.vary ?? {})
  const id = entryId(head, field)
  const deleteAt = String(head.deleteAt)

  // Lookups already in flight must not cache what they read before this write
  trackingCache?.deleteGroup(key)

  // The tags are sent first. A connection runs its commands in order, so if
  // it is lost, no entry is left without the tags that purge it.
  await Promise.all([
    // @ts-expect-error defined by defineScripts()
    ...head.tags.map(tag => client.ucvTagEntry(tagKey(keyPrefix, tag), deleteAt, id)),
    // @ts-expect-error
    client.ucvSetEntry(key, deleteAt, field, Buffer.concat([Buffer.from(`${JSON.stringify(head)}\n`), ...body]), `${method}:${names}`)
  ])

  return id
}

/**
 * Deletes the entries of a URL and, like the original implementation, every
 * entry that shares all the cache tags of one of them.
 * @param {Context} ctx
 * @param {string} key
 * @param {(field: string) => boolean} [filter] only delete these fields
 * @returns {Promise<void>}
 */
async function deleteEntries (ctx, key, filter) {
  // ponytail: this reads the bodies too, to get at the tags. A script could
  // return only the tags if deleting URLs with many large variants is slow.
  const fields = await ctx.client.hgetallBuffer(key)
  delete fields.names

  const deleted = filter ? Object.keys(fields).filter(filter) : Object.keys(fields)
  if (deleted.length === 0) return

  ctx.trackingCache?.deleteGroup(key)
  const tagLists = new Set(deleted.map(field => JSON.stringify(parseEntry(field, fields[field]).head.tags)))
  await Promise.all([
    filter ? ctx.client.hdel(key, ...deleted) : ctx.client.del(key),
    ...Array.from(tagLists, tags => deleteTags(ctx, JSON.parse(tags)))
  ])
}

/**
 * The ids of the entries of the context's prefix that were written with all
 * of the tags. A tag keeps listing an entry until it expires, so this includes
 * entries that were written again without one of the tags.
 * @param {Pick<Context, 'client' | 'keyPrefix'>} ctx
 * @param {string[]} tags
 * @returns {Promise<string[]>}
 */
async function taggedIds ({ client, keyPrefix }, tags) {
  const [ids, ...others] = await Promise.all(tags.map(tag => client.hkeys(tagKey(keyPrefix, tag))))
  const inOthers = others.map(ids => new Set(ids))
  return ids.filter(id => inOthers.every(ids => ids.has(id)))
}

/**
 * Deletes the entries of the context's prefix that have all of the tags, and
 * those that had them when they were written before, see taggedIds().
 * @param {Context} ctx
 * @param {string[]} tags
 * @returns {Promise<void>}
 */
async function deleteTags (ctx, tags) {
  if (tags.length === 0) return

  await Promise.all((await taggedIds(ctx, tags)).map((id) => {
    const { key, field } = parseEntryId(ctx.keyPrefix, id)
    ctx.trackingCache?.deleteGroup(key)
    return ctx.client.hdel(key, field)
  }))
}

module.exports = {
  defineScripts,
  parseEntry,
  findEntry,
  writeEntry,
  deleteEntries,
  taggedIds,
  deleteTags
}
