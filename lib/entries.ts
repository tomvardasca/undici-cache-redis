import type { Cluster, Redis } from 'iovalkey'
import { entriesKey, entryField, entryId, parseEntryId, tagKey } from './keys.ts'
import { normalizeHeaders } from './vary.ts'
import type { Vary } from './vary.ts'
import type TrackingCache from './tracking-cache.ts'
import type { CacheKey, GetResult } from './types.ts'

/**
 * An entry is stored as its head, serialized as JSON, a newline and the body.
 */
export interface Head {
  origin: string
  path: string
  vary?: Vary
  tags: string[]
  statusCode: number
  statusMessage: string
  headers: Record<string, string | string[]>
  cachedAt: number
  staleAt: number
  deleteAt: number
  cacheControlDirectives: GetResult['cacheControlDirectives']
}

export interface Entry {
  field: string
  head: Head
  body: Buffer
}

export type Client = Redis | Cluster

export interface Context {
  client: Client
  keyPrefix: string
  trackingCache?: TrackingCache
}

// How many sets of Vary header names a lookup guesses the field for
const MAX_KNOWN_NAMES = 8

// Lists the entry (ARGV[2] is its id) in a tag until it is deleted (ARGV[1]):
// adds a field that expires then, or keeps the field until then if it expires
// earlier. The key itself has no expiration, so that the volatile-* eviction
// policies never evict a tag, which would make a purge miss its entries. It is
// removed with its last field.
const tagEntry = (key: string): string => `
  if redis.call('HSETEX', ${key}, 'FNX', 'PXAT', ARGV[1], 'FIELDS', 1, ARGV[2], '') == 0 then
    redis.call('HPEXPIREAT', ${key}, ARGV[1], 'GT', 'FIELDS', 1, ARGV[2])
  end`

// The commands are scripts because the client can only route a command it
// doesn't know to its Cluster node through the keys of a script.
const SCRIPTS = {
  // (tagKey, deleteAt, id)
  ucvTagEntry: { numberOfKeys: 1, lua: tagEntry('KEYS[1]') },

  // (numberOfKeys, entriesKey, ...tagKeys, deleteAt, id, field, value, methodAndNames)
  //
  // Lists the entry in the tags, then stores it in a field that expires at
  // deleteAt. An error in a tag stops the script, so an entry is never stored
  // without the tags that purge it.
  //
  // `names` lists the method and Vary header names of the entries of the key.
  // It starts again when this entry is the only one left: the names of the
  // entries that are gone would only slow lookups down.
  //
  // The key is kept until its last field expires. Unlike a tag it must be
  // evictable, and a hash with only field expirations is not volatile.
  ucvSetEntry: {
    lua: `
      for i = 2, #KEYS do ${tagEntry('KEYS[i]')} end

      redis.call('HSETEX', KEYS[1], 'PXAT', ARGV[1], 'FIELDS', 1, ARGV[3], ARGV[4])
      -- An entry that is already past its expiration on this clock is not stored
      if redis.call('HEXISTS', KEYS[1], ARGV[3]) == 0 then return end

      local own = '\\n' .. ARGV[5] .. '\\n'
      local names = redis.call('HGET', KEYS[1], 'names') or '\\n'
      local listed = names
      if redis.call('HLEN', KEYS[1]) <= 2 then
        listed = own
      elseif not string.find(names, own, 1, true) then
        listed = names .. ARGV[5] .. '\\n'
      end
      if listed ~= names then redis.call('HSET', KEYS[1], 'names', listed) end

      if redis.call('PEXPIRETIME', KEYS[1]) < tonumber(ARGV[1]) then
        redis.call('PEXPIREAT', KEYS[1], ARGV[1])
      end`
  }
}

function defineScripts (client: Client): void {
  for (const [name, definition] of Object.entries(SCRIPTS)) {
    client.defineCommand(name, definition)
  }
}

/**
 * @param names Vary header names joined by commas, or ''
 */
function countNames (names: string): number {
  return names === '' ? 0 : names.split(',').length
}

function trimNames (names: Set<string>): void {
  while (names.size > MAX_KNOWN_NAMES) names.delete(names.values().next().value!)
}

function parseEntry (field: string, value: Buffer): Entry {
  const headEnd = value.indexOf(10)
  return { field, head: JSON.parse(value.toString('utf8', 0, headEnd)), body: value.subarray(headEnd + 1) }
}

/**
 * Finds the most specific live entry of a URL that matches the request.
 *
 * One command reads the Vary header names of the URL's entries and the fields
 * the request would have for the names seen before. A URL that varies on
 * other names costs a second command, once.
 * @param knownNames sets of Vary header names seen before, see entryField().
 *  Updated with the names of the URL.
 * @returns `empty` when nothing at all is cached for the URL. `mostSpecific`
 *  when no entry of the URL can match a request on more header names than
 *  `entry`.
 */
async function findEntry (
  client: Client,
  knownNames: Set<string>,
  key: string,
  request: CacheKey
): Promise<{ entry?: Entry, empty: boolean, mostSpecific?: boolean }> {
  const { method } = request
  // Other lookups change knownNames while this one waits
  const candidates = [...knownNames]
  let headers: ReturnType<typeof normalizeHeaders> | undefined
  const fieldFor = (names: string) => entryField(method, names, names ? (headers ??= normalizeHeaders(request.headers)) : {})
  const fields = candidates.map(fieldFor)
  const [listed, ...values] = await client.hmgetBuffer(key, 'names', ...fields)
  if (!listed) return { empty: true }

  const unknown = []
  let mostNames = 0
  for (const methodAndNames of listed.toString().split('\n')) {
    if (!methodAndNames.startsWith(`${method}:`)) continue

    const names = methodAndNames.slice(method.length + 1)
    mostNames = Math.max(mostNames, countNames(names))
    if (!candidates.includes(names)) unknown.push(names)
    knownNames.add(names)
  }
  if (unknown.length > 0) {
    // A failed second lookup must not leave the shared set over its limit.
    trimNames(knownNames)
    candidates.push(...unknown)
    const missing = unknown.map(fieldFor)
    fields.push(...missing)
    values.push(...await client.hmgetBuffer(key, ...missing))
  }

  // The entry that matches the request on the most header names
  let best = -1
  let bestCount = -1
  for (let i = 0; i < candidates.length; i++) {
    if (!values[i]) continue
    const count = countNames(candidates[i])
    if (count > bestCount) {
      best = i
      bestCount = count
    }
  }

  // The names used last are kept
  if (best !== -1) {
    knownNames.delete(candidates[best])
    knownNames.add(candidates[best])
  }
  trimNames(knownNames)

  if (best === -1) return { empty: false }

  const entry = parseEntry(fields[best], values[best]!)
  return { entry: entry.head.deleteAt > Date.now() ? entry : undefined, empty: false, mostSpecific: bestCount >= mostNames }
}

/**
 * Stores an entry, replacing the previous entry for the same variant.
 * @returns the id of the entry
 */
async function writeEntry ({ client, keyPrefix, trackingCache }: Context, method: string, head: Head, body: Buffer[]): Promise<string> {
  const key = entriesKey(keyPrefix, head)
  const names = Object.keys(head.vary ?? {}).join(',')
  const field = entryField(method, names, head.vary ?? {})
  const id = entryId(key, field)
  const deleteAt = String(head.deleteAt)
  const value = Buffer.concat([Buffer.from(`${JSON.stringify(head)}\n`), ...body])
  const tagKeys = head.tags.map(tag => tagKey(keyPrefix, tag))

  // Lookups already in flight must not cache what they read before this write
  trackingCache?.deleteGroup(key)

  // In a cluster a tag is in another slot than the entry, so one script can't
  // write both. The entry is written once its tags list it.
  if (client.isCluster) {
    // @ts-expect-error defined by defineScripts()
    await Promise.all(tagKeys.map(tagKey => client.ucvTagEntry(tagKey, deleteAt, id)))
    tagKeys.length = 0
  }

  // @ts-expect-error defined by defineScripts()
  await client.ucvSetEntry(1 + tagKeys.length, key, ...tagKeys, deleteAt, id, field, value, `${method}:${names}`)

  return id
}

/**
 * Deletes the entries of a URL and, like the original implementation, every
 * entry that shares all the cache tags of one of them.
 * @param filter only delete these fields
 */
async function deleteEntries (ctx: Context, key: string, filter?: (field: string) => boolean): Promise<void> {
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
 */
async function taggedIds ({ client, keyPrefix }: Pick<Context, 'client' | 'keyPrefix'>, tags: string[]): Promise<string[]> {
  const [ids = [], ...others] = (await Promise.all(tags.map(tag => client.hkeys(tagKey(keyPrefix, tag))))).sort((a, b) => a.length - b.length)
  const inOthers = others.map(ids => new Set(ids))
  return ids.filter(id => inOthers.every(ids => ids.has(id)))
}

/**
 * Deletes the entries of the context's prefix that have all of the tags, and
 * those that had them when they were written before, see taggedIds().
 */
async function deleteTags (ctx: Context, tags: string[]): Promise<void> {
  const groups = groupIds(ctx.keyPrefix, await taggedIds(ctx, tags))
  await Promise.all(Array.from(groups, async ([key, fields]) => {
    ctx.trackingCache?.deleteGroup(key)
    await ctx.client.hdel(key, ...fields)
  }))
}

function groupIds (keyPrefix: string, ids: string[]): Map<string, string[]> {
  const groups = new Map<string, string[]>()
  for (const id of ids) {
    const { key, field } = parseEntryId(keyPrefix, id)
    const fields = groups.get(key)
    if (fields) fields.push(field)
    else groups.set(key, [field])
  }
  return groups
}

export {
  defineScripts,
  groupIds,
  parseEntry,
  findEntry,
  writeEntry,
  deleteEntries,
  taggedIds,
  deleteTags
}
