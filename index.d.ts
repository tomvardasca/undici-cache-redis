import { EventEmitter } from "node:events";
import { Writable } from "node:stream";
import { Cluster, ClusterNode, ClusterOptions, Redis, RedisOptions } from "iovalkey";
import { GetResult, CacheKey, CachedResponse } from "./lib/internal-types";

export interface ValkeyCacheStoreOpts {
  /**
   * Use an existing client instead of creating one. It is not closed by
   * `close()`. Pass a `Cluster` instance to use Valkey Cluster.
   */
  client?: Redis | Cluster

  /**
   * Defaults to "cluster" when `clusterUrl` or `startupNodes` is set.
   */
  mode?: "standalone" | "cluster" | "auto"

  /**
   * Single Valkey Cluster endpoint. This can be an AWS ElastiCache
   * configuration endpoint host or a valkey:// / valkeys:// URL.
   */
  clusterUrl?: string

  startupNodes?: ClusterNode | ClusterNode[]

  clusterOptions?: ClusterOptions

  /**
   * Prefix added to every key. Defaults to `clientOpts.keyPrefix`.
   */
  keyPrefix?: string

  /**
   * Allow explicitly cacheable 5xx responses to be stored.
   * @default false
   */
  cacheErrorResponses?: boolean

  clientOpts?: RedisOptions
  
  maxEntrySize?: number

  maxSize?: number

  maxCount?: number
  
  /**
   * Client-side caching. Not available in cluster mode.
   * @see https://valkey.io/topics/client-side-caching/
   * @default true
   */
  tracking?: boolean
  
  cacheTagsHeader?: string

  errorCallback?: (err: Error) => void
}

export interface ValkeyCacheManagerOpts {
  clientOpts?: RedisOptions
}

declare class ValkeyCacheStore extends EventEmitter {
  constructor(opts?: ValkeyCacheStoreOpts);

  get(key: CacheKey): Promise<GetResult | undefined>

  createWriteStream(key: CacheKey, value: CachedResponse): Writable | undefined

  delete(key: CacheKey): Promise<void>

  deleteKeys(keys: CacheKey[]): Promise<void>

  deleteTags(tags: Array<string | string[]>): Promise<void>

  close(): Promise<void>
}

export interface CacheEntry {
  id: string;
  keyPrefix: string;
  origin: string;
  path: string;
  method: string;
  statusCode: number;
  headers: Record<string, string | string[]>;
  cacheTags: string[];
  cachedAt: number;
  staleAt: number;
  deleteAt: number;
}

declare class ValkeyCacheManager {
  constructor(opts?: ValkeyCacheManagerOpts);

  /**
   * `keyPrefix` is a glob pattern: pass `*` to stream the entries of every
   * prefix. This scans the whole keyspace.
   */
  streamEntries(
    callback: (entry: CacheEntry) => Promise<unknown> | unknown,
    keyPrefix?: string,
  ): Promise<void>

  getResponseById(id: string, keyPrefix?: string): Promise<string | null>

  /**
   * The other entries of the key prefix that have all the cache tags of the entry.
   */
  getDependentEntries(id: string, keyPrefix?: string): Promise<CacheEntry[]>

  deleteIds (ids: string[], keyPrefix?: string): Promise<void>

  close(): Promise<void>
}

export {
  ValkeyCacheStore,
  ValkeyCacheManager
}
