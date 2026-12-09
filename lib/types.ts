import type { interceptors } from 'undici'

// Undici does not export the types of a cache store by name
export type CacheStore = NonNullable<NonNullable<Parameters<typeof interceptors.cache>[0]>['store']>
export type CacheKey = Parameters<CacheStore['get']>[0]
export type CacheValue = Parameters<CacheStore['createWriteStream']>[1]
export type GetResult = NonNullable<Awaited<ReturnType<CacheStore['get']>>>
