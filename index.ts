import ValkeyCacheStore from './lib/valkey-cache-store.ts'
import ValkeyCacheManager from './lib/valkey-cache-manager.ts'

export { traceCache, cacheSpanAttributes } from './lib/tracing.ts'
export default ValkeyCacheStore
export { ValkeyCacheStore, ValkeyCacheManager }
export type { ValkeyCacheStoreOpts } from './lib/valkey-cache-store.ts'
export type { ValkeyCacheManagerOpts, CacheEntry } from './lib/valkey-cache-manager.ts'
