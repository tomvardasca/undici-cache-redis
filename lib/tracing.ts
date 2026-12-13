import { AsyncLocalStorage } from 'node:async_hooks'
import type { Dispatcher } from 'undici'

interface Lookup {
  attributes?: Record<string, string | number>
  dispatching?: boolean
}

let lookups: AsyncLocalStorage<Lookup> | undefined

export function startLookup () {
  const lookup = lookups?.getStore()
  if (!lookup || lookup.attributes) return
  const started = performance.now()
  return (outcome: 'local-hit' | 'local-miss' | 'hit' | 'miss' | 'error') => {
    lookup.attributes = {
      'undici.cache.lookup': outcome,
      'undici.cache.lookup.duration_ms': performance.now() - started
    }
  }
}

/** Wrap Undici's cache interceptor to carry a lookup through to its network dispatch. */
export function traceCache (cache: Dispatcher.DispatcherComposeInterceptor): Dispatcher.DispatcherComposeInterceptor {
  const scope = lookups ??= new AsyncLocalStorage<Lookup>()
  return dispatch => {
    const cached = cache((opts, handler) => {
      const lookup = scope.getStore()
      if (!lookup) return dispatch(opts, handler)

      // Undici creates the request synchronously. Later callbacks inherit the
      // async context but must not attach this lookup to unrelated requests.
      lookup.dispatching = true
      try {
        return dispatch(opts, handler)
      } finally {
        lookup.dispatching = false
      }
    })
    return (opts, handler) => scope.run({}, cached, opts, handler)
  }
}

/** Pass to UndiciInstrumentation as startSpanHook. */
export function cacheSpanAttributes (): Record<string, string | number> {
  const lookup = lookups?.getStore()
  if (!lookup?.dispatching) return {}
  return lookup.attributes ?? { 'undici.cache.lookup': 'bypass' }
}
