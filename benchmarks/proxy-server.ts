import fastify from 'fastify'
import { Agent, interceptors } from 'undici'
import type { Dispatcher } from 'undici'
import { ValkeyCacheStore } from '../index.ts'

const BACKEND_URL = process.env.BACKEND_URL || 'http://localhost:3000'
const PORT = Number(process.env.PROXY_PORT || 3001)
const CACHE_TYPE = process.env.CACHE_TYPE || 'none'

const app = fastify()

let agent: Dispatcher

const createAgent = () => {
  switch (CACHE_TYPE) {
    case 'valkey':
    case 'tracking': {
      const store = new ValkeyCacheStore({
        keyPrefix: `bench:${crypto.randomUUID()}:`,
        cacheTagsHeader: 'Cache-Tags',
        tracking: CACHE_TYPE === 'tracking',
        maxSize: 200 * 1024 * 1024,
        maxCount: 10000,
        errorCallback (err) {
          console.error(err)
          process.exit(1)
        }
      })
      return new Agent().compose(interceptors.cache({ store, methods: ['GET'] }))
    }
    case 'memory': {
      // Simple in-memory cache using interceptors.cache with built-in memory store
      return new Agent().compose(interceptors.cache({ methods: ['GET'] }))
    }
    default:
      // No cache
      return new Agent()
  }
}

// Proxy all requests to backend
app.route({
  method: ['GET', 'POST', 'PUT', 'DELETE', 'PATCH'],
  url: '/*',
  handler: async (request, reply) => {
    try {
      const { method, url, headers, body } = request

      // Forward request to backend
      const response = await agent.request({
        origin: BACKEND_URL,
        method: method as Dispatcher.HttpMethod,
        path: url,
        headers: {
          ...headers,
          host: undefined // Remove host header
        },
        body: body as Dispatcher.DispatchOptions['body']
      })
      reply.header('x-proxy-cache', response.headers.age !== undefined ? 'HIT' : 'MISS')

      // Forward status code
      reply.code(response.statusCode)

      // Forward headers
      Object.entries(response.headers).forEach(([key, value]) => {
        reply.header(key, value)
      })

      // Return body
      return response.body
    } catch (error) {
      reply.code(500)
      return { error: 'Proxy error', message: (error as Error).message }
    }
  }
})

const start = async () => {
  try {
    console.log(`[${CACHE_TYPE.toUpperCase()}] Creating agent...`)
    agent = createAgent()
    console.log(`[${CACHE_TYPE.toUpperCase()}] Starting proxy server on port ${PORT}...`)
    await app.listen({ port: PORT, host: '0.0.0.0' })
    process.send?.('ready')
    console.log(`[${CACHE_TYPE.toUpperCase()}] Proxy server listening on http://0.0.0.0:${PORT}`)
  } catch (err) {
    console.error(`[${CACHE_TYPE.toUpperCase()}] Server startup error:`, err)
    process.exit(1)
  }
}

start()
