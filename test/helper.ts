import { once } from 'node:events'
import { createGzip, createGunzip } from 'node:zlib'
import { Redis } from 'iovalkey'

const REDIS_CONNECTION_STRING = 'redis://localhost:6379'

export async function flushTestServer (redis: Redis) {
  if (process.env.VALKEY_ALLOW_FLUSH !== '1') {
    throw new Error('Tests erase every database. Set VALKEY_ALLOW_FLUSH=1 only for disposable Valkey servers.')
  }
  await redis.flushall()
}

async function cleanValkey () {
  const redis = new Redis(REDIS_CONNECTION_STRING)
  try {
    await flushTestServer(redis)
  } finally {
    redis.disconnect()
  }
}

async function getAllKeys () {
  const redis = new Redis(REDIS_CONNECTION_STRING)
  const keys = await redis.keys('*')
  redis.quit()

  return keys
}

async function gzip (data: string | Buffer): Promise<Buffer> {
  const gzippedData: Buffer[] = []
  const stream = createGzip()

  stream.on('data', data => {
    gzippedData.push(data)
  })

  stream.end(data)
  await once(stream, 'end')

  return Buffer.concat(gzippedData)
}

async function ungzip (data: Uint8Array): Promise<Buffer> {
  const ungzippedData: Buffer[] = []
  const stream = createGunzip()

  stream.on('data', data => {
    ungzippedData.push(data)
  })

  stream.end(Buffer.from(data))
  await once(stream, 'end')

  return Buffer.concat(ungzippedData)
}

export {
  cleanValkey,
  getAllKeys,
  gzip,
  ungzip
}
