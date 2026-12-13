export type Headers = Record<string, string | string[]>

/**
 * The request header values a response varies on, by lower-cased name. `null`
 * for a header the request did not have.
 */
export type Vary = Record<string, string | string[] | null>

/**
 * Lower-cases the header names and sorts them, so that the same Vary values
 * always serialize the same way.
 */
function normalizeVary (vary: Vary | undefined): Vary | undefined {
  if (!vary) return

  const normalized: Vary = Object.create(null)
  for (const name of Object.keys(vary).sort((a, b) => a.toLowerCase() < b.toLowerCase() ? -1 : 1)) {
    normalized[name.toLowerCase()] = vary[name] ?? null
  }

  return normalized
}

function normalizeHeaders (headers: Headers | undefined): Headers {
  const normalized: Headers = Object.create(null)
  for (const name in headers) {
    normalized[name.toLowerCase()] = headers[name]
  }

  return normalized
}

/**
 * @param vary from normalizeVary()
 * @param headers lower-cased request headers
 */
function varyMatches (vary: Vary, headers: Headers): boolean {
  for (const header in vary) {
    const expected = vary[header]
    const actual = headers[header]

    if (expected === null) {
      if (actual !== undefined) return false
    } else if (Array.isArray(expected)) {
      if (!Array.isArray(actual) || actual.length !== expected.length) return false
      for (let i = 0; i < expected.length; i++) {
        if (actual[i] !== expected[i]) return false
      }
    } else if (actual !== expected) {
      return false
    }
  }

  return true
}

export { normalizeVary, normalizeHeaders, varyMatches }
