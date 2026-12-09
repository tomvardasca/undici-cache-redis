// @ts-check
'use strict'

/**
 * Lower-cases the header names and sorts them, so that the same Vary values
 * always serialize the same way.
 * @param {Record<string, string | string[]> | undefined} vary
 * @returns {Record<string, string | string[] | null> | undefined}
 */
function normalizeVary (vary) {
  if (!vary) return

  const normalized = {}
  for (const name of Object.keys(vary).sort((a, b) => a.toLowerCase() < b.toLowerCase() ? -1 : 1)) {
    normalized[name.toLowerCase()] = vary[name] ?? null
  }

  return normalized
}

/**
 * @param {Record<string, string | string[]> | undefined} headers
 * @returns {Record<string, string | string[]>}
 */
function normalizeHeaders (headers) {
  const normalized = {}
  for (const name in headers) {
    normalized[name.toLowerCase()] = headers[name]
  }

  return normalized
}

/**
 * @param {Record<string, string | string[] | null | undefined>} vary from normalizeVary()
 * @param {Record<string, string | string[]>} headers lower-cased request headers
 * @returns {boolean}
 */
function varyMatches (vary, headers) {
  for (const header in vary) {
    const expected = vary[header]
    const actual = headers[header]

    if (expected === null || expected === undefined) {
      if (actual !== undefined) return false
    } else if (Array.isArray(expected) || Array.isArray(actual)) {
      if (JSON.stringify(expected) !== JSON.stringify(actual)) return false
    } else if (actual !== expected) {
      return false
    }
  }

  return true
}

module.exports = { normalizeVary, normalizeHeaders, varyMatches }
