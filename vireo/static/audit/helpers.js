// Helpers every check shares: element lookup, the status line's
// found/clean/error states, and posting an audit action.
// ES module.

import { safeFetch } from './shared.js';

/** @param {string} id */
export function byId(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @param {unknown} error */
export function errorMessage(error) {
  return error instanceof Error ? error.message : String(error);
}

/** POST JSON to an audit action, ignoring failures (safeFetch already toasts them). @param {string} url @param {unknown} body */
export async function postAuditAction(url, body) {
  try {
    return /** @type {{warning?: string, resolved?: number} | null} */ (await safeFetch(url, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    }));
  } catch(e) {
    return null;
  }
}

/** '1 folder' or '1,204 folders'. @param {number} count @param {string} one @param {string} [many] */
export function counted(count, one, many) {
  return count.toLocaleString() + ' ' + (count === 1 ? one : many || one + 's');
}

/**
 * Show a check's outcome in its status line: a warning colour and the count
 * of what it found, the accent colour and `clean` when it found nothing.
 *
 * `many` is the plural of `one` when appending 's' would be wrong
 * ('camera clocks to review', not 'camera clock to reviews').
 *
 * @param {HTMLElement} status @param {number} count @param {string} one @param {string} clean @param {string} [many]
 */
export function showCheckResult(status, count, one, clean, many) {
  status.textContent = count > 0 ? counted(count, one, many) + ' found' : clean;
  status.style.color = count > 0 ? 'var(--warning)' : 'var(--accent)';
}

/** @param {HTMLElement} status @param {unknown} error */
export function showCheckError(status, error) {
  status.textContent = 'Error: ' + errorMessage(error);
  status.style.color = 'var(--danger)';
}
