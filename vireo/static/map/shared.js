// The Map page's boundary with the shared navbar, the filter bar, the classic
// shared scripts (vireo-utils.js, vireo-time.js) and Leaflet. Page modules
// import these names from here instead of reaching for globals, so this file
// is the one list of what the page uses from shared code.
//
// The forwarders look the global up at call time, so a shared function that
// is absent keeps its `typeof` guard here and one replaced at runtime (tests
// stub safeFetch and Leaflet) is still the one called. The escape helpers and
// photoThumbnailUrl come from vireo-utils.js, which _navbar.html loads first
// and nobody replaces, so they are bound once.

export const {followOperation, failure} = window.vireoOperations;
export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;
export const photoThumbnailUrl = window.photoThumbnailUrl;

/**
 * @template T
 * @param {string} url @param {RequestInit=} init @param {{toast?: boolean}=} options
 * @returns {Promise<T>}
 */
export function safeFetch(url, init, options) {
  return window.safeFetch(url, init, options);
}

/** @param {string} message @param {string=} kind */
export function showToast(message, kind) {
  if (typeof window.showToast === 'function') window.showToast(message, kind);
}

/** A capture time in the user's time format (vireo-time.js). @param {string} value */
export function captureDateTime(value) {
  return window.VireoTime.captureDateTime(value);
}

/**
 * The shared filter bar (vireo-filter.js), which _filterbar.html loads before
 * the page's module; undefined if that script did not load.
 */
export function filterBar() {
  return window.VireoFilter;
}

/**
 * Leaflet with the markercluster plugin. map.html loads both scripts deferred
 * ahead of the page's module, so they have run before any page code does.
 *
 * When the CDN did not deliver Leaflet the page cannot start, and this throws
 * with the message a bare `L` gives. The user-first Map scenario
 * (vireo/testing/userfirst/scenarios/map_geo.py) reads that message as a CDN
 * outage, not a page bug.
 *
 * @returns {typeof L}
 */
export function leaflet() {
  if (!window.L) throw new ReferenceError('L is not defined');
  return window.L;
}
