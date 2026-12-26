// The Review Photo Locations page's boundary with the shared navbar, the
// lightbox, the classic shared scripts (vireo-utils.js, vireo-time.js,
// vireo-page-hooks.js), the sync panel (_sync_panel.html) and the third-party
// map scripts (Google Maps, Leaflet). Page modules import these names from
// here instead of reaching for globals, so this file is the one list of what
// the page uses from shared code.
//
// The forwarders look the global up at call time, so a shared function that
// is absent keeps its `typeof` guard here and one replaced at runtime (tests
// stub safeFetch and showToast) is still the one called. The escape helpers
// are loaded first by _navbar.html and nobody replaces them, so they are
// bound once.

export const escapeHtml = window.escapeHtml;
export const VireoTextSearch = window.VireoTextSearch;
export const escapeAttr = window.escapeAttr;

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

/**
 * A capture time in the user's time format (vireo-time.js).
 * @param {string|null|undefined} value @param {boolean} seconds @param {Intl.DateTimeFormatOptions} options
 */
export function captureDateTime(value, seconds, options) {
  return window.VireoTime.captureDateTime(value, seconds, options);
}

export function hasLightbox() {
  return typeof window.openLightbox === 'function';
}

/** @param {number} id @param {string} filename @param {LocationPhoto[]} photos */
export function openLightbox(id, filename, photos) {
  /** @type {NonNullable<Window['openLightbox']>} */ (window.openLightbox)(id, filename, photos);
}

/** Close the shared lightbox; does nothing where the navbar published no closeLightbox. */
export function closeLightbox() {
  if (typeof window.closeLightbox === 'function') window.closeLightbox();
}

// ---- the sync panel (_sync_panel.html), whose classic scripts load first ----

/** Refresh the pending-changes notice (sync-panel/status.js). */
export function checkPendingSync() {
  return window.checkPendingSync();
}

/** Open the Review Changes dialog (sync-panel/preview-load.js). */
export function openSyncPreview() {
  return window.openSyncPreview();
}

// ---- Google Maps and Leaflet, loaded on demand by map.js ----

/** The Google Maps API, or undefined until its script has loaded. */
export function googleMapsIfLoaded() {
  return window.google;
}

/**
 * The Google Maps API, for code that runs only once initMap() has loaded it
 * (`state.mapMode === 'google'`, or a Places service or map built from it).
 *
 * @returns {typeof google}
 */
export function googleMaps() {
  return /** @type {typeof google} */ (window.google);
}

/**
 * The Maps script calls back a global by name (`&callback=_gmapsCallback`);
 * Browse and Keywords set the same name for their own loaders.
 *
 * @param {() => void} callback
 */
export function setGoogleMapsCallback(callback) {
  window._gmapsCallback = callback;
}

/** Leaflet, or undefined until its script has loaded. */
export function leafletIfLoaded() {
  return window.L;
}

/**
 * Leaflet, for code that runs only on a Leaflet map (`state.mapMode ===
 * 'leaflet'`), which initMap() builds after the script loaded.
 *
 * @returns {typeof L}
 */
export function leaflet() {
  return /** @type {typeof L} */ (window.L);
}

/**
 * Hand the navbar the functions it calls on this page, through the page-hook
 * registry (vireo-page-hooks.js). The page writes no globals of its own;
 * `test_module_pages.py` holds the names registered to the page's `pageHooks`
 * in frontend-module-pages.json.
 *
 * @param {VireoPageHooks} hooks
 */
export function registerPageHooks(hooks) {
  window.Vireo.registerPageHooks(hooks);
}

export const {postOperation, previewRequest} = window.vireoOperations;
