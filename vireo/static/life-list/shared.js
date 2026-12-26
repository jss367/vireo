// The Life List page's boundary with the shared navbar, the lightbox and the
// shared classic scripts (vireo-utils.js). Page modules import these names from here instead of
// reaching for globals, so this file is the one list of what the page uses
// from shared code.
//
// The forwarders look the global up at call time, as the classic page did, so
// a shared function that is absent keeps its `typeof` guard here and one
// replaced at runtime (tests stub showToast and safeFetch) is still the one
// called. The escape, view-preference and text-search helpers are loaded first
// by _navbar.html and nobody replaces them, so they are bound once.

export {LIFE_LIST_EXPORT_COLUMNS} from '../life-export/columns.js';

export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;
export const photoThumbnailUrl = window.photoThumbnailUrl;
export const VireoViewPreferences = window.VireoViewPreferences;
export const VireoTextSearch = window.VireoTextSearch;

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

export function hasEventSource() {
  return typeof window.safeEventSource === 'function';
}

/** @param {string} url @param {LifeJobStreamCallbacks} callbacks */
export function safeEventSource(url, callbacks) {
  return /** @type {NonNullable<Window['safeEventSource']>} */ (window.safeEventSource)(url, callbacks);
}

export function hasLightbox() {
  return typeof window.openLightbox === 'function';
}

/** @param {number} id @param {string} filename @param {LifePhoto[]} photos */
export function openLightbox(id, filename, photos) {
  /** @type {NonNullable<Window['openLightbox']>} */ (window.openLightbox)(id, filename, photos);
}

/** The photo the shared lightbox is showing or loading. */
export function lightboxRequestedPhotoId() {
  return window.vireoLightboxSession.requestedPhotoId();
}

/**
 * Hand the page hooks the shared navbar calls to the page-hook registry
 * (vireo-page-hooks.js). The page writes no globals; `test_module_pages.py`
 * holds the names registered to the page's `pageHooks` in
 * frontend-module-pages.json.
 *
 * @param {VireoPageHooks} hooks
 */
export function registerPageHooks(hooks) {
  window.Vireo.registerPageHooks(hooks);
}
