// The Pipeline Review page's boundary with the shared navbar, the lightbox,
// the sync panel (_sync_panel.html) and the classic shared scripts
// (vireo-utils.js, vireo-time.js, tauri-bridge.js, vireo-page-hooks.js). Page
// modules import these names from here instead of reaching for globals, so
// this file is the one list of what the page uses from shared code.
//
// The forwarders look the global up at call time, so a shared function that
// may be absent keeps its `typeof` guard here and one replaced at runtime
// (tests stub safeFetch and showToast) is still the one called. The escape
// helpers, VireoTextSearch, VireoPipelineConfig and loadingPhotos come from
// vireo-utils.js, which _navbar.html loads first; nobody replaces them, so
// they are bound once.
// ES module.

// The burst comparison modules are shared by both review pages.
export {
  bindBurstComparison, comparisonItems, focusBurstFrame, inComparisonGrid, resetBurstComparison,
  showBurstLayout, stageFrameDecision, stepBurstFrame, syncBurstComparison,
} from '../burst-review/comparison.js';
export {
  decisionButtons, frameTransform, gridWidth, usableEye,
} from '../burst-review/frames.js';

export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;
export const VireoTextSearch = window.VireoTextSearch;
export const VireoPipelineConfig = window.VireoPipelineConfig;
export const loadingPhotos = window.loadingPhotos;

/**
 * The navbar's fetch wrapper. ReviewSafeFetch (types/pages/pipeline-review.d.ts)
 * gives each endpoint the page calls its response type.
 */
export const safeFetch = /** @type {ReviewSafeFetch} */ (
  function(/** @type {string} */ url, /** @type {RequestInit=} */ init, /** @type {{toast?: boolean}=} */ options) {
    return window.safeFetch(url, init, options);
  }
);

/** @param {string} message @param {string=} kind */
export function showToast(message, kind) {
  window.showToast(message, kind);
}

/** Say what a reveal-in-file-manager request did. @param {unknown} response */
export function showRevealFeedback(response) {
  if (typeof window.showRevealFeedback === 'function') window.showRevealFeedback(response);
}

/** Whether the page runs in the desktop app, which has no browser tabs. */
export function isTauri() {
  return typeof window.isVireoDesktop === 'function' && window.isVireoDesktop();
}

/** A capture timestamp's time of day, in the user's time format. @param {string | null | undefined} value */
export function captureTime(value) {
  return window.VireoTime.captureTime(value);
}

/** Whether the photo's saved edit rotates, flips or crops it, which moves its eye position. @param {unknown} recipe */
export function _lbRecipeHasGeometricEdit(recipe) {
  return window._lbRecipeHasGeometricEdit(recipe);
}

/**
 * The navbar's thumbnail URL for a photo, or the plain one where the
 * navbar's builder is not loaded.
 * @param {ReviewPhoto | number} photoOrId
 */
export function thumbnailUrl(photoOrId) {
  var photoId = typeof photoOrId === 'object' ? photoOrId.id : photoOrId;
  return window.vireoThumbnailUrl
    ? window.vireoThumbnailUrl(photoOrId)
    : '/thumbnails/' + photoId + '.jpg';
}

// ---- the lightbox ----

export function hasLightbox() {
  return typeof window.openLightbox === 'function';
}

/** @param {number} photoId @param {string} filename @param {ReviewPhoto[]} photos @param {ReviewLightboxOptions} options */
export function openLightbox(photoId, filename, photos, options) {
  window.openLightbox(photoId, filename, photos, options);
}

/** Whether the lightbox can be switched to read-only while it is open. */
export function canSetLightboxReadOnly() {
  return typeof window.setLightboxReadOnlyMode === 'function';
}

/** @param {boolean} readOnly @param {string | undefined} message */
export function setLightboxReadOnlyMode(readOnly, message) {
  /** @type {NonNullable<Window['setLightboxReadOnlyMode']>} */ (window.setLightboxReadOnlyMode)(readOnly, message);
}

/** The photo the open lightbox was asked to show, or null. */
export function lightboxRequestedPhotoId() {
  return window.vireoLightboxSession ? window.vireoLightboxSession.requestedPhotoId() : null;
}

/** Whether the lightbox can show a flag that Group Review has staged but not saved. */
export function canShowProvisionalFlags() {
  return typeof window.setLightboxProvisionalFlag === 'function';
}

/** @param {number} photoId @param {string} flag */
export function setLightboxProvisionalFlag(photoId, flag) {
  window.setLightboxProvisionalFlag?.(photoId, flag);
}

/** @param {number[]} photoIds */
export function clearLightboxProvisionalFlags(photoIds) {
  if (typeof window.clearLightboxProvisionalFlags === 'function') window.clearLightboxProvisionalFlags(photoIds);
}

// ---- the context menu and the commands the navbar builds for it ----

export function hasContextMenu() {
  return typeof window.openContextMenu === 'function';
}

/** @param {MouseEvent} event @param {ReviewMenuItem[]} items */
export function openContextMenu(event, items) {
  /** @type {NonNullable<Window['openContextMenu']>} */ (window.openContextMenu)(event, items);
}

/** @param {number[]} ids @returns {ReviewMenuItem[]} */
export function speciesHighlightMenuItems(ids) {
  return typeof window.buildSpeciesHighlightMenuItems === 'function'
    ? window.buildSpeciesHighlightMenuItems(ids, {showFetchFallback: true})
    : [];
}

/** @param {number[]} ids @returns {ReviewMenuItem[]} */
export function speciesRepresentativeMenuItems(ids) {
  return typeof window.buildSpeciesRepresentativeMenuItems === 'function'
    ? window.buildSpeciesRepresentativeMenuItems(ids, {showFetchFallback: true})
    : [];
}

/** @param {number[]} ids @returns {ReviewMenuItem[]} */
export function openInEditorMenuItems(ids) {
  return typeof window.buildOpenInEditorMenuItems === 'function'
    ? window.buildOpenInEditorMenuItems(ids)
    : [];
}

export function canDevelopPhotos() {
  return typeof window.developPhotos === 'function';
}

/** @param {number[]} ids */
export function developPhotos(ids) {
  window.developPhotos?.(ids);
}

/** @param {number} id */
export function openInBrowse(id) {
  window.openInBrowse?.(id);
}

/**
 * Hand the photo editor the list its Prev/Next walks and the photo it opens on.
 * @param {ReviewPhoto[]} list @param {number} current
 */
export function setEditNavList(list, current) {
  if (window.vireoEditNav) {
    window.vireoEditNav.setList(list, current);
    window.vireoEditNav.setLastPhoto(current);
  }
}

// ---- the native Photo menu and undo/redo ----

/** The photos a native-menu command acts on when the page has no selection helper for it. */
export function nativeMenuActivePhotoIds() {
  return typeof window.nativeMenuActivePhotoIds === 'function' ? window.nativeMenuActivePhotoIds() : [];
}

/** The photo ids a native-menu command acts on instead of the selection. */
export function nativeMenuPhotoIdsOverride() {
  return window._vireoNativeMenuPhotoIdsOverride;
}

/** @param {number[] | null} ids */
export function setNativeMenuPhotoIdsOverride(ids) {
  window._vireoNativeMenuPhotoIdsOverride = ids;
}

/** Whether an undo or redo is still being applied. */
export function historyBusy() {
  return !!(window.vireoHistoryBusy && window.vireoHistoryBusy());
}

// ---- the sync panel (_sync_panel.html), whose classic scripts load first ----

/** Refresh the pending-changes notice (sync-panel/status.js). */
export function checkPendingSync() {
  return window.checkPendingSync();
}

/**
 * Hand the navbar and lightbox the functions they call on this page, through
 * the page-hook registry (vireo-page-hooks.js). The page writes no globals of
 * its own; `test_module_pages.py` holds the names registered to the page's
 * `pageHooks` in frontend-module-pages.json.
 *
 * @param {VireoPageHooks} hooks
 */
export function registerPageHooks(hooks) {
  window.Vireo.registerPageHooks(hooks);
}

/** @type {Window['buildPhotoMenu']} */
export function buildPhotoMenu(ids, options) {
  return window.buildPhotoMenu(ids, options);
}

export const reviewReadiness = window.VireoReviewReadiness;
