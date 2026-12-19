// The Review page's boundary with the shared navbar, the lightbox, the filter
// bar (_filterbar.html), the sync panel (_sync_panel.html) and the classic
// shared scripts (vireo-utils.js, vireo-predictions.js, tauri-bridge.js,
// vireo-page-hooks.js). Page modules import these names from here instead of
// reaching for globals, so this file is the one list of what the page uses
// from shared code.
//
// The forwarders look the global up at call time, so a shared function that
// may be absent keeps its `typeof` guard here and one replaced at runtime
// (tests stub safeFetch and showToast) is still the one called. The escape
// helpers, VireoViewPreferences, VireoLoadingStatus and loadingPhotos come
// from vireo-utils.js, which _navbar.html loads first, and VireoFilter from
// the filter bar's script, which loads before the page; nobody replaces
// them, so they are bound once.
// ES module.

export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;
export const VireoFilter = window.VireoFilter;
export const VireoViewPreferences = window.VireoViewPreferences;
export const VireoLoadingStatus = window.VireoLoadingStatus;
export const loadingPhotos = window.loadingPhotos;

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
 * Open a link in the system browser (the navbar's bridge). The desktop webview
 * ignores a plain `target="_blank"` anchor; without the bridge the anchor's
 * own navigation is left to the browser.
 * @param {Event} event @param {string} url
 */
export function openExternalLink(event, url) {
  if (typeof window.openExternalLink === 'function') window.openExternalLink(event, url);
}

/** Say what a reveal-in-file-manager request did. @param {unknown} response */
export function showRevealFeedback(response) {
  if (typeof window.showRevealFeedback === 'function') window.showRevealFeedback(response);
}

/** @param {number|string} id @param {string} filename @param {ReviewLightboxPhoto[]} photos */
export function openLightbox(id, filename, photos) {
  window.openLightbox(id, filename, photos);
}

export function hasContextMenu() {
  return typeof window.openContextMenu === 'function';
}

/** @param {MouseEvent} event @param {ReviewMenuItem[]} items */
export function openContextMenu(event, items) {
  /** @type {NonNullable<Window['openContextMenu']>} */ (window.openContextMenu)(event, items);
}

/** Whether the page runs in the desktop app, which has no browser tabs. */
export function isTauri() {
  return typeof window.isTauri === 'function' && window.isTauri();
}

/** @param {KeyboardEvent} event @param {string} shortcut */
export function matchesShortcut(event, shortcut) {
  return window.matchesShortcut(event, shortcut);
}

/** A shortcut as the navbar prints it on a key cap. @param {string} shortcut */
export function formatShortcut(shortcut) {
  return window.formatShortcut(shortcut);
}

/**
 * Publish the configured shortcuts to the navbar (its `?` sheet and hotkeys
 * read them).
 *
 * @param {Record<string, Record<string, string>>} shortcuts
 */
export function publishKeyboardShortcuts(shortcuts) {
  window._vireoShortcuts = shortcuts;
}

// ---- photo URLs and edit state (lightbox/photo-urls.js and overlays.js) ----

/**
 * The navbar's thumbnail URL for a prediction's photo, or the plain one where
 * the navbar's builder is not loaded.
 * @param {ReviewPrediction|number|string} photoOrId
 */
export function thumbnailUrl(photoOrId) {
  var photoId = photoOrId && typeof photoOrId === 'object' ? photoOrId.photo_id : photoOrId;
  return window.vireoThumbnailUrl
    ? window.vireoThumbnailUrl(photoOrId)
    : '/thumbnails/' + photoId + '.jpg';
}

/** @param {number|string} id @param {number} size */
export function vireoPreviewUrl(id, size) {
  return window.vireoPreviewUrl(id, size);
}

/** Whether the photo's saved edit rotates or flips it, which moves its detection boxes. @param {number} id */
export function photoHasOrientationEdit(id) {
  return typeof window.vireoPhotoHasOrientationEdit === 'function' && window.vireoPhotoHasOrientationEdit(id);
}

/**
 * Seed the lightbox's edit-recipe cache from a loaded row, unless this tab
 * wrote a newer recipe for the photo.
 * @param {number} id @param {ReviewRecipe|undefined} recipe
 */
export function rememberPhotoEditRecipe(id, recipe) {
  if (typeof window.vireoRememberPhotoEditRecipe === 'function') {
    window.vireoRememberPhotoEditRecipe(id, recipe, {skipIfLocallyWritten: true});
  }
}

/** @param {ReviewRecipe|undefined} recipe */
export function _lbRecipeHasGeometricEdit(recipe) {
  return window._lbRecipeHasGeometricEdit(recipe);
}

// ---- context-menu items and send-elsewhere actions the navbar builds ----

/** The reveal command's label for this platform ("Reveal in Finder", ...). */
export function revealLabel() {
  return window.VIREO_REVEAL_LABEL;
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

/** @param {number} id */
export function submitToInat(id) {
  if (typeof window.submitToInat === 'function') window.submitToInat(id);
}

/** @param {number[]} ids */
export function developPhotos(ids) {
  if (typeof window.developPhotos === 'function') window.developPhotos(ids);
}

/** @param {number} id */
export function openInBrowse(id) {
  window.openInBrowse(id);
}

/**
 * Hand the photo editor the list its Prev/Next walks and the photo it opens on.
 * @param {number[]} ids @param {number} current
 */
export function setEditNavList(ids, current) {
  if (window.vireoEditNav) {
    window.vireoEditNav.setList(ids, current);
    window.vireoEditNav.setLastPhoto(current);
  }
}

// ---- grouped decisions (vireo-predictions.js) ----

/** The prediction ids an accept response says it decided. @param {unknown} applied */
export function decidedPredictionIds(applied) {
  return window.Vireo.predictions.decidedPredictionIds(applied);
}

/** A tracker of the rows one batch run has already decided. */
export function groupedDecisionTracker() {
  return window.Vireo.predictions.groupedDecisionTracker();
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
