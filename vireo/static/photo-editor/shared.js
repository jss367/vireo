// The Photo Editor's boundary with shared code: the navbar and lightbox (ES
// modules whose bridge, navbar-globals.js, publishes what pages use as
// globals), vireo-utils.js, tauri-bridge.js, and the classic helper scripts
// photo_editor.html loads before the page (vireo-folder-browser.js,
// vireo-export-presets.js, vireo-export-collisions.js, vireo-export-job.js,
// vireo-batch-edits.js). Page modules import these names from here instead of
// reaching for globals, so this file is the one list of what the page uses
// from shared code. It reads the globals rather than importing the navbar's
// modules, so the page's type-check project stays its own.
//
// Functions are forwarders that look the global up at call time, as a classic
// script does, so one replaced at runtime (tests stub safeFetch and
// submitToInat) is still the one called, and a shared function that may be
// absent keeps its guard here. The controller objects are bound once: every
// script that defines them runs before the page's modules, and nothing
// replaces them.
// ES module.

/** @typedef {Window & typeof globalThis} SharedGlobals */

/**
 * A function that calls the global `name` when it is called.
 *
 * @template {keyof SharedGlobals} K
 * @param {K} name
 * @returns {NonNullable<SharedGlobals[K]>}
 */
function forward(name) {
  return /** @type {NonNullable<SharedGlobals[K]>} */ (/** @type {unknown} */ (function(/** @type {unknown[]} */ ...args) {
    return /** @type {Function} */ (/** @type {unknown} */ (window[name])).apply(window, args);
  }));
}

// ---- vireo-utils.js and the time formatter ----
export const VireoViewPreferences = window.VireoViewPreferences;
export const VireoTime = window.VireoTime;

/** Ask a yes/no question in the page (Vireo.confirm, vireo-utils.js). @param {VireoConfirmOptions} options */
export function confirmInPage(options) {
  return window.Vireo.confirm(options);
}

/** Ask for a line of text in the page (Vireo.prompt, vireo-utils.js); null when cancelled. @param {VireoPromptOptions} options */
export function promptInPage(options) {
  return window.Vireo.prompt(options);
}

/**
 * Hand the page hooks the shared navbar and the export modal's controllers
 * call to the page-hook registry (vireo-page-hooks.js). `test_module_pages.py`
 * holds the names registered to the page's `pageHooks` in
 * frontend-module-pages.json.
 *
 * @param {VireoPageHooks} hooks
 */
export function registerPageHooks(hooks) {
  window.Vireo.registerPageHooks(hooks);
}

// ---- the navbar (navbar-globals.js) ----
export const safeFetch = forward('safeFetch');
export const doUndo = forward('doUndo');
export const doRedo = forward('doRedo');

/** @param {string} message @param {string=} kind */
export function showToast(message, kind) {
  if (typeof window.showToast === 'function') window.showToast(message, kind);
}

/** Whether the navbar's toast is loaded; without it the editor reports in its status line. */
export function hasToast() {
  return typeof window.showToast === 'function';
}

/** Redraw the navbar's undo/redo buttons, which show the editor's working history. */
export function renderHistoryControls() {
  if (window.renderHistoryControls) window.renderHistoryControls();
}

/** Whether the navbar's context menu is loaded. */
export function hasContextMenu() {
  return typeof window.openContextMenu === 'function';
}

/** @param {MouseEvent} event @param {EditorMenuItem[]} items */
export function openContextMenu(event, items) {
  window.openContextMenu?.(event, items);
}

/** The navbar's edit navigation (photo list, last photo, copied recipe), when loaded. */
export function editNav() {
  return window.vireoEditNav;
}

/**
 * Tell the navbar's edit-recipe cache what was saved, so Browse and the
 * lightbox show the saved edit.
 *
 * @param {Record<string, EditorRecipe|null>} updates
 */
export function refreshEditRecipeCache(updates) {
  if (typeof window.vireoRefreshEditRecipeCache === 'function') window.vireoRefreshEditRecipeCache(updates);
}

/** Point the navbar's links at the photo the editor now shows. */
export function refreshNavigationHrefs() {
  if (typeof window.vireoRefreshNavigationHrefs === 'function') window.vireoRefreshNavigationHrefs();
}

/** Open the iNaturalist upload for a photo, where the navbar provides it. @param {number} photoId */
export function submitToInat(photoId) {
  if (typeof window.submitToInat === 'function') window.submitToInat(photoId);
}

// ---- tauri-bridge.js ----
/** Whether the page can ask the desktop app (or the browser) for a folder. */
export function hasDirectoryPicker() {
  return typeof window.pickDirectory === 'function';
}

export const pickDirectory = forward('pickDirectory');

/** Whether the page runs inside the desktop app. */
export function isTauri() {
  return typeof window.isVireoDesktop === 'function' && window.isVireoDesktop();
}

// ---- the folder browser, the export modal's controllers, batch edits ----
export const VireoFolderBrowser = window.VireoFolderBrowser;
export const VireoExportPresets = window.VireoExportPresets;
export const VireoExportCollisions = window.VireoExportCollisions;
export const VireoExportJob = window.VireoExportJob;
export const VireoBatchEdits = window.VireoBatchEdits;

/** @type {Window['buildPhotoMenu']} */
export function buildPhotoMenu(ids, options) {
  return window.buildPhotoMenu(ids, options);
}

export {exportHistory} from '../export-history/panel.js';

export {bindPhotoExport} from '../google-photos/upload.js';
