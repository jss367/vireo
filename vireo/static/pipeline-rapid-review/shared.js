// The Rapid Review page's boundary with the shared navbar, the Keymap
// (keymap.js), vireo-utils.js and the shortcut editor's labels. Page modules
// import these names from here instead of reaching for globals, so this file
// is the one list of what the page uses from shared code.
//
// The forwarders look the global up at call time, as a classic script does,
// so one replaced at runtime (tests stub showToast and safeFetch) is still the
// one called, and a shared function that may be absent keeps its guard here.
// The escape helpers are pure and loaded first by _navbar.html, so they are
// bound once.

// The burst comparison modules are shared by both review pages.
export {
  focusBurstFrame, resetBurstComparison, showBurstInspector, showBurstLayout, stageFrameDecision,
  stepBurstFrame, comparisonItems, syncBurstComparison,
} from '../burst-review/comparison.js';
export {
  bindBurstPreviews, renderBurstPreviews, resetPan, toggleEyes, updateInspectorCrop,
} from '../burst-review/previews.js';

export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;

/** The navbar's safeFetch, typed per endpoint this page reads (pipeline-rapid-review.d.ts). */
export const safeFetch = /** @type {RapidSafeFetch} */ (
  /** @param {string} url @param {RequestInit=} init @param {{toast?: boolean}=} options */
  function(url, init, options) { return window.safeFetch(url, init, options); }
);

/** @param {string} message @param {string=} kind */
export function showToast(message, kind) {
  if (typeof window.showToast === 'function') window.showToast(message, kind);
}

/** Redraw the navbar's undo/redo buttons, which show the page's staged decisions. */
export function renderHistoryControls() {
  if (typeof window.renderHistoryControls === 'function') window.renderHistoryControls();
}

/**
 * The navbar's thumbnail URL for a photo, or the plain one where the navbar's
 * builder is not loaded.
 * @param {RapidPhoto|number} photoOrId
 */
export function thumbnailUrl(photoOrId) {
  var photoId = photoOrId && typeof photoOrId === 'object' ? photoOrId.id : photoOrId;
  return window.vireoThumbnailUrl
    ? window.vireoThumbnailUrl(photoOrId)
    : '/thumbnails/' + photoId + '.jpg';
}

/** A shortcut as the navbar prints it on a key cap. @param {string} shortcut */
export function formatShortcut(shortcut) {
  return window.formatShortcut(shortcut);
}

/** Make `scope` the Keymap scope whose shortcuts the dispatcher runs. @param {string} scope */
export function setKeymapScope(scope) {
  if (window.Keymap && window.Keymap.setScope) window.Keymap.setScope(scope);
}

/**
 * Add one shortcut to a Keymap scope.
 * @param {string} scope
 * @param {{key:string;name:string;description:string;category:string;repeat?:boolean;action:()=>boolean}} shortcut
 */
export function registerScopedShortcut(scope, shortcut) {
  window.Keymap.register?.(scope, shortcut);
}

/** Give Esc to `handler` until the returned token is popped. @param {() => void} handler */
export function pushEsc(handler) {
  return window.Keymap.pushEsc(handler);
}

/** @param {number} token */
export function popEsc(token) {
  window.Keymap.popEsc(token);
}

/**
 * Publish the configured shortcuts to the navbar (its `?` sheet and hotkeys
 * read them). Contexts the navbar already holds win over the configured ones.
 *
 * @param {Record<string, Record<string, string>>} shortcuts
 */
export function publishKeyboardShortcuts(shortcuts) {
  window._vireoShortcuts = {...shortcuts, ...window._vireoShortcuts};
}

/**
 * The shortcut editor's action labels and the effective Rapid Review
 * bindings (shortcuts/labels.js). The navbar loads the same module, so this
 * resolves to its instance.
 */
export function loadShortcutLabels() {
  return import('../shortcuts/labels.js');
}

/**
 * Hand the page hooks the shared navbar calls to the page-hook registry
 * (vireo-page-hooks.js). `test_module_pages.py` holds the names registered to
 * the page's `pageHooks` in frontend-module-pages.json.
 *
 * @param {VireoPageHooks} hooks
 */
export function registerPageHooks(hooks) {
  window.Vireo.registerPageHooks(hooks);
}

/** @param {number[]} ids */
export function clearProvisionalFlags(ids) {
  window.clearLightboxProvisionalFlags(ids);
}

/** @param {number} id @param {RapidZone} zone */
export function syncProvisionalFlag(id, zone) {
  window.setLightboxProvisionalFlag(id, zone === 'pick' ? 'flagged' : zone === 'reject' ? 'rejected' : 'none');
}

/** @param {unknown} recipe */
export function hasGeometricEdit(recipe) {
  return window._lbRecipeHasGeometricEdit(recipe);
}

export const reviewReadiness = window.VireoReviewReadiness;
