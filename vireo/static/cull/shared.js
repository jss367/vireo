export {burstCommand} from '../burst-review/keyboard.js';
// Shared burst controls, with page-local selection and save semantics.
export {
  focusBurstFrame, pairReference, showBurstLayout, stageFrameDecision, stepBurstFrame,
} from '../burst-review/comparison.js';
export {
  bindBurstPreviews, renderBurstPreviews, resetPan, toggleEyes, updateInspectorCrop,
} from '../burst-review/previews.js';

// The Cull page's boundary with the shared navbar, the lightbox and the
// shared classic scripts (vireo-utils.js, vireo-browse-compare.js,
// vireo-time.js, keymap.js). Page modules import these names from here
// instead of reaching for globals, so this file is the one list of what the
// page uses from shared code.
//
// The forwarders look the global up at call time, so a shared function that
// is absent keeps its `typeof` guard here and one replaced at runtime (tests
// stub showToast and safeFetch) is still the one called. The escape helpers
// and shared utilities from vireo-utils.js are bound once at page load.

export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;
export const VireoPipelineConfig = window.VireoPipelineConfig;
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

/** @param {number} id @param {string} filename @param {{id: number, filename: string}[]} photos */
export function openLightbox(id, filename, photos) {
  window.openLightbox(id, filename, photos);
}

/**
 * The navbar's delete dialog for a set of photos.
 * @param {number[]} ids @param {number} count
 * @param {(data: {failed_photo_ids?: number[]}) => void} onComplete
 */
export function showDeleteDialog(ids, count, onComplete) {
  window.showDeleteDialog(ids, count, onComplete);
}

/** Ask a yes/no question in the page (Vireo.confirm, vireo-utils.js). @param {VireoConfirmOptions} options */
export function confirmInPage(options) {
  return window.Vireo.confirm(options);
}

/**
 * The navbar's thumbnail URL for a photo, or the plain one where the navbar's
 * builder is not loaded.
 * @param {CullDisplayPhoto} photo
 */
export function thumbnailUrl(photo) {
  return window.vireoThumbnailUrl ? window.vireoThumbnailUrl(photo) : '/thumbnails/' + photo.photo_id + '.jpg';
}

/** Whether the navbar is running an undo or redo. */
export function historyBusy() {
  return !!(window.vireoHistoryBusy && window.vireoHistoryBusy());
}

/** A capture time in the user's time format (vireo-time.js). @param {string} value */
export function captureTime(value) {
  return window.VireoTime.captureTime(value);
}

/**
 * Put a handler on the shared Esc stack (keymap.js); null where there is
 * no Keymap.
 * @param {() => void} handler @returns {number | null}
 */
export function pushEsc(handler) {
  return window.Keymap?.pushEsc(handler) ?? null;
}

/** @param {number} token */
export function popEsc(token) {
  window.Keymap?.popEsc(token);
}

/**
 * A side-by-side comparison controller (vireo-browse-compare.js, which the
 * template loads before the page's entry module).
 * @param {Parameters<Window['VireoBrowseCompare']['create']>[0]} options
 */
export function createBrowseCompare(options) {
  return window.VireoBrowseCompare.create(options);
}

/**
 * Bind the comparison overlay's close, reset and step controls.
 * @param {() => Pick<CullCompare, 'close' | 'resetViews' | 'step'> | null} getCompare
 */
export function bindBrowseCompareControls(getCompare) {
  window.VireoBrowseCompare.bindControls(document, getCompare);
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

export const reviewReadiness = window.VireoReviewReadiness;
