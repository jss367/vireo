export {bindAxes,choicePath,drawSavedViews} from '../library-sidebar/sidebar.js';
export {request,taxonChip} from '../library-sidebar/shared.js';
export {el,button,failure} from '../library-sidebar/controls.js';

// Shared navbar, job stream and folder picker APIs.
export const photoThumbnailUrl = window.photoThumbnailUrl;
// A new publishing estimate cancels the one before it.
export const preflightRequest = window.vireoOperations.previewRequest('website-preflight');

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

/** @param {string} url @param {WebsiteJobStreamCallbacks} callbacks */
export function safeEventSource(url, callbacks) {
  return /** @type {NonNullable<Window['safeEventSource']>} */ (window.safeEventSource)(url, callbacks);
}

/** The desktop app's native folder picker (tauri-bridge.js), where there is one. */
export function hasPickDirectory() {
  return typeof window.pickDirectory === 'function';
}

/** @param {string} title @param {{defaultPath?: string}} options */
export function pickDirectory(title, options) {
  return /** @type {NonNullable<Window['pickDirectory']>} */ (window.pickDirectory)(title, options);
}

/** Whether the page runs in the desktop app (tauri-bridge.js). */
export function isTauriApp() {
  return typeof window.isVireoDesktop === 'function' && window.isVireoDesktop();
}

/**
 * The shared folder browser (vireo-folder-browser.js).
 * @param {ConstructorParameters<typeof VireoFolderBrowser>[0]} options
 */
export function createFolderBrowser(options) {
  return new window.VireoFolderBrowser(options);
}

/** @param {WebsitePublishProgress} progress */
export function estimateSuffix(progress) {
  var phase = window.VireoEta.estimateSuffix(progress);
  var overall = progress.job_eta?.overall;
  return overall ? phase + ' · Rough overall ETA ' + window.VireoEta.estimateRange(overall) : phase;
}

export const jobLink = window.vireoJobLink;

/** Ask a yes/no question in the page. @param {VireoConfirmOptions} options */
export function confirmInPage(options) {
  return window.Vireo.confirm(options);
}
