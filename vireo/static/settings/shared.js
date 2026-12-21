// The Settings page's boundary with shared code: the navbar's bridge
// (safeFetch, safeEventSource, showToast, the theme list, the editor cache,
// numbered navigation), vireo-utils.js, tauri-bridge.js, vireo-time.js, vireo-eta.js, the
// filter bar (vireo-filter.js), the folder browser (vireo-folder-browser.js),
// vireo-rsync-help.js, the sync panel and the page-hook registry. Page modules
// import these names from here instead of reaching for globals, so this file
// is the one list of what the page uses from shared code.
//
// The forwarders look the global up at call time, as a classic script does,
// so one replaced at runtime (tests stub safeFetch and pickDirectory) is still
// the one called, and a shared function that may be absent keeps its guard
// here. The helpers from vireo-utils.js are pure and loaded first by
// _navbar.html, so they are bound once.
// ES module.

export const escapeHtml = window.escapeHtml;
export const VireoTextSearch = window.VireoTextSearch;
export const escapeAttr = window.escapeAttr;
export const formatBytes = window.formatBytes;
/** The pipeline defaults and their slider conversions (vireo-utils.js). */
export const VireoPipelineConfig = window.VireoPipelineConfig;

/**
 * @template T
 * @param {string} url @param {RequestInit=} init @param {{toast?: boolean}=} options
 * @returns {Promise<T>}
 */
export function safeFetch(url, init, options) {
  return window.safeFetch(url, init, options);
}

/**
 * The navbar's job-stream reader.
 * @param {string} url @param {SettingsStreamCallbacks} callbacks
 */
export function safeEventSource(url, callbacks) {
  return window.safeEventSource(url, callbacks);
}

/** @param {string} message @param {string=} kind */
export function showToast(message, kind) {
  if (typeof window.showToast === 'function') window.showToast(message, kind);
}

/** Ask a yes/no question in the page (Vireo.confirm, vireo-utils.js). @param {VireoConfirmOptions} options */
export function confirmInPage(options) {
  return window.Vireo.confirm(options);
}

/** Show a notice in the page (Vireo.alert, vireo-utils.js). @param {VireoAlertOptions} options */
export function alertInPage(options) {
  return window.Vireo.alert(options);
}

/** 'smooth', or 'auto' when the user asked for reduced motion. */
export function preferredScrollBehavior() {
  return window.preferredScrollBehavior();
}

/** Open a link in the system browser (the navbar's bridge). @param {Event} event @param {string} url */
export function openExternalLink(event, url) {
  return window.openExternalLink(event, url);
}

/** The themes the navbar offers, or none before its bridge has loaded. */
export function themeList() {
  return window.getThemeList ? window.getThemeList() : [];
}

/** Switch the app's theme (the navbar's theme system). @param {string} themeId */
export function setTheme(themeId) {
  window.setTheme(themeId);
}

/** Drop the navbar's cached editor list so "Open in Editor" reads the saved one. */
export function invalidateEditorsCache() {
  if (typeof window.invalidateEditorsCache === 'function') window.invalidateEditorsCache();
}

/** Tell the navbar whether Cmd/Ctrl+1-9 follow tab order or fixed pages. @param {string} mode */
export function setNumberedNavigationMode(mode) {
  window.vireoSetNumberedNavigationMode(mode);
}

/** The user's time format (vireo-time.js). @param {Date} date @param {Intl.DateTimeFormatOptions=} options */
export function formatTime(date, options) {
  return window.VireoTime.time(date, options);
}

/** Apply a saved time-format choice to every time the app shows (vireo-time.js). @param {string} format */
export function setTimeFormat(format) {
  window.VireoTime.setFormat(format);
}

/** ' · ~4m left in this phase' for a running job, or '' (vireo-eta.js). @param {VireoEtaProgress} data */
export function estimateSuffix(data) {
  return window.VireoEta.estimateSuffix(data);
}

/** The placeholder for an editor's path, by platform (/config-defaults.js). */
export function editorPathPlaceholder() {
  return window.VIREO_EDITOR_PATH_PLACEHOLDER;
}

/** The filter bar's rule helpers (vireo-filter.js), or undefined when it is not loaded. */
export function filterBar() {
  return window.VireoFilter;
}

/** A folder browser over the shared overlay (vireo-folder-browser.js). @param {SettingsFolderBrowserOptions} options */
export function createFolderBrowser(options) {
  return new window.VireoFolderBrowser(options);
}

/**
 * List the commands that install rsync under a status line (vireo-rsync-help.js).
 * @param {HTMLElement|null} container @param {unknown} commands
 */
export function appendRsyncInstallCommands(container, commands) {
  window.appendRsyncInstallCommands(container, commands);
}

/** Refresh the sync panel's pending count, on pages that include the panel. */
export function checkPendingSync() {
  if (typeof window.checkPendingSync === 'function') window.checkPendingSync();
}

/** Whether the page runs in the desktop app (tauri-bridge.js). */
export function isTauri() {
  return typeof window.isVireoDesktop === 'function' && window.isVireoDesktop();
}

/** The desktop app's file dialog (tauri-bridge.js). @param {{title: string}} options */
export function pickFile(options) {
  return window.pickFile(options);
}

/** The desktop app's folder dialog (tauri-bridge.js). @param {string} title @param {{defaultPath?: string}=} options */
export function pickDirectory(title, options) {
  return window.pickDirectory(title, options);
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

/** @returns {Promise<UninstallPlan>} */
export function previewUninstall() {
  if (!window.__TAURI_INTERNALS__) throw new Error('Open the Vireo desktop app to uninstall.');
  return window.__TAURI_INTERNALS__.invoke('preview_uninstall');
}

/** @param {string[]} selected @param {string} stamp */
export function applyUninstall(selected, stamp) {
  if (!window.__TAURI_INTERNALS__) throw new Error('Open the Vireo desktop app to uninstall.');
  return window.__TAURI_INTERNALS__.invoke('apply_uninstall', {selected, stamp});
}

/** @returns {Promise<string>} */
export async function readUpdateChannel() {
  if (!window.__TAURI_INTERNALS__) throw new Error('Open the Vireo desktop app.');
  return window.__TAURI_INTERNALS__.invoke('update_channel');
}

/** @param {string} channel */
export async function saveUpdateChannel(channel) {
  if (!window.__TAURI_INTERNALS__) throw new Error('Open the Vireo desktop app.');
  return window.__TAURI_INTERNALS__.invoke('set_update_channel', {channel});
}
