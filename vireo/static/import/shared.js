// The Import page's boundary with the shared classic scripts: vireo-utils.js
// (formatBytes, preferredScrollBehavior, Vireo.confirm), the shared folder
// browser (vireo-folder-browser.js), tauri-bridge.js's native folder picker,
// vireo-rsync-help.js, vireo-eta.js and import-recovery.js. Page modules import these names
// from here instead of reaching for globals, so this file is the one list of
// what the page uses from shared code. The page reads no navbar function: its
// requests are plain fetch() and EventSource calls.
//
// The forwarders look the global up at call time, as a classic script does, so
// one replaced at runtime (a test's window.pickDirectory) is still the one
// called, and a function that may be absent keeps its guard here. formatBytes
// is pure and loaded first by _navbar.html, so it is bound once.
//
// The page registers no page hooks: nothing in the navbar or the lightbox
// calls into Import.
// ES module.

export const formatBytes = window.formatBytes;

/** 'smooth', or 'auto' when the user asked for reduced motion. */
export function preferredScrollBehavior() {
  return window.preferredScrollBehavior();
}

/** Ask a yes/no question in the page (Vireo.confirm, vireo-utils.js). @param {VireoConfirmOptions} options */
export function confirmInPage(options) {
  return window.Vireo.confirm(options);
}

/** How to install GNU rsync on this platform (vireo-rsync-help.js). */
export function rsyncInstallHint() {
  return window.rsyncInstallHint();
}

/**
 * The shared folder browser (vireo-folder-browser.js, loaded before the page).
 * @param {ImportFolderBrowserConfig} options
 */
export function createFolderBrowser(options) {
  return new window.VireoFolderBrowser(options);
}

/** Whether the desktop shell's native folder picker exists. */
export function hasPickDirectory() {
  return typeof window.pickDirectory === 'function';
}

/** @param {string} title @param {{multiple?: boolean}=} options */
export function pickDirectory(title, options) {
  return window.pickDirectory(title, options);
}

export function isTauri() {
  return typeof window.isVireoDesktop === 'function' && window.isVireoDesktop();
}

/** The time left in the running import phase, or '' (vireo-eta.js). @param {VireoEtaProgress} data */
export function phaseEstimate(data) {
  return window.VireoEta.phaseEstimate(data);
}

// import-recovery.js, shared with the Jobs page: recognizing an import that
// failed before copying began, and retrying it directly to the NAS.

/** @param {ImportResult} result */
export function importFailedBeforeStart(result) {
  return window.importFailedBeforeStart(result);
}

/** @param {ImportJob | null} job */
export function canRetryImportDirectToNas(job) {
  return window.canRetryImportDirectToNas(job);
}

/** @param {ImportJob | null} job @param {ImportRequest | null} body */
export function directNasImportRetryBody(job, body) {
  return window.directNasImportRetryBody(job, body);
}

export const jobLink = window.vireoJobLink;
