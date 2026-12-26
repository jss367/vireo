// The Jobs page's boundary with the shared navbar and the shared classic
// scripts (vireo-utils.js, vireo-time.js, vireo-eta.js, import-recovery.js). Page modules
// import these names from here instead of reaching for globals, so this file
// is the one list of what the page uses from shared code.
//
// The forwarders look the global up at call time, as the classic page did, so
// one replaced at runtime (tests stub showToast and safeFetch) is still the
// one called. The escape helpers are pure and loaded first by _navbar.html,
// so they are bound once.

export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;
export const timeAgo = window.timeAgo;
export const thumbnail = window.photoThumbnailUrl;

/** Open the existing review dialog. Posting still requires confirmation there.
 * @param {number} id @param {JobsComparison} comparison @param {string} preparation
 */
export function reviewObservation(id, comparison, preparation) {
  return window.submitToInat(id, {...comparison, preparation});
}

/**
 * @template T
 * @param {string} url @param {RequestInit=} init
 * @returns {Promise<T>}
 */
export function safeFetch(url, init) {
  return window.safeFetch(url, init);
}

/** @param {string | undefined} message @param {string=} kind */
export function showToast(message, kind) {
  if (typeof window.showToast === 'function') window.showToast(message, kind);
}

/** The navbar's job-type label. @param {string} type */
export function formatJobType(type) {
  return window.formatJobType(type);
}

/** A time in the user's format (vireo-time.js). @param {Date} date */
export function formatTime(date) {
  return window.VireoTime.time(date);
}

/** A date and time in the user's format (vireo-time.js). @param {Date} date */
export function formatDateTime(date) {
  return window.VireoTime.dateTime(date);
}

/** A compact duration, e.g. "4m" (vireo-eta.js). @param {number} seconds */
export function estimatedDuration(seconds) {
  return window.VireoEta.estimatedDuration(seconds);
}

/** A compact duration range (vireo-eta.js). @param {[number, number]} bounds */
export function estimateRange(bounds) {
  return window.VireoEta.estimateRange(bounds);
}

/** The time left in the running phase, or '' (vireo-eta.js). @param {VireoEtaProgress} data */
export function phaseEstimate(data) {
  return window.VireoEta.phaseEstimate(data);
}

// import-recovery.js, shared with the Import page: recognizing an import
// that failed before copying began, and retrying it directly to the NAS.

/** @param {JobsResult | null | undefined} result */
export function importFailedBeforeStart(result) {
  return window.importFailedBeforeStart(result);
}

/** @param {JobsRow} job @param {JobsRow[]} rows */
export function canRetryImportDirectToNas(job, rows) {
  return window.canRetryImportDirectToNas(job, rows);
}

/** @param {JobsRow | undefined} job @param {JobsConfig | null} body @param {JobsRow[]} rows */
export function directNasImportRetryBody(job, body, rows) {
  return window.directNasImportRetryBody(job, body, rows);
}

/** @param {VireoPageHooks} hooks */
export function registerPageHooks(hooks) {
  window.Vireo.registerPageHooks(hooks);
}
