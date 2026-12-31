// The Audit page's boundary with the shared navbar, vireo-utils.js and vireo-eta.js. Page
// modules import these names from here instead of reaching for globals, so
// this file is the one list of what the page uses from shared code.
//
// The forwarders look the global up at call time, as the classic page did, so
// one replaced at runtime (tests stub showToast and safeFetch) is still the
// one called. The escape helpers are pure and loaded first by _navbar.html,
// so they are bound once.

export const escapeHtml = window.escapeHtml;
export const escapeAttr = window.escapeAttr;
export const timeAgo = window.timeAgo;
export const photoThumbnailUrl = window.photoThumbnailUrl;
export const formatBytes = window.formatBytes;

/** A capture time in the user's time format (vireo-time.js). @param {string} value */
export function captureDateTime(value) {
  return window.VireoTime.captureDateTime(value);
}

/** @param {AuditClockPhoto} photo @param {AuditClockPhoto[]} pair */
export function openClockPhoto(photo, pair) {
  window.openLightbox(photo.id, photo.filename, pair, {readOnly:true});
}

/** @param {number} seconds */
export function estimatedDuration(seconds) {
  return window.VireoEta.estimatedDuration(seconds);
}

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

/** ' · ~4m left in this phase' for a running job, or '' (vireo-eta.js). @param {VireoEtaProgress} data */
export function estimateSuffix(data) {
  return window.VireoEta.estimateSuffix(data);
}

/** @param {string} url @param {RequestInit} init */
export function requestRemoval(url, init) {
  return window.requestRemoval(url, init);
}

/** @param {VireoConfirmOptions} options */
export function confirmAction(options) {
  return window.Vireo.confirm(options);
}

export const {failure, followOperation, reportUrl} = window.vireoOperations;
