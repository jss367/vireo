export const formatBytes = window.formatBytes;
export const platform = new Map([
  ['darwin', 'macOS'], ['linux', 'Linux'], ['win32', 'Windows'],
]).get(window.VIREO_PLATFORM);
export const time = window.VireoTime;
export const reviewChanges = () => window.openSyncPreview();

/** @template T @param {string} url @param {AbortSignal} signal @returns {Promise<T>} */
export function read(url, signal) {
  return window.safeFetch(url, {signal, cache: 'no-store'}, {toast: false});
}
