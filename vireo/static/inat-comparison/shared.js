/** @param {VireoEtaProgress} progress */
export function estimateSuffix(progress) {
  return window.VireoEta.estimateSuffix(progress);
}

export const thumbnail = window.photoThumbnailUrl;
export const openExternalLink = window.openExternalLink;

/** @template T @param {string} url @param {RequestInit} [options] @returns {Promise<T>} */
export function safeFetch(url, options) {
  return window.safeFetch(url, options, options?.signal ? {toast:false} : undefined);
}

/** @type {Window['submitToInat']} */
export function submitToInat(id, comparison) {
  return window.submitToInat(id, comparison);
}

/** @type {Window['openLightbox']} */
export function openLightbox(id, filename, photos) {
  window.openLightbox(id, filename, photos);
}

/** @param {MouseEvent} event @param {CandidatePhoto} photo @param {CandidatePhoto[]} photos
 * @param {((ids: number[]) => void) | undefined} send */
export function showPhotoMenu(event, photo, photos, send) {
  event.preventDefault();
  window.openContextMenu(event, window.buildPhotoMenu([photo.id], {
    lightbox: () => openLightbox(photo.id, photo.filename, photos),
    send: send ? () => send([photo.id]) : undefined,
  }));
}
