/** @param {VireoEtaProgress} progress */
export function estimateSuffix(progress) {
  return window.VireoEta.estimateSuffix(progress);
}

export const timeAgo = window.timeAgo;
export const thumbnail = window.photoThumbnailUrl;
export const openExternalLink = window.openExternalLink;
export const closeInatModal = window.closeInatModal;

/** @template T @param {string} url @param {RequestInit} [options] @returns {Promise<T>} */
export function safeFetch(url, options) {
  // The comparison reports errors inline only while the requesting view is current.
  return window.safeFetch(url, options, {toast:false});
}

/** @type {Window['submitToInat']} */
export function submitToInat(id, comparison) {
  return window.submitToInat(id, comparison);
}

/** @param {number} id @param {string} filename @param {CandidatePhoto[]} photos */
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
