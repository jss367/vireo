// Preview and original URLs, and a burst's photo ids.
// ES module.

/** @param {number} id */
export function photoPreviewUrl(id) {
  return '/photos/' + id + '/preview?size=2560';
}

/** @param {number} id */
export function photoOriginalUrl(id) {
  return '/photos/' + id + '/original';
}

/** @param {RapidBurst|null|undefined} burst @returns {number[]} */
export function burstIds(burst) {
  return Array.isArray(burst) ? burst : (burst ? burst.photo_ids : []);
}
