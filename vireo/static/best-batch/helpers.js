// Pure helpers: the JSON request wrapper, image URLs, the role and score
// labels, the eye-crop placement, and reading the batch Browse handed over.
// ES module.

import { vireoPreviewUrl, vireoThumbnailUrl } from './shared.js';

/**
 * @param {string} url @param {RequestInit=} options
 * @returns {Promise<any>}
 */
export async function fetchJson(url, options) {
  var resp = await fetch(url, options || {});
  var data = null;
  try { data = await resp.json(); } catch (e) { /* A body that is not JSON leaves data null; the status is checked below. */ }
  if (!resp.ok) {
    throw new Error((data && data.error) || ('Request failed: ' + resp.status));
  }
  return data;
}

/** @param {number} photoId @param {number=} size */
export function previewUrl(photoId, size) {
  return vireoPreviewUrl(photoId, size || 1920);
}

/** @param {BestBatchCard | number} photoOrId */
export function thumbnailUrl(photoOrId) {
  return vireoThumbnailUrl(photoOrId);
}

/** @param {string | undefined} role */
export function roleLabel(role) {
  if (role === 'kept') return 'Kept by you';
  if (role === 'best') return 'Best';
  if (role === 'alternate') return 'Alt';
  if (role === 'review') return 'Needs review';
  return 'Reject';
}

/** @param {BestBatchCard} card */
export function rankLabel(card) {
  return (card.rank == null ? '' : '#' + card.rank + ' ') + roleLabel(card.role);
}

/** The scorer's basis as the card names it. @param {string | undefined} basis */
export function focusBasisLabel(basis) {
  return basis === 'eye' ? 'eye' : basis === 'detail' ? 'subject detail' : 'subject';
}

/** @param {BestBatchCard} card */
export function scoreText(card) {
  var parts = [];
  if (card.quality_pct != null) parts.push('Quality ranking ' + card.quality_pct);
  if (card.focus != null) parts.push('Relative ' + focusBasisLabel(card.focus_basis) + ' focus ' + Math.round(card.focus * 100) + '/100');
  if (card.focus_evidence) {
    parts.push('Raw ' + (card.focus_evidence.measurement_name || 'Tenengrad') + ' ' + card.focus_evidence.measurement.toFixed(2) +
      ' among ' + card.focus_evidence.cohort_size + ' same-basis batch photos');
    parts.push('Absolute focus unvalidated');
  } else if (card.sharpness != null) parts.push('Subject Tenengrad ' + Math.round(card.sharpness) + '; comparison group unavailable');
  // The one measurement that compares across batches: the subject resampled to a fixed scale.
  if (card.comparable_quality && typeof card.comparable_quality.detail === 'number') {
    parts.push('Subject detail ' + Math.round(card.comparable_quality.detail) + ' at ' + card.comparable_quality.scale_px +
      ' px, quality ' + Math.round(card.comparable_quality.score * 100) + '/100 across encounters');
  }
  return parts.join(' · ') || 'No score';
}

/** @param {number} value @param {number} min @param {number} max */
function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

/** @param {BestBatchCard} card */
export function hasEyeKeypoint(card) {
  return card.focus_basis === 'eye' && card.eye_x != null && card.eye_y != null;
}

/** Inline position that centers a 7.8x crop on the detected eye. @param {BestBatchCard} card */
export function focusImageStyle(card) {
  if (!hasEyeKeypoint(card)) {
    return '';
  }
  var zoom = 7.8;
  var width = Number(card.width) || 1;
  var height = Number(card.height) || width;
  var imageWidthPct = zoom * 100;
  var imageHeightPct = imageWidthPct * (height / width);
  var x = clamp(Number(card.eye_x), 0, 1);
  var y = clamp(Number(card.eye_y), 0, 1);
  var left = clamp(50 - x * imageWidthPct, 100 - imageWidthPct, 0);
  var top = clamp(50 - y * imageHeightPct, 100 - imageHeightPct, 0);
  return 'left:' + left.toFixed(2) + '%;top:' + top.toFixed(2) + '%;';
}

/** The photo ids Browse stored for this batch. @returns {number[]} */
export function selectedIdsFromStorage() {
  // Explicit review selections open in a separate tab with no shared storage.
  const photos = new URLSearchParams(window.location.hash.slice(1)).get('photos');
  if (photos !== null) return photos.split(',').map(Number).filter(id => Number.isSafeInteger(id) && id > 0);
  try {
    var raw = window.sessionStorage.getItem('vireo.bestBatchIds');
    var ids = raw ? JSON.parse(raw) : [];
    return Array.isArray(ids) ? ids.filter(function(id) { return Number.isInteger(id); }) : [];
  } catch (e) {
    return [];
  }
}

/** The photo the batch is built around: ?photo_id=, then Browse's seed, then the first id. @param {number[]} ids */
export function seedIdFromRequest(ids) {
  var params = new URLSearchParams(window.location.search);
  var queryId = Number(params.get('photo_id'));
  if (Number.isInteger(queryId) && queryId > 0) return queryId;
  try {
    var stored = Number(window.sessionStorage.getItem('vireo.bestBatchSeedId'));
    if (Number.isInteger(stored) && stored > 0) return stored;
  } catch (e) { /* Storage can be disabled; the first photo is then the seed. */ }
  return ids.length ? ids[0] : null;
}
