/* Text the sidebar cards and marker popups share. */

import { captureDateTime } from './shared.js';

/** @param {number | null | undefined} rating */
export function buildStars(rating) {
  if (!rating) return '';
  var s = '';
  for (var i = 0; i < 5; i++) s += i < rating ? '★' : '☆';
  return '<span class="popup-stars">' + s + '</span>';
}

/** @param {string | null | undefined} ts */
export function formatDate(ts) {
  if (!ts) return '';
  return captureDateTime(ts);
}
