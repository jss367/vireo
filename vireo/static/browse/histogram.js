/* Sample the displayed detail preview, including its current crop and edits. */
import { measurePreviewHistogram, previewHistogram } from './shared.js';
import { selection } from './selection-state.js';
import { state } from './state.js';

/** @type {number | null} */
let histogramPhotoId = null;

export const measureHistogram = measurePreviewHistogram;

/** @param {string} message */
function resetHistogram(message) {
  const canvas = /** @type {HTMLCanvasElement | null} */ (document.getElementById('browseHistogram'));
  const values = document.getElementById('browseHistogramValues');
  const status = document.getElementById('browseHistogramStatus');
  if (canvas) {
    canvas.getContext('2d')?.clearRect(0, 0, canvas.width, canvas.height);
    canvas.hidden = true;
  }
  if (values) values.hidden = true;
  if (status) status.textContent = message;
}

export function clearBrowseHistogram() {
  histogramPhotoId = null;
  resetHistogram('Loading preview…');
}

function updateHistogram() {
  if (histogramPhotoId === null || state.detailPhotoId !== histogramPhotoId ||
      selection.focusedPhotoId !== histogramPhotoId || selection.batchIds.size > 1) return;
  const img = /** @type {HTMLImageElement | null} */ (document.getElementById('detailImg'));
  const canvas = /** @type {HTMLCanvasElement | null} */ (document.getElementById('browseHistogram'));
  if (!img || !canvas || !img.complete) return;
  const result = previewHistogram(img, canvas);
  if (!result) return resetHistogram('Preview histogram unavailable.');
  const { low, high } = result;
  const shadow = document.getElementById('browseHistogramLow');
  const highlight = document.getElementById('browseHistogramHigh');
  if (shadow) shadow.textContent = 'Near black ' + low;
  if (highlight) highlight.textContent = 'Near channel limit ' + high;
  canvas.hidden = false;
  const values = document.getElementById('browseHistogramValues');
  if (values) values.hidden = false;
  const status = document.getElementById('browseHistogramStatus');
  if (status) status.textContent = 'Sampled from the displayed preview.';
}

/** @param {number} photoId */
export function showBrowseHistogram(photoId) {
  histogramPhotoId = photoId;
  resetHistogram('Loading preview…');
  updateHistogram();
}

export function bindBrowseHistogram() {
  const img = document.getElementById('detailImg');
  if (!img) return;
  img.addEventListener('load', updateHistogram);
  img.addEventListener('error', updateHistogram);
  // Shared lightbox edits and RAW/JPEG source switches also replace this src.
  // Clear old measurements immediately, then handle cached and async loads alike.
  new MutationObserver(function() {
    resetHistogram('Loading preview…');
    updateHistogram();
  }).observe(img, {attributes: true, attributeFilter: ['src']});
}
