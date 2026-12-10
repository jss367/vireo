// Delegated listeners for the markup the page renders into the thumbnail
// strip and the candidate list. The rendered buttons, checkboxes and images
// carry data attributes instead of handlers. A click acts on what the markup
// on screen was built from: `state.thumbnailGroup` and
// `state.renderedCandidates`, which the render functions set.

import { selectChoice } from './candidates.js';
import { updateDiscrepancySelection } from './discrepancies.js';
import { openPhotoPreview, splitTimeGroup } from './photos.js';
import { state } from './state.js';

/**
 * A click in the thumbnail strip: a time group's Split before this / Review
 * separately button, or a thumbnail that opens the photo preview.
 *
 * @param {Element} target @param {LocationGroup} group
 */
function onThumbnailClick(target, group) {
  var action = target.closest(/** @type {'button'} */ ('[data-split-before], [data-review-separately]'));
  if (action) {
    if (action.disabled) return;
    var id = Number(action.dataset.splitBefore || action.dataset.reviewSeparately);
    splitTimeGroup(group, id, !!action.dataset.splitBefore);
    return;
  }
  var thumb = target.closest(/** @type {'button'} */ ('[data-photo-id], [data-gps-preview]'));
  if (!thumb) return;
  var photoId = Number(thumb.dataset.photoId || thumb.dataset.gpsPreview);
  openPhotoPreview(group.photos.find(function(photo) { return photo.id === photoId; }));
}

/** A GPS discrepancy card's checkbox. @param {EventTarget|null} input */
function onGpsSelectChange(input) {
  if (!(input instanceof HTMLInputElement) || input.dataset.gpsSelect === undefined) return;
  if (input.checked) state.selectedGpsPhotos.add(Number(input.dataset.gpsSelect));
  else state.selectedGpsPhotos.delete(Number(input.dataset.gpsSelect));
  updateDiscrepancySelection();
}

export function bindRenderedMarkup() {
  var thumbnails = /** @type {HTMLElement} */ (document.getElementById('locationReviewThumbnails'));
  thumbnails.addEventListener('click', function(event) {
    if (event.target instanceof Element && state.thumbnailGroup) {
      onThumbnailClick(event.target, state.thumbnailGroup);
    }
  });
  thumbnails.addEventListener('change', function(event) { onGpsSelectChange(event.target); });
  // An image's error event does not bubble, so the strip catches it in the
  // capture phase and hides a thumbnail that failed to load.
  thumbnails.addEventListener('error', function(event) {
    var image = event.target;
    if (image instanceof HTMLImageElement && image.dataset.hideOnError !== undefined) {
      image.style.visibility = 'hidden';
    }
  }, true);

  var candidates = /** @type {HTMLElement} */ (document.getElementById('locationReviewCandidates'));
  candidates.addEventListener('click', function(event) {
    var button = event.target instanceof Element
      ? event.target.closest(/** @type {'button'} */ ('[data-candidate-index]')) : null;
    if (!button || button.disabled) return;
    selectChoice(state.renderedCandidates[parseInt(button.dataset.candidateIndex || '', 10)]);
  });
}
