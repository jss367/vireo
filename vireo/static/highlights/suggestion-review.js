// The suggested-edit review dialog: one photo's suggestion at a time, with
// its crop drawn on the adjusted frame, a before/after switch, and Accept
// (the suggestion becomes the photo's edit, one Undo step) or Discard.
// ES module.

import { findHighlightPhoto } from './ordering.js';
import { loadHighlights } from './loading.js';
import { render } from './render.js';
import { hasLightbox, openLightbox, safeFetch, showToast } from './shared.js';
import { state } from './state.js';
import { photosWithSuggestions, refreshSuggestions } from './suggestions.js';

var PREVIEW_SIZE = 1280;

/**
 * The open review. `ids` are the photos still to decide, in page order.
 * `shownRevision` is the suggestion the dialog last drew, which is the only
 * one a decision may be about. `opener` gets the focus back on close.
 *
 * @type {{
 *   ids: number[], index: number, view: 'full' | 'cropped', before: boolean,
 *   busy: boolean, accepted: boolean, imageAttempt: number,
 *   shownRevision: string | null, opener: Element | null,
 * } | null}
 */
var review = null;

/**
 * The last discard, which Undo restores.
 *
 * @type {{photoId: number, filename: string, revision: string, decidedAt: string,
 *   entry: HighlightSuggestion, index: number, busy: boolean} | null}
 */
var lastDiscard = null;

/** @param {string} id */
function el(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @param {string} id */
function button(id) {
  return /** @type {HTMLButtonElement} */ (document.getElementById(id));
}

function includeCropBox() {
  return /** @type {HTMLInputElement} */ (document.getElementById('suggestionIncludeCrop'));
}

function currentPhotoId() {
  return review && review.ids.length ? /** @type {number} */ (review.ids[review.index]) : null;
}

/** @param {number} photoId */
function filenameOf(photoId) {
  var photo = findHighlightPhoto(photoId);
  return (photo && photo.filename) || 'photo';
}

/** The image the stage shows for the current view. @param {number} photoId @param {HighlightSuggestion} entry */
function stageImageUrl(photoId, entry) {
  var current = /** @type {NonNullable<typeof review>} */ (review);
  var cropped = current.view === 'cropped' && !!entry.crop;
  if (!current.before) {
    return (entry.image || '') + (cropped ? '&cropped=1' : '')
      + (current.imageAttempt ? '&attempt=' + current.imageAttempt : '');
  }
  // The photo through the same renderer with no edit, so the two differ
  // only by what the suggestion changes.
  var params = new URLSearchParams({
    recipe: JSON.stringify(cropped ? { crop: entry.crop } : {}),
    size: String(PREVIEW_SIZE),
  });
  if (cropped) params.set('apply_crop', '1');
  if (current.imageAttempt) params.set('attempt', String(current.imageAttempt));
  return '/photos/' + photoId + '/edit-preview?' + params;
}

/** Outline the proposed crop on the full frame and dim what it leaves out. @param {HighlightSuggestion} entry */
function showCropOutline(entry) {
  var outline = el('suggestionCropOutline');
  var crop = entry.crop;
  var current = /** @type {NonNullable<typeof review>} */ (review);
  outline.hidden = !crop || current.view !== 'full' || !includeCropBox().checked;
  if (!crop) return;
  outline.style.left = (crop.x * 100) + '%';
  outline.style.top = (crop.y * 100) + '%';
  outline.style.width = (crop.w * 100) + '%';
  outline.style.height = (crop.h * 100) + '%';
}

function showCurrent() {
  var current = review;
  if (!current) return;
  var photoId = currentPhotoId();
  var entry = photoId == null ? null : state.suggestions[photoId];
  if (photoId == null || !entry || entry.status !== 'open') {
    closeSuggestionReview();
    return;
  }
  current.shownRevision = entry.revision || null;
  var hasCrop = !!entry.crop;
  if (!hasCrop || !includeCropBox().checked) current.view = 'full';
  el('suggestionTitle').textContent = filenameOf(photoId);
  el('suggestionPosition').textContent = (current.index + 1) + ' of ' + current.ids.length;
  el('suggestionSummary').textContent = [
    entry.summary || (hasCrop ? 'No tone change' : ''),
    hasCrop ? 'crop to ' + (entry.crop_aspect || 'the subject') : '',
  ].filter(Boolean).join(' · ');
  var notes = el('suggestionNotes');
  notes.replaceChildren(...(entry.notes || []).map(function(note) {
    var item = document.createElement('li');
    item.textContent = note;
    return item;
  }));
  el('suggestionCropChoice').hidden = !hasCrop;
  // A suggestion that is only a crop has nothing to save without it.
  includeCropBox().disabled = !entry.has_adjustments;
  button('suggestionViewCropped').hidden = !hasCrop;
  button('suggestionViewFull').hidden = !hasCrop;
  button('suggestionViewCropped').disabled = !includeCropBox().checked;
  button('suggestionViewFull').setAttribute('aria-pressed', String(current.view === 'full'));
  button('suggestionViewCropped').setAttribute('aria-pressed', String(current.view === 'cropped'));
  button('suggestionBefore').setAttribute('aria-pressed', String(current.before));
  button('suggestionBefore').textContent = current.before ? 'Showing before' : 'Show before';
  el('suggestionStageLabel').textContent = current.before ? 'Before' : 'Suggested edit';
  button('suggestionPrev').disabled = current.index === 0;
  button('suggestionNext').disabled = current.index >= current.ids.length - 1;
  el('suggestionImageError').hidden = true;
  var image = /** @type {HTMLImageElement} */ (document.getElementById('suggestionImage'));
  image.hidden = false;
  image.alt = (current.before ? 'Unedited ' : 'Suggested edit of ') + filenameOf(photoId);
  image.dataset.photoId = String(photoId);
  image.src = stageImageUrl(photoId, entry);
  showCropOutline(entry);
}

function showDiscardUndo() {
  var text = lastDiscard ? 'Discarded the suggested edit for ' + lastDiscard.filename + '.' : '';
  ['suggestionUndo', 'suggestionPageUndo'].forEach(function(id) {
    var bar = el(id);
    if (!bar) return;
    bar.classList.toggle('open', !!lastDiscard);
    var label = bar.querySelector('span');
    if (label) label.textContent = text;
    bar.querySelectorAll('button').forEach(function(control) {
      control.disabled = !!(lastDiscard && lastDiscard.busy);
    });
  });
}

export function hideSuggestionUndo() {
  lastDiscard = null;
  showDiscardUndo();
}

/** Open the review on `photoId`, or on the first suggestion. @param {number=} photoId */
export function openSuggestionReview(photoId) {
  var ids = photosWithSuggestions().map(function(photo) { return photo.id; });
  if (!ids.length) return;
  var index = photoId == null ? -1 : ids.indexOf(photoId);
  review = {
    ids: ids, index: Math.max(index, 0), view: 'full', before: false, busy: false, accepted: false,
    imageAttempt: 0, shownRevision: null, opener: review ? review.opener : document.activeElement,
  };
  includeCropBox().checked = true;
  // A decision still in flight from a review that was closed left them disabled.
  button('suggestionAccept').disabled = button('suggestionDiscard').disabled = false;
  el('suggestionModal').classList.add('open');
  showCurrent();
  button('suggestionAccept').focus();
}

export function closeSuggestionReview() {
  var closing = review;
  review = null;
  el('suggestionModal').classList.remove('open');
  /** @type {HTMLImageElement} */ (document.getElementById('suggestionImage')).removeAttribute('src');
  var opener = closing && closing.opener;
  if (opener instanceof HTMLElement && opener.isConnected) opener.focus();
  // An accepted edit changes the photo's thumbnail and what the rows say.
  if (closing && closing.accepted) loadHighlights();
}

/**
 * Bring the open review in line with suggestions a status read replaced.
 * A photo whose suggestion is gone leaves the review, and one whose
 * suggestion was prepared again is drawn again, so the dialog never shows
 * one suggestion while a decision would be about another.
 */
export function syncSuggestionReview() {
  var current = review;
  var photoId = currentPhotoId();
  if (!current || current.busy || photoId == null) return;
  var entry = state.suggestions[photoId];
  if (!entry || entry.status !== 'open') {
    leaveReview(photoId);
  } else if ((entry.revision || null) !== current.shownRevision) {
    current.before = false;
    current.imageAttempt = 0;
    includeCropBox().checked = true;
    showCurrent();
  }
}

export function suggestionReviewIsOpen() {
  return !!review;
}

/** @param {number} delta */
export function stepSuggestion(delta) {
  if (!review || review.busy) return;
  var next = review.index + delta;
  if (next < 0 || next >= review.ids.length) return;
  review.index = next;
  review.before = false;
  review.imageAttempt = 0;
  includeCropBox().checked = true;
  showCurrent();
}

/** @param {'full' | 'cropped'} view */
export function setSuggestionView(view) {
  if (!review) return;
  review.view = view;
  showCurrent();
}

export function toggleSuggestionBefore() {
  if (!review) return;
  review.before = !review.before;
  showCurrent();
}

export function suggestionCropChoiceChanged() {
  showCurrent();
}

export function suggestionImageFailed() {
  if (!review) return;
  /** @type {HTMLImageElement} */ (document.getElementById('suggestionImage')).hidden = true;
  el('suggestionCropOutline').hidden = true;
  el('suggestionImageError').hidden = false;
}

/** Ask again for the suggestion, which may have been replaced, then for its image. */
export async function retrySuggestionImage() {
  if (!review) return;
  review.imageAttempt += 1;
  await refreshSuggestions({ force: true });
  showCurrent();
}

/**
 * Take a decided photo out of the open review, wherever it sits in it.
 *
 * A decision can answer after its review was closed and another opened, so
 * the photo is found by id: the review on screen never loses a photo nobody
 * decided, and it does lose the decided one if it lists it.
 *
 * @param {number} photoId
 */
function leaveReview(photoId) {
  var current = review;
  var at = current ? current.ids.indexOf(photoId) : -1;
  if (!current || at < 0) return;
  var shown = at === current.index;
  current.ids.splice(at, 1);
  if (at < current.index) current.index -= 1;
  current.index = Math.min(current.index, current.ids.length - 1);
  if (shown) {
    current.before = false;
    current.imageAttempt = 0;
    includeCropBox().checked = true;
  }
  if (current.ids.length) showCurrent();
  else closeSuggestionReview();
}

/**
 * Send one decision for the current photo. A suggestion the catalog no
 * longer holds (409) leaves the review and the page is read again.
 *
 * @template T
 * @param {string} action @param {Record<string, unknown>} body
 * @returns {Promise<{photoId: number, entry: HighlightSuggestion, answer: T} | null>}
 */
async function decide(action, body) {
  var current = review;
  var photoId = currentPhotoId();
  var entry = photoId == null ? null : state.suggestions[photoId];
  if (!current || current.busy || photoId == null || !entry || entry.status !== 'open') return null;
  if ((entry.revision || null) !== current.shownRevision) {
    // The suggestion was prepared again since the dialog drew it.
    syncSuggestionReview();
    showToast('This suggested edit was updated. Check it before deciding.', 'info');
    return null;
  }
  current.busy = true;
  button('suggestionAccept').disabled = button('suggestionDiscard').disabled = true;
  try {
    /** @type {T} */
    var answer = await safeFetch('/api/edit-suggestions/' + photoId + '/' + action, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(Object.assign({ revision: entry.revision }, body)),
    });
    return { photoId: photoId, entry: entry, answer: answer };
  } catch (error) {
    if (/** @type {{status?: number}} */ (error).status === 409) {
      delete state.suggestions[photoId];
      render();
      leaveReview(photoId);
      refreshSuggestions({ force: true });
      return null;
    }
    throw error;
  } finally {
    current.busy = false;
    // The buttons belong to the review on screen, which may be a newer one
    // with its own request in flight.
    if (!review || !review.busy) {
      button('suggestionAccept').disabled = button('suggestionDiscard').disabled = false;
    }
  }
}

export async function acceptSuggestion() {
  var withCrop = includeCropBox().checked;
  var decided = await decide('accept', { include_crop: withCrop });
  if (!decided) return;
  state.suggestions[decided.photoId] = { status: 'accepted' };
  if (review) {
    // Whichever review is open reloads the page when it closes.
    review.accepted = true;
    render();
    leaveReview(decided.photoId);
  } else {
    loadHighlights();
  }
  // Supersede any status read still in flight: it holds the photo's old state.
  refreshSuggestions({ force: true });
  showToast('Saved the suggested edit for ' + filenameOf(decided.photoId) + '. Undo reverts it.', 'success');
}

export async function discardSuggestion() {
  var index = review ? review.index : 0;
  /** @type {{photoId: number, entry: HighlightSuggestion, answer: {revision: string, decided_at: string}} | null} */
  var decided = await decide('discard', {});
  if (!decided) return;
  state.suggestions[decided.photoId] = { status: 'dismissed' };
  lastDiscard = {
    photoId: decided.photoId, filename: filenameOf(decided.photoId), revision: decided.answer.revision,
    decidedAt: decided.answer.decided_at, entry: decided.entry, index: index, busy: false,
  };
  showDiscardUndo();
  render();
  leaveReview(decided.photoId);
  // Supersede any status read still in flight: it holds the photo's old state.
  refreshSuggestions({ force: true });
}

export async function undoSuggestionDiscard() {
  var undo = lastDiscard;
  if (!undo || undo.busy) return;
  undo.busy = true;
  showDiscardUndo();
  /** @type {{restored: boolean}} */
  var answer;
  try {
    answer = await safeFetch('/api/edit-suggestions/' + undo.photoId + '/restore', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ revision: undo.revision, decided_at: undo.decidedAt }),
    });
  } catch (error) {
    // The suggestion is still discarded, so Undo stays to be tried again.
    undo.busy = false;
    if (lastDiscard === undo) showDiscardUndo();
    throw error;
  }
  // A newer discard has its own Undo, which this answer must not take away.
  if (lastDiscard === undo) hideSuggestionUndo();
  if (!answer.restored) {
    showToast('That suggested edit is out of date, so it was not brought back.', 'info');
    await refreshSuggestions({ force: true });
    return;
  }
  state.suggestions[undo.photoId] = undo.entry;
  if (review && review.ids.indexOf(undo.photoId) < 0) {
    review.index = Math.min(undo.index, review.ids.length);
    review.ids.splice(review.index, 0, undo.photoId);
    // The restored photo is the one shown now, with its crop included as
    // every newly shown photo starts.
    review.before = false;
    review.imageAttempt = 0;
    includeCropBox().checked = true;
  }
  render();
  if (review) showCurrent();
  // Supersede any status read still in flight: it holds the photo's old state.
  refreshSuggestions({ force: true });
}

/** Leave the review for the photo itself, in the lightbox. */
export function openSuggestionPhoto() {
  var photoId = currentPhotoId();
  var photo = photoId == null ? null : findHighlightPhoto(photoId);
  if (!photo || !hasLightbox()) return;
  closeSuggestionReview();
  state.activeLightboxPhotoId = photo.id;
  state.activeLightboxSpecies = photo.bucket_species || null;
  openLightbox(photo.id, photo.filename, [photo]);
}

/**
 * Tab moves among the review's own controls and wraps at either end, so the
 * keyboard cannot reach the page behind the dialog.
 *
 * @param {KeyboardEvent} event
 */
function keepFocusInReview(event) {
  var dialog = el('suggestionModal');
  var controls = Array.from(/** @type {NodeListOf<HTMLElement>} */ (
    dialog.querySelectorAll('button, input, a[href], [tabindex]:not([tabindex="-1"])')
  )).filter(function(control) {
    return !/** @type {HTMLButtonElement} */ (control).disabled && control.getClientRects().length > 0;
  });
  var first = controls[0];
  var last = controls[controls.length - 1];
  if (!first || !last) return;
  var active = document.activeElement;
  var inside = active instanceof Node && dialog.contains(active);
  if (!inside || (event.shiftKey && active === first) || (!event.shiftKey && active === last)) {
    event.preventDefault();
    (event.shiftKey ? last : first).focus();
  }
}

/** Escape closes the review, the arrow keys step through it and Tab stays inside it. @param {KeyboardEvent} event */
export function onSuggestionReviewKey(event) {
  if (!review) return;
  if (event.key === 'Tab') {
    keepFocusInReview(event);
    return;
  }
  var target = /** @type {HTMLElement | null} */ (event.target);
  if (target && /^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName) && event.key !== 'Escape') return;
  if (event.key === 'Escape') closeSuggestionReview();
  else if (event.key === 'ArrowLeft') stepSuggestion(-1);
  else if (event.key === 'ArrowRight') stepSuggestion(1);
  else return;
  event.preventDefault();
  event.stopPropagation();
}

/** Each card's "Suggested edit" badge opens the review on that photo. @param {ParentNode} container */
export function attachSuggestionBadges(container) {
  container.querySelectorAll('[data-suggestion-photo]').forEach(function(badge) {
    badge.addEventListener('click', function(event) {
      event.stopPropagation();
      openSuggestionReview(parseInt(badge.getAttribute('data-suggestion-photo') || ''));
    });
  });
}
