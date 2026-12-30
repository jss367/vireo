import { ratePhotos } from '../navbar-photo-menu.js';
import { showToast } from '../navbar-shared-helpers.js';
import { lbState } from './shared-state.js';
import { _lbGuardMarks, _lbMarksLocked, _lbPhotoDataByPhoto, vireoLightboxSession } from './state.js';

// Saves for one photo run in click order. Other photos remain independently
// editable, and a failed save reveals the last value the server confirmed.
/** @type {Map<number, {rating: number, write: Promise<void>}>} */
const pending = new Map();
let confirmed = {generation: -1, rating: 0, edited: false};

export function bindLightboxRatings() {
  const group = document.getElementById('lightboxRating');
  if (!group || group.childElementCount) return;
  for (let n = 1; n <= 5; n++) {
    const button = document.createElement('button');
    button.type = 'button';
    button.textContent = '★';
    button.setAttribute('aria-label', n === 1 ? '1 star' : n + ' stars');
    button.addEventListener('click', event => {
      event.stopPropagation();
      applyLightboxRating(button.getAttribute('aria-pressed') === 'true' ? 0 : n);
    });
    group.appendChild(button);
  }
  document.addEventListener('lightbox:readonlychanged', () => {
    renderLightboxRating(vireoLightboxSession.displayedPhotoId());
  });
}

/**
 * The initial detail request can finish after a save or undo. Ignore its
 * older rating for this open only, so reopening can pick up external edits.
 * @param {number | null} photoId
 * @param {number | null} [rating]
 */
export function renderLightboxRating(photoId, rating) {
  const group = document.getElementById('lightboxRating');
  if (!group || photoId == null || photoId !== vireoLightboxSession.requestedPhotoId()) return;
  const {generation} = vireoLightboxSession.capture();
  const detail = _lbPhotoDataByPhoto[photoId];
  if (confirmed.generation !== generation) {
    confirmed = {generation, rating: detail?.rating ?? 0, edited: false};
  }
  if (confirmed.edited) {
    if (detail) detail.rating = confirmed.rating;
  } else if (rating !== undefined) {
    confirmed.rating = rating ?? 0;
  }

  const choice = pending.get(photoId);
  const value = choice?.rating ?? confirmed.rating;
  group.setAttribute('aria-busy', String(!!choice));
  group.querySelectorAll('button').forEach((button, index) => {
    const selected = index + 1 === value;
    button.classList.toggle('lit', index < value);
    button.setAttribute('aria-pressed', String(selected));
    button.disabled = _lbMarksLocked();
    button.title = button.disabled ? lbState.readOnlyMessage
      : selected ? 'Clear rating' : 'Rate ' + button.getAttribute('aria-label');
  });
}

/** @param {number} photoId @param {number} rating */
function rememberRating(photoId, rating) {
  const listed = lbState.photoList.find(photo => photo.id === photoId);
  if (listed) listed.rating = rating;
  const detail = _lbPhotoDataByPhoto[photoId];
  if (detail) detail.rating = rating;
  if (vireoLightboxSession.requestedPhotoId() !== photoId) return;
  confirmed = {generation: vireoLightboxSession.capture().generation, rating, edited: true};
}

// Undo or redo can finish while a page hook is still refreshing its grid
// after a successful POST. Retire that queue before adopting the new value.
/** @param {number} photoId @param {number} rating */
export function recordLightboxRating(photoId, rating) {
  pending.delete(photoId);
  rememberRating(photoId, rating);
  if (!lbState.visualTransitionPending) renderLightboxRating(photoId);
}

/** @param {number} rating */
export function applyLightboxRating(rating) {
  const id = vireoLightboxSession.displayedPhotoId();
  if (id == null || lbState.visualTransitionPending ||
      id !== vireoLightboxSession.requestedPhotoId() || _lbGuardMarks()) return;
  const previous = pending.get(id);
  if (previous?.rating === rating) return previous.write;

  // A queued rating can outlive the inspector that requested the check.
  const requireEditable = Vireo.pageHook('getLightboxOpenOptions')?.(id)?.requireEditable;
  const queue = previous ?? {rating, write: Promise.resolve()};
  const write = queue.write.then(async () => {
    if (pending.get(id) !== queue) return;
    // A page's scope can change while a previous write is pending.
    if (id === vireoLightboxSession.requestedPhotoId() && _lbGuardMarks()) return;
    const options = Vireo.pageHook('getLightboxOpenOptions')?.(id);
    if (options?.readOnly && !options.marksEditable) {
      showToast(options.readOnlyMessage || 'This photo is read-only', 'warning');
      return;
    }
    const saved = await ratePhotos([id], rating, requireEditable || options?.requireEditable);
    if (saved !== false && pending.get(id) === queue) rememberRating(id, rating);
  }).catch(() => {
    showToast('Could not save the rating.', 'error');
  }).finally(() => {
    if (pending.get(id)?.write !== write) return;
    pending.delete(id);
    if (!lbState.visualTransitionPending) renderLightboxRating(id);
  });
  queue.rating = rating;
  queue.write = write;
  pending.set(id, queue);
  renderLightboxRating(id);
  return write;
}
