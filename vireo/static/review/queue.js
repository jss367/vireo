// Sequential inspection alongside the existing prediction and photo decision writers.
// ES module.

import { switchCollection } from './collections.js';
import { renderAll } from './controls.js';
import { _clearPredictionRepresentativeStateIfIneligible, reviewErrorMessage, setReviewFlag } from './photo-actions.js';
import { rqActiveCoverage, rqBindCoverage, rqPrepareCoverage } from './queue-coverage.js';
import { rqClearCrop, rqLoadCrop, rqPlaceCenter, rqRenderSubjects } from './queue-focus.js';
import {
  reviewQueue, rqElement, rqItem, rqPhotos, rqProgress, rqRead, rqSave, rqScopeKey, rqSession, rqWrite,
} from './queue-state.js';
import { safeFetch } from './shared.js';
import { state } from './state.js';

export function renderReviewQueue() {
  if (reviewQueue.workspace === null || state.predictionsReloading) return;
  var key = rqScopeKey();
  if (key !== reviewQueue.key) {
    reviewQueue.key = key;
    reviewQueue.session = rqSession(rqRead(key));
    reviewQueue.current = null;
    ++reviewQueue.sequence;
    rqClearCrop();
  }
  rqSave();
  /** @type {HTMLInputElement} */ (rqElement('rqEnabled')).checked = reviewQueue.enabled;
  rqElement('rqContent').hidden = !reviewQueue.enabled;
  if (!reviewQueue.enabled) return;
  var photos = rqPhotos();
  reviewQueue.items = reviewQueue.session.followUpOnly ? photos.filter(function(p) { return rqItem(p.photo_id).unresolved; }) : photos;
  var id = reviewQueue.session.photoId;
  var photo = reviewQueue.items.find(function(p) { return p.photo_id === id; }) || reviewQueue.items[0];
  reviewQueue.session.photoId = photo?.photo_id || null;
  rqRenderProgress();
  if (!photo) {
    reviewQueue.current = null;
    ++reviewQueue.sequence;
    rqClearCrop();
    rqElement('rqSubjectBox').hidden = true;
    /** @type {HTMLImageElement} */ (rqElement('rqFull')).removeAttribute('src');
    rqElement('rqFilename').textContent = 'No photos in this inspection queue.';
    rqElement('rqFlag').textContent = '';
    rqElement('rqAnalysis').textContent = '';
    rqElement('rqCropStatus').textContent = '';
    return;
  }
  if (!reviewQueue.current || reviewQueue.current.id !== photo.photo_id) rqOpenPhoto(photo);
}

function rqRenderProgress() {
  if (!reviewQueue.current || !reviewQueue.items.length) rqElement('rqComparison').textContent = '';
  rqElement('rqCoverage').hidden = !reviewQueue.current || !reviewQueue.inspection || !reviewQueue.items.length;
  rqShowPendingFlag();
  var counts = rqProgress();
  var index = reviewQueue.items.findIndex(function(p) { return p.photo_id === reviewQueue.session.photoId; });
  rqElement('rqProgress').textContent = 'Position ' + (index + 1) + ' of ' + reviewQueue.items.length +
    ' photos · scope: ' + counts.total + (reviewQueue.linkedPhoto && counts.total ? ' linked photo without predictions' : ' photos with matching predictions') + ' · inspected here: ' + counts.inspected +
    ' · decided: ' + counts.decided + ' (catalog keep/reject flags at last refresh) · needs follow-up here: ' + counts.unresolved +
    '. Inspected and follow-up counts are browser-local; follow-up can overlap a prior decision.';
  /** @type {HTMLInputElement} */ (rqElement('rqUnresolvedOnly')).checked = reviewQueue.session.followUpOnly;
  /** @type {HTMLInputElement} */ (rqElement('rqUnresolved')).checked = !!(reviewQueue.session.photoId && rqItem(reviewQueue.session.photoId).unresolved);
  /** @type {HTMLButtonElement} */ (rqElement('rqPrevious')).disabled = reviewQueue.busy || index <= 0;
  /** @type {HTMLButtonElement} */ (rqElement('rqNext')).disabled = reviewQueue.busy || index >= reviewQueue.items.length - 1;
  ['rqInspected', 'rqUnresolved', 'rqSubject', 'rqSource', 'rqManual', 'rqResetCenter'].forEach(function(id) {
    /** @type {HTMLButtonElement} */ (rqElement(id)).disabled = reviewQueue.busy || index < 0;
  });
  document.querySelectorAll('[data-rq-flag]').forEach(function(button) {
    /** @type {HTMLButtonElement} */ (button).disabled = reviewQueue.busy || !reviewQueue.current;
  });
}

/** @param {ReviewQueuePhotoSummary} photo */
async function rqOpenPhoto(photo) {
  var sequence = ++reviewQueue.sequence;
  reviewQueue.current = null;
  reviewQueue.subjects = [];
  reviewQueue.inspection = null;
  rqElement('rqSubjectBox').hidden = true;
  rqClearCrop();
  rqSave();
  rqElement('rqFilename').textContent = photo.filename;
  rqElement('rqFlag').textContent = 'Loading current catalog flag…';
  rqElement('rqAnalysis').textContent = 'Loading retained subjects…';
  rqElement('rqCropStatus').textContent = '';
  var full = /** @type {HTMLImageElement} */ (rqElement('rqFull'));
  full.src = '/photos/' + photo.photo_id + '/preview?size=1920&view=source';
  rqElement('rqFullStatus').textContent = 'Display preview; pixel provenance is reported separately for the native crop.';
  rqRenderProgress();
  try {
    var results = await Promise.allSettled([
      safeFetch('/api/photos/' + photo.photo_id, {}, {toast: false}),
      safeFetch('/api/photos/' + photo.photo_id + '/subjects?coverage=1', {}, {toast: false}),
    ]);
    if (sequence !== reviewQueue.sequence || state.predictionsReloading) return;
    var detail = results[0];
    if (!detail || detail.status === 'rejected') throw new Error('Current catalog state is unavailable. Refresh before changing flags.');
    reviewQueue.current = /** @type {ReviewQueuePhoto} */ (detail.value);
    var subjects = results[1];
    var item = rqItem(photo.photo_id);
    if (subjects?.status === 'fulfilled') {
      var data = /** @type {{subjects:ReviewQueueSubject[],inspection?:ReviewInspection}} */ (subjects.value);
      reviewQueue.inspection = data.inspection;
      reviewQueue.subjects = (data.subjects || []).concat(data.inspection?.additional || []);
      if (data.inspection) rqPrepareCoverage(item, data.inspection.generation);
    }
    if (item.entry === undefined && item.subject === null && !item.center) item.subject = reviewQueue.subjects.find(function(s) { return s.is_primary; })?.id || null;
    state.allPredictions.forEach(function(p) { if (p.photo_id === photo.photo_id) p.flag = reviewQueue.current?.flag || 'none'; });
    rqShowFlag(); rqRenderSubjects(); rqRenderProgress(); rqSave(); rqLoadCrop();
    if (subjects?.status === 'rejected') rqElement('rqAnalysis').textContent = 'Subject data could not be loaded. Use a manual center; no analysis availability can be inferred.';
  } catch (error) {
    if (sequence !== reviewQueue.sequence) return;
    rqElement('rqFlag').textContent = reviewErrorMessage(error, 'Could not load photo. Refresh to retry.');
  }
}

function rqShowFlag() {
  var photo = reviewQueue.current;
  if (!photo) return;
  rqElement('rqFlag').textContent = 'Current catalog flag: ' + (photo.flag || 'none') +
    (photo.flag_note?.description ? ' · ' + photo.flag_note.description : '') + '. Changes require an explicit click; navigation preserves this flag.';
}

function rqShowPendingFlag() {
  var id = reviewQueue.session.photoId;
  var pending = id ? reviewQueue.session.items[String(id)]?.pendingFlag : null;
  var label = pending === 'flagged' ? 'Keep photo' : pending === 'rejected' ? 'Reject photo' : 'Clear photo flag';
  rqElement('rqPendingFlag').textContent = pending ? 'Unsaved review choice: ' + label +
    '. Not saved to the catalog. When the workspace is available, refresh catalog decisions and click a flag button to confirm. Nothing is retried automatically.' : '';
  rqElement('rqDiscardPendingFlag').hidden = !pending;
  /** @type {HTMLButtonElement} */ (rqElement('rqDiscardPendingFlag')).disabled = reviewQueue.busy;
}

/** @param {number} offset */
function rqMove(offset) {
  if (reviewQueue.busy || state.predictionsReloading) return;
  var index = reviewQueue.items.findIndex(function(p) { return p.photo_id === reviewQueue.session.photoId; });
  var photo = reviewQueue.items[index + offset];
  if (photo) { reviewQueue.session.photoId = photo.photo_id; rqSave(); renderReviewQueue(); }
}

/** @param {string} flag */
async function rqSetFlag(flag) {
  var photo = reviewQueue.current;
  if (!photo || reviewQueue.busy || state.predictionsReloading) return false;
  var sequence = reviewQueue.sequence;
  var session = reviewQueue.session, key = reviewQueue.key;
  reviewQueue.busy = true; rqRenderProgress();
  try {
    /** @type {{ok?:boolean}} */ var confirmed = await safeFetch('/api/photos/' + photo.id + '/flag', {method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({flag: flag, observed_flag: photo.flag || 'none', observed_workspace_id: reviewQueue.workspace})}, {toast: false});
    if (!confirmed || confirmed.ok !== true) throw new Error('The server did not confirm the flag change. Refresh before trying again.');
    delete session.items[String(photo.id)]?.pendingFlag;
    if (key) rqWrite(key, session);
    if (sequence !== reviewQueue.sequence) return true;
    if (reviewQueue.linkedPhoto?.photo_id === photo.id) reviewQueue.linkedPhoto.flag = flag;
    photo.flag = flag; photo.flag_note = null;
    var photoId = photo.id;
    state.allPredictions.forEach(function(p) { if (p.photo_id === photoId) p.flag = flag; });
    rqItem(photo.id).inspected = true;
    rqShowFlag(); rqSave();
    if (_clearPredictionRepresentativeStateIfIneligible(photo.id, flag)) renderAll();
    return true;
  } catch (error) {
    if (error && typeof error === 'object' && 'code' in error && error.code === 'workspace_busy' &&
        (flag === 'flagged' || flag === 'rejected' || flag === 'none')) {
      var item = session.items[String(photo.id)] || (session.items[String(photo.id)] =
        {inspected: false, unresolved: false, subject: null, center: null});
      item.pendingFlag = flag;
      if (key) rqWrite(key, session);
    }
    if (sequence !== reviewQueue.sequence) return false;
    rqElement('rqFlag').textContent = reviewErrorMessage(error, 'Flag was not saved. Refresh the catalog and retry.');
    // Keep unsaved intent separate from the catalog; refresh before another explicit write.
    reviewQueue.current = null;
    return false;
  } finally { reviewQueue.busy = false; rqRenderProgress(); }
}

// A lightbox opened from the queue must use the same concurrency check as
// the queue buttons, even after a failed save invalidates the current flag.
/** @param {number} id @param {string} flag */
export function flagReviewPhoto(id, flag) {
  if (reviewQueue.enabled && reviewQueue.session.photoId === id) {
    return reviewQueue.current?.id === id ? rqSetFlag(flag) : Promise.resolve(false);
  }
  return setReviewFlag(id, flag);
}

// Preserve the queue's observed workspace and flag on right-click as well.
/** @param {number} id @param {Element} target @returns {PhotoMenuOptions | undefined} */
export function queuePhotoMenuOptions(id, target) {
  if (!target.matches('#rqFull, #rqCrop')) return;
  return {
    readOnlyHint: () => reviewQueue.current?.id !== id || reviewQueue.busy ? 'Wait for the current catalog flag' : undefined,
    flag: flag => {
      if (reviewQueue.current?.id === id) return rqSetFlag(flag);
    },
  };
}

export function bindReviewQueue() {
  rqBindCoverage();
  rqElement('rqEnabled').addEventListener('change', function(event) {
    reviewQueue.enabled = /** @type {HTMLInputElement} */ (event.target).checked;
    renderReviewQueue(); rqSave();
  });
  rqElement('rqPrevious').addEventListener('click', function() { rqMove(-1); });
  rqElement('rqNext').addEventListener('click', function() { rqMove(1); });
  rqElement('rqRefresh').addEventListener('click', function() { reviewQueue.current = null; ++reviewQueue.sequence; switchCollection(state.currentCollection); });
  rqElement('rqDiscardPendingFlag').addEventListener('click', function() {
    if (reviewQueue.busy || !reviewQueue.session.photoId) return;
    delete rqItem(reviewQueue.session.photoId).pendingFlag;
    rqSave(); rqShowPendingFlag();
  });
  rqElement('rqInspected').addEventListener('click', function() {
    if (!reviewQueue.current) return;
    rqItem(reviewQueue.current.id).inspected = true; rqSave(); rqRenderProgress();
  });
  rqElement('rqUnresolved').addEventListener('change', function(event) {
    if (!reviewQueue.current) return;
    var item = rqItem(reviewQueue.current.id);
    item.unresolved = /** @type {HTMLInputElement} */ (event.target).checked;
    item.inspected = true; rqSave(); renderReviewQueue();
  });
  rqElement('rqUnresolvedOnly').addEventListener('change', function(event) {
    reviewQueue.session.followUpOnly = /** @type {HTMLInputElement} */ (event.target).checked;
    rqSave(); renderReviewQueue();
  });
  rqElement('rqSubject').addEventListener('change', function(event) {
    if (!reviewQueue.current) return;
    var item = rqItem(reviewQueue.current.id);
    delete item.entry;
    item.subject = Number(/** @type {HTMLSelectElement} */ (event.target).value) || null;
    item.center = null; rqSave(); rqRenderSubjects(); rqLoadCrop();
  });
  rqElement('rqSource').addEventListener('change', function(event) {
    reviewQueue.source = /** @type {HTMLSelectElement} */ (event.target).value;
    rqSave(); rqLoadCrop();
  });
  rqElement('rqManual').addEventListener('click', function() {
    reviewQueue.manual = !reviewQueue.manual;
    rqElement('rqManual').setAttribute('aria-pressed', String(reviewQueue.manual));
    rqElement('rqFullStatus').textContent = reviewQueue.manual ? 'Click the intended animal’s head or eye in the full frame for a head-centered native crop.' : 'Manual center placement off.';
  });
  rqElement('rqResetCenter').addEventListener('click', function() {
    if (!reviewQueue.current) return;
    reviewQueue.manual = false;
    rqElement('rqManual').setAttribute('aria-pressed', 'false');
    rqElement('rqFullStatus').textContent = 'Full frame for head inspection.';
    var item = rqItem(reviewQueue.current.id);
    item.center = null;
    var note = item.entry === undefined ? null : rqActiveCoverage()?.notes[item.entry];
    if (note) note.center = null;
    rqSave(); rqRenderSubjects(); rqLoadCrop();
  });
  rqElement('rqFull').addEventListener('click', rqPlaceCenter);
  rqElement('rqFull').addEventListener('error', function() { rqElement('rqFullStatus').textContent = 'Full frame unavailable. Manual placement requires this upright source preview.'; });
  document.querySelectorAll('[data-rq-flag]').forEach(function(button) {
    button.addEventListener('click', function() { rqSetFlag(/** @type {HTMLElement} */ (button).dataset.rqFlag || 'none'); });
  });
  window.addEventListener('pagehide', rqSave);
  /** @type {HTMLInputElement} */ (rqElement('rqEnabled')).disabled = false;
}
