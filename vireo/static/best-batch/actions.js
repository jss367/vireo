// Loading the batch and the toolbar actions: open the inspected frame in the
// lightbox, review the burst, flag the inspected frame, and apply validated suggestions.
// ES module.

import { byId, state } from './state.js';
import { hasLightbox, openLightbox, showToast } from './shared.js';
import { fetchJson, seedIdFromRequest, selectedIdsFromStorage } from './helpers.js';
import { renderBatch, setStatus } from './render.js';

// A second history change can arrive while the first refresh is loading.
// Keep the original scope and let the usual request sequence discard stale replies.
let refreshSequence = -1;
export async function refreshDecisions() {
  if (!state.bestBatchData && refreshSequence !== state.requestSequence) return;
  const request = loadBatch();
  const sequence = refreshSequence = state.requestSequence;
  await request;
  if (refreshSequence === sequence) refreshSequence = -1;
}

export async function loadBatch(wholeBurst = false) {
  var sequence = ++state.requestSequence;
  var ids = state.photoIds.length ? state.photoIds : selectedIdsFromStorage();
  var seedId = seedIdFromRequest(ids);
  if (!seedId) {
    setStatus('In Browse, right-click one photo and choose Rank this burst, or select several and choose Rank these photos.');
    return;
  }
  if (ids.length >= 2 && ids.indexOf(seedId) === -1) {
    ids = [];
    try {
      window.sessionStorage.removeItem('vireo.bestBatchIds');
      window.sessionStorage.removeItem('vireo.bestBatchSeedId');
    } catch (e) { /* Storage can be disabled; there is then nothing to forget. */ }
  }
  var species = /** @type {HTMLInputElement} */ (byId('requestedSpecies')).value.trim();
  var comparison = state.comparisonActive ? {compare_subjects: true, requested_species: species || undefined,
    subject_overrides: state.subjectOverrides} : {};
  setStatus('Loading comparison evidence...');
  try {
    /** @type {BestBatchResponse} */
    var data;
    if (!wholeBurst && ids.length >= 2) {
      data = await fetchJson(state.comparisonActive ? '/api/photos/burst-evidence' : '/api/photos/best-batch', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({photo_ids: ids, ...comparison}),
      });
      data.scope_method = data.scope_method || 'selected_photos';
    } else {
      var params = new URLSearchParams();
      if (wholeBurst) params.set('max_photos', String(state.burstPhotoCount));
      if (state.comparisonActive) {
        params.set('compare_subjects', 'true');
        if (species) params.set('requested_species', species);
        params.set('subject_overrides', JSON.stringify(state.subjectOverrides));
      }
      var path = '/api/photos/' + seedId + (state.comparisonActive ? '/burst-evidence' : '/best-batch');
      data = await fetchJson(path + (params.size ? '?' + params : ''));
    }
    if (sequence !== state.requestSequence) return;
    if (data.burst_photo_count != null) state.burstPhotoCount = data.burst_photo_count;
    state.photoIds = data.photo_ids || [];
    renderBatch(data);
  } catch (e) {
    if (sequence !== state.requestSequence) return;
    setStatus(e instanceof Error && e.message ? e.message : 'Could not rank this batch.');
  }
}

export function openInspectedLightbox() {
  var data = state.bestBatchData;
  if (!data || !hasLightbox() || !state.inspectedId) return;
  var cards = data.cards || [];
  var card = cards.find(function(c) { return c.id === state.inspectedId; }) || cards[0];
  if (!card) return;
  openLightbox(card.id, card.filename || '', cards.map(function(c) {
    return {id: c.id, filename: c.filename || ''};
  }));
}

export function openReviewBurst() {
  var data = state.bestBatchData;
  if (!data || data.comparison || !data.photo_ids || data.photo_ids.length < 2) return;
  try {
    window.sessionStorage.setItem('vireo.browseBurstReviewIds', JSON.stringify(data.photo_ids));
  } catch (e) {
    showToast('Could not open burst review for this batch.', 'error');
    return;
  }
  window.location.href = '/pipeline/review?browse_burst=1';
}

/** @param {unknown} error @param {string} fallback */
function errorMessage(error, fallback) {
  return error instanceof Error && error.message ? error.message : fallback;
}

// Explicit decisions from a card or the lightbox must also leave the
// automatic reject set, just like the toolbar's Flag Inspected Photo.
/** @param {number} photoId @param {string} flag */
export function reflectSavedFlag(photoId, flag) {
  const current = state.bestBatchData;
  const card = current?.cards?.find(c => c.id === photoId);
  if (!current || !card) return;
  card.flag = flag;
  card.label = flag === 'flagged' ? 'KEEP' : flag === 'rejected' ? 'REJECT' : 'REVIEW';
  card.role = flag === 'flagged' ? 'kept' : flag === 'rejected' ? 'reject' : 'review';
  current.suggested_reject_ids = (current.suggested_reject_ids || []).filter(id => id !== photoId);
  if (current.best_photo_id === photoId && flag !== 'flagged') current.best_photo_id = null;
  renderBatch(current);
}

export async function flagBest() {
  var data = state.bestBatchData;
  if (!data || !state.inspectedId) return;
  var photoId = state.inspectedId;
  try {
    await fetchJson('/api/batch/flag', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: [photoId], flag: 'flagged'}),
    });
    reflectSavedFlag(photoId, 'flagged');
    showToast('Flagged inspected photo.', 'success');
  } catch (e) {
    showToast(errorMessage(e, 'Could not flag inspected photo.'), 'error');
  }
}

export async function flagBestRejectRest() {
  var data = state.bestBatchData;
  if (!data || !data.best_photo_id) return;
  try {
    await fetchJson('/api/batch/best-batch-flags', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        best_photo_id: data.best_photo_id,
        reject_photo_ids: data.suggested_reject_ids || [],
      }),
    });
    await refreshDecisions();
    showToast('Applied best-batch flags.', 'success');
  } catch (e) {
    showToast(errorMessage(e, 'Could not apply best-batch flags.'), 'error');
  }
}
