// Loading /api/predictions, its sequence guard, and the reload flag that gates decisions.
// ES module.

import { joinPagedReviewCards, reviewCardCounts } from './cards.js';
import { switchCollection } from './collections.js';
import { renderAll } from './controls.js';
import { filterReviewRows, skippedPredictionOrder } from './grid.js';
import { reviewQueue, rqBeginReload } from './queue-state.js';
import { VireoFilter, VireoLoadingStatus, loadingPhotos, safeFetch } from './shared.js';
import { state } from './state.js';

/** @param {number} epoch */ export function _predictionEpochStale(epoch) {
  return epoch !== state.loadPredictionsEpoch;
}

// With no collection, filter or photo chosen, the request returns every
// prediction in the library, which takes from seconds to minutes on a large
// catalog; a collection returns only its own.
var REVIEW_WORKSPACE_LOAD_HINT = 'All collections loads every prediction in this library. '
  + 'A single collection loads faster.';

/** @type {VireoLoadingStatusHandle | null} */
var _reviewLoadStatus = null;

/** The line above the grid that says a load is running or has failed. */
export function reviewLoadStatus() {
  if (!_reviewLoadStatus) {
    _reviewLoadStatus = VireoLoadingStatus.create(
      /** @type {HTMLElement} */ (document.getElementById('loading')),
      { content: document.getElementById('grid') }
    );
  }
  return _reviewLoadStatus;
}

/** @param {unknown} err */
function showReviewLoadFailure(err) {
  reviewLoadStatus().fail('Could not load predictions: ' + (err instanceof Error ? err.message : String(err)), {
    retry: function() { switchCollection(state.currentCollection); },
  });
}

/** @param {URLSearchParams} params */
function reviewLoadHint(params) {
  var narrowed = ['rules', 'visual', 'collection_id', 'photo_ids'].some(function(key) {
    return params.has(key);
  });
  return narrowed ? '' : REVIEW_WORKSPACE_LOAD_HINT;
}

/** @param {URLSearchParams} params @param {number} epoch */
async function fetchReviewScope(params, epoch) {
  var photoId = state.currentPhotoIdFilter;
  var paged = !!reviewLoadHint(params);
  if (paged) params.set('after_photo', '0');
  var qs = params.toString();
  /** @type {{predictions?:ReviewPrediction[];visual?:unknown;next_photo?:number|null;workspace_id?:number}} */
  var predData = await safeFetch('/api/predictions' + (qs ? '?' + qs : ''), {}, {toast: false});
  if (paged && reviewQueue.workspace != null && predData.workspace_id !== reviewQueue.workspace) {
    throw new Error('Library changed. Reload Identify.');
  }
  if (paged && predData.next_photo != null) await readRemainingWorkspacePages(params, epoch, predData);
  var linkedPhoto = null;
  if (!predData.predictions?.length && photoId && state.currentCollection === 'all' && !params.has('rules') && !params.has('visual')) {
    // Browse can open a photo with no predictions to inspect.
    /** @type {{id:number;filename:string;flag?:string}} */
    var linked = await safeFetch('/api/photos/' + photoId, {}, {toast: false});
    linkedPhoto = {photo_id: linked.id, filename: linked.filename, flag: linked.flag};
  }
  return {predData, linkedPhoto};
}

/** @type {ReviewPrediction[]|null} */
var reviewPreviewRows = null;

export function showReviewPreview() {
  if (!reviewPreviewRows) return;
  var photos = new Map();
  for (var row of filterReviewRows(reviewPreviewRows, state.currentTab)) {
    photos.set(row.photo_id, {id: row.photo_id, label: row.filename});
    if (photos.size === 8) break;
  }
  loadingPhotos.clear();
  loadingPhotos.show('Open a photo while the review queue loads', Array.from(photos.values()), '/review');
}

/** @param {URLSearchParams} params @param {number} epoch
 * @param {{predictions?:ReviewPrediction[];next_photo?:number|null;workspace_id?:number}} data */
async function readRemainingWorkspacePages(params, epoch, data) {
  var rows = data.predictions || [];
  var cursor = data.next_photo;
  params.set('workspace_id', String(data.workspace_id));
  params.set('page_size', '512');
  while (cursor != null && !_predictionEpochStale(epoch)) {
    if (!reviewPreviewRows && rows.length) {
      reviewPreviewRows = rows.slice(0, 512);
      showReviewPreview();
    }
    params.set('after_photo', String(cursor));
    /** @type {typeof data} */
    var page = await safeFetch('/api/predictions?' + params, {}, {toast: false});
    if (_predictionEpochStale(epoch)) return;
    if (page.workspace_id !== data.workspace_id) throw new Error('Library changed. Reload Identify.');
    if (page.next_photo != null && page.next_photo <= cursor) throw new Error('Prediction page did not advance.');
    for (var prediction of page.predictions || []) rows.push(prediction);
    cursor = page.next_photo;
  }
  if (_predictionEpochStale(epoch)) return;
  rows.sort((a, b) => b.confidence - a.confidence || a.id - b.id);
  joinPagedReviewCards(rows);
  data.predictions = rows;
}

export function clearReviewPreview() {
  reviewPreviewRows = null;
  loadingPhotos.clear();
}

export async function loadPredictions() {
  var myEpoch = ++state.loadPredictionsEpoch;
  clearReviewPreview();
  skippedPredictionOrder.clear();
  rqBeginReload();
  // Disable the header Accept All immediately so it cannot iterate the
  // stale ``predictions`` array while this reload is in flight. The
  // per-card actions check this flag in their own handlers.
  var _acceptAllReloadBtn = /** @type {HTMLButtonElement} */ (document.getElementById('acceptAllBtn'));
  if (_acceptAllReloadBtn) {
    _acceptAllReloadBtn.disabled = true;
    _acceptAllReloadBtn.textContent = 'Reloading…';
  }
  /** @type {HTMLElement} */ (document.getElementById('empty')).style.display = 'none';

  try {
    var params = new URLSearchParams({evidence: '1'});
    if (VireoFilter && VireoFilter.getRules) {
      var rules = VireoFilter.getRules();
      var ruleCount = Array.isArray(rules) ? rules.length : (rules.rules || []).length;
      if (ruleCount) params.set('rules', JSON.stringify(rules));
      var visual = VireoFilter.getVisual ? VireoFilter.getVisual() : null;
      if (visual) params.set('visual', JSON.stringify(visual));
    }
    // Forward the active Review collection so rule/visual resolution and the
    // returned visual_info describe the collection-scoped queue (not the
    // whole library). Without this, a visual clause with the collection
    // holding no embeddings would still return ``status: ok`` from
    // out-of-collection photos, the client would intersect those away, and
    // the Review grid would empty out while the visual chip stayed on-screen
    // with no fallback warning. Also keeps the filter-bar total honest —
    // it's the collection-scoped match count, not a library-wide proxy.
    if (state.currentCollection !== 'all') {
      var collId = parseInt(state.currentCollection, 10);
      if (!isNaN(collId)) params.set('collection_id', String(collId));
    }
    if (state.currentPhotoIdFilter != null) params.set('photo_ids', String(state.currentPhotoIdFilter));
    reviewLoadStatus().start('Loading photos…', { hint: reviewLoadHint(params) });
    const {predData, linkedPhoto} = await fetchReviewScope(params, myEpoch);
    if (myEpoch !== state.loadPredictionsEpoch) return;
    clearReviewPreview();
    reviewQueue.linkedPhoto = linkedPhoto;
    state.allPredictions = predData.predictions || [];
    if (VireoFilter && VireoFilter.setResultTotal) {
      /** @type {Record<number,boolean>} */ var uniquePhotos = {};
      state.allPredictions.forEach(function(p) { uniquePhotos[p.photo_id] = true; });
      VireoFilter.setResultTotal(Object.keys(uniquePhotos).length);
    }
    // Surface the visual clause's status so the filter bar can warn on
    // fallback (no model / no embeddings / encoding failed). Without
    // this a visual chip stays on-screen while Accept All / bulk actions
    // operate on the broadened metadata-only result set.
    if (VireoFilter && VireoFilter.setVisualInfo) {
      VireoFilter.setVisualInfo(predData.visual || null);
    }

    // Re-apply collection filter if active
    if (state.currentCollection !== 'all' && state.collectionPhotoIds) {
      state.predictions = state.allPredictions.filter(function(p) { return state.collectionPhotoIds?.has(p.photo_id) || false; });
    } else {
      state.predictions = state.allPredictions.slice();
    }

    updateAvailableReviewModels();
    var pending = reviewCardCounts().pending || 0;
    state.mode = state.allPredictions.length > 0 ? 'review' : 'browse';

    /** @type {HTMLElement} */ (document.getElementById('title')).textContent =
      'Identify species (' + pending.toLocaleString() + ' pending cards)';
    document.title = 'Vireo - Identify (' + pending.toLocaleString() + ' pending cards)';

    state.predictionsReloading = false;
    reviewLoadStatus().done();
    renderAll();
  } catch(err) {
    if (myEpoch !== state.loadPredictionsEpoch) return;  // superseded — drop
    state.predictionsReloading = false;
    clearReviewPreview();
    showReviewLoadFailure(err);
    // Clear the stale ``predictions`` array before re-rendering so Accept
    // All and per-card handlers can't fire against the previous filter
    // or collection's rows under the new visible chips. Without this the
    // header button (and inline handlers) become enabled again with old
    // counts, letting users accept/reject predictions that are outside
    // the current filter scope.
    state.allPredictions = [];
    state.predictions = [];
    renderAll();
  }
}

function updateAvailableReviewModels() {
  // Extract unique models
  /** @type {Record<string,boolean>} */ var modelSet = {};
  state.allPredictions.forEach(function(p) {
    if (p.model && !modelSet[p.model]) modelSet[p.model] = true;
  });
  state.availableModels = Object.keys(modelSet);
  // Reset a stale ``currentModel`` when the new response no longer
  // contains it. Without this, a filter change (or collection switch)
  // that narrows the model universe leaves ``currentModel`` pinned to a
  // model that's not present: ``renderModelFilter()`` hides the selector
  // (0 or 1 models remain), while ``getVisibleItems()`` still filters by
  // the stale model — leaving an empty grid with no visible way to
  // clear the filter.
  if (state.currentModel !== 'all' && !modelSet[state.currentModel]) {
    state.currentModel = 'all';
  }
}
