// Browser-local inspection notes and unsaved choices never replay catalog writes.
// ES module.

import { getVisibleItems } from './grid.js';
import { rqAnimalStates } from './queue-coverage.js';
import { rqClearCrop } from './queue-focus.js';
import { VireoFilter, safeFetch } from './shared.js';
import { state } from './state.js';

/** @type {ReviewQueueState} */
export var reviewQueue = {workspace: null, key: '', session: {photoId: null, items: {}, followUpOnly: false},
  enabled: false, items: [], current: null, subjects: [], sequence: 0, cropSequence: 0,
  savedRules: null, savedVisual: null, source: 'auto', manual: false, busy: false, storageError: false};

/** @param {string} id @returns {HTMLElement} */
export function rqElement(id) { return /** @type {HTMLElement} */ (document.getElementById(id)); }

/** @param {string} key @returns {unknown} */
export function rqRead(key) {
  try { return JSON.parse(localStorage.getItem(key) || 'null'); }
  catch (_error) { return null; }
}

/** @param {string} key @param {unknown} value */
export function rqWrite(key, value) {
  try { localStorage.setItem(key, JSON.stringify(value)); }
  catch (_error) {
    reviewQueue.storageError = true;
    rqElement('rqStorageStatus').textContent = 'Browser storage is unavailable. Inspection works, but this session cannot resume after reload.';
  }
}

/** @param {unknown} center @returns {center is [number,number]} */
function rqValidCenter(center) {
  return Array.isArray(center) && center.length === 2 &&
    center.every(v => typeof v === 'number' && Number.isFinite(v) && v >= 0 && v <= 1);
}

/** @param {unknown} value @returns {ReviewQueueSession} */
export function rqSession(value) {
  var session = /** @type {Partial<ReviewQueueSession>|null} */ (value);
  var items = /** @type {Record<string, ReviewQueueItemState>} */ ({});
  if (session && session.items && typeof session.items === 'object') {
    Object.entries(session.items).forEach(function(entry) {
      var item = entry[1];
      if (!/^\d+$/.test(entry[0]) || !item || typeof item !== 'object') return;
      /** @type {ReviewQueueItemState} */
      var restored = {inspected: item.inspected === true, unresolved: item.unresolved === true,
        subject: Number.isSafeInteger(item.subject) ? item.subject : null,
        center: rqValidCenter(item.center) ? item.center : null};
      if (item.pendingFlag === 'flagged' || item.pendingFlag === 'rejected' || item.pendingFlag === 'none') {
        restored.pendingFlag = item.pendingFlag;
      }
      if (typeof item.generation === 'string' && item.coverage && typeof item.coverage === 'object') {
        restored.coverage = {};
        for (var [key, record] of Object.entries(item.coverage)) {
          if (/^[a-f0-9]{64}$/.test(key) && record && typeof record.confirmed === 'boolean' && Array.isArray(record.notes) &&
              record.notes.every(n => n && typeof n.label === 'string' && typeof n.evidence === 'string' &&
                (n.center == null || rqValidCenter(n.center)) && (n.region === null || Number.isSafeInteger(n.region)) && rqAnimalStates.includes(n.state))) {
            restored.coverage[key] = record;
          }
        }
        restored.generation = item.generation;
        if (item.entry !== undefined && Number.isSafeInteger(item.entry) &&
            restored.coverage[item.generation]?.notes[item.entry]) restored.entry = item.entry;
      }
      items[entry[0]] = restored;
    });
  }
  return {photoId: Number.isSafeInteger(session?.photoId) ? session?.photoId || null : null,
    items: items, followUpOnly: session?.followUpOnly === true};
}

function rqViewSettings() {
  return {collection: state.currentCollection, tab: state.currentTab, model: state.currentModel, sort: state.currentSort,
    evidence: state.reviewEvidenceFilter, confidence: state.minConfidence, fingerprint: state.currentLabelsFingerprint, photoId: state.currentPhotoIdFilter,
    enabled: reviewQueue.enabled, source: reviewQueue.source,
    rules: VireoFilter.getRules(), visual: VireoFilter.getVisual()};
}

export function rqScopeKey() {
  return 'vireo:review-queue:' + reviewQueue.workspace + ':' + JSON.stringify({
    collection: state.currentCollection, tab: state.currentTab, model: state.currentModel, evidence: state.reviewEvidenceFilter, confidence: state.minConfidence,
    fingerprint: state.currentLabelsFingerprint, photoId: state.currentPhotoIdFilter,
    rules: VireoFilter.getRules(), visual: VireoFilter.getVisual(),
  });
}

export function rqSave() {
  if (reviewQueue.workspace === null) return;
  if (reviewQueue.key) rqWrite(reviewQueue.key, reviewQueue.session);
  rqWrite('vireo:review-view:' + reviewQueue.workspace, rqViewSettings());
}

// The Library opens Identify on photos it names: the whole library, or one
// fixed review set. The page then shows exactly those photos.
export function rqOpenedByLibrary() {
  var params = new URLSearchParams(window.location.search);
  return params.get('from') === 'library' || params.has('library_review');
}

export async function initializeReviewQueue() {
  /** @type {{id:number}} */ var workspace = await safeFetch('/api/catalog?include_folders=0', {}, {toast: false});
  reviewQueue.workspace = workspace.id;
  var view = /** @type {Partial<ReturnType<typeof rqViewSettings>>|null} */ (rqRead('vireo:review-view:' + workspace.id));
  if (!view) return;
  state.currentSort = typeof view.sort === 'string' ? view.sort : 'filename';
  /** @type {HTMLSelectElement} */ (rqElement('sortSelect')).value = state.currentSort;
  reviewQueue.enabled = view.enabled === true;
  reviewQueue.source = ['auto', 'working', 'original'].includes(view.source || '') ? view.source || 'auto' : 'auto';
  // Everything below hides photos or predictions. A collection, photo, model,
  // status or score filter left from an earlier visit would do that unseen.
  if (rqOpenedByLibrary()) return;
  if (Array.isArray(view.rules) || (view.rules && Array.isArray(view.rules.rules))) {
    reviewQueue.savedRules = view.rules;
    reviewQueue.savedVisual = view.visual || null;
  }
  state.currentCollection = typeof view.collection === 'string' ? view.collection : 'all';
  state.currentTab = ['all', 'pending', 'accepted', 'rejected'].includes(view.tab || '') ? view.tab || 'all' : 'all';
  state.reviewEvidenceFilter = ['all', 'questionable', 'deferred'].includes(view.evidence || '') ? view.evidence || 'all' : 'all';
  /** @type {HTMLSelectElement} */ (rqElement('reviewEvidenceFilter')).value = state.reviewEvidenceFilter;
  state.currentModel = typeof view.model === 'string' ? view.model : 'all';
  state.minConfidence = typeof view.confidence === 'number' && view.confidence >= 0 && view.confidence <= 1 ? view.confidence : 0;
  state.currentLabelsFingerprint = typeof view.fingerprint === 'string' ? view.fingerprint : null;
  state.currentPhotoIdFilter = Number.isSafeInteger(view.photoId) ? view.photoId || null : null;
  /** @type {HTMLInputElement} */ (rqElement('confFilter')).value = String(state.minConfidence * 100);
  rqElement('confFilterVal').textContent = Math.round(state.minConfidence * 100) + '%';
}

export function reviewQueueSelectCollection() {
  var select = /** @type {HTMLSelectElement} */ (rqElement('collectionFilter'));
  select.value = state.currentCollection;
  var option = select.selectedOptions[0];
  if (!option || option.disabled) {
    // Keep the missing scope closed; never silently broaden it to the workspace.
    select.add(new Option('Saved collection unavailable (' + state.currentCollection + ')', state.currentCollection, true, true));
  }
}

/** @param {number} id @returns {ReviewQueueItemState} */
export function rqItem(id) {
  var key = String(id);
  return reviewQueue.session.items[key] || (reviewQueue.session.items[key] =
    {inspected: false, unresolved: false, subject: null, center: null});
}

export function rqPhotos() {
  if (reviewQueue.linkedPhoto && state.currentPhotoIdFilter === reviewQueue.linkedPhoto.photo_id &&
      state.currentCollection === 'all' && state.currentModel === 'all' && state.currentTab === 'all' &&
      state.minConfidence === 0 && state.reviewEvidenceFilter === 'all' && !state.currentLabelsFingerprint &&
      !VireoFilter.hasFilters() && !VireoFilter.getVisual()) return [reviewQueue.linkedPhoto];
  var seen = new Set();
  return getVisibleItems(true).filter(function(p) {
    if (seen.has(p.photo_id)) return false;
    seen.add(p.photo_id); return true;
  });
}

export function rqProgress() {
  var photos = rqPhotos();
  return {total: photos.length,
    inspected: photos.filter(function(p) { return reviewQueue.session.items[String(p.photo_id)]?.inspected; }).length,
    decided: photos.filter(function(p) { return p.flag === 'flagged' || p.flag === 'rejected'; }).length,
    unresolved: photos.filter(function(p) { return reviewQueue.session.items[String(p.photo_id)]?.unresolved; }).length};
}

// Clear visible inspection snapshots as soon as a filter/catalog refresh starts.
export function rqBeginReload() {
  state.predictionsReloading = true;
  reviewQueue.linkedPhoto = null;
  rqElement('rqComparison').textContent = '';
  rqElement('rqCoverage').hidden = true;
  ++reviewQueue.sequence;
  reviewQueue.current = null;
  rqClearCrop();
}

// Snapshot the effective expression alongside the photo anchor. A delayed
// workspace UI-state write must not send a resumed queue to a different scope.
export function rqRestoreFilters() {
  var params = new URLSearchParams(window.location.search);
  var explicitFilters = Array.from(params.keys()).some(function(key) {
    return !['model', 'labels_fingerprint', 'photo_id'].includes(key);
  });
  if (explicitFilters || reviewQueue.savedRules === null) return;
  if (JSON.stringify(VireoFilter.getRules()) === JSON.stringify(reviewQueue.savedRules) &&
      JSON.stringify(VireoFilter.getVisual()) === JSON.stringify(reviewQueue.savedVisual)) return;
  VireoFilter.loadExpression(reviewQueue.savedRules, reviewQueue.savedVisual);
}
