// The review source: Back to Browse, the collection picker, and changing review options.

import { hasPartialAssignmentProgress } from './assignment.js';
import { formatNumber } from './format.js';
import { safeFetch, showToast } from './shared.js';
import { state } from './state.js';

export function returnToBrowse() { window.location.href = state.returnUrl || '/browse'; }

/** @type {string|null} */
let selectionKey = null;

export async function parseSource() {
  var params = new URLSearchParams(window.location.search);
  if (params.get('source') === 'selection' && (params.has('collection_id') || params.has('scope'))) return null;
  var collectionId = parseInt(params.get('collection_id') || '', 10);
  if (!isNaN(collectionId)) {
    try { state.returnUrl = sessionStorage.getItem('vireoLocationReviewReturn') || '/browse'; } catch {}
    return { collection_id: collectionId };
  }
  if (params.get('scope') === 'all') return {scope: 'all'};
  if (params.get('source') !== 'selection') return null;
  const token = params.get('selection');
  if (!token || !/^[a-zA-Z0-9-]+$/.test(token)) return null;
  try {
    /** @type {{id: number}} */
    const workspace = await safeFetch('/api/catalog?include_folders=0', {}, {toast: false});
    selectionKey = 'vireoLocationReview:' + workspace.id + ':' + token;
    const stored = JSON.parse(sessionStorage.getItem(selectionKey) || 'null');
    if (stored && Array.isArray(stored.photo_ids) && stored.photo_ids.length && stored.photo_ids.every(Number.isSafeInteger)) {
      if (stored.returnUrl) state.returnUrl = stored.returnUrl;
      return {photo_ids: stored.photo_ids};
    }
  } catch {
    // An unavailable workspace or blocked storage must never widen the review.
  }
  return null;
}

/** @param {LocationCollection} collection */ function collectionOptionLabel(collection) {
  var count = collection.available_photo_count != null
    ? collection.available_photo_count
    : collection.photo_count;
  if (count == null) return collection.name;
  var offline = Number(collection.offline_photo_count || 0);
  return collection.name + ' (' + formatNumber(count) + ' available' +
    (offline ? ', ' + formatNumber(offline) + ' offline' : '') + ')';
}

export async function loadCollectionChoices() {
  var select = /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewCollection'));
  try {
    state.collections = await safeFetch('/api/collections', {}, {toast: false});
  } catch (e) {
    var option = select.options[0]; if (option) option.textContent = 'Collections unavailable';
    throw e;
  }

  state.collections.forEach(function(collection) {
    var option = document.createElement('option');
    option.value = String(collection.id);
    option.textContent = collectionOptionLabel(collection);
    if (collection.count_error) {
      option.disabled = true;
      option.textContent = collection.name + ' (unavailable — edit rules to fix)';
    } else if (collection.has_visual) {
      // Location review consumes the collection via
      // get_collection_photo_ids, which is rules-only. Match the
      // server-side 400 by disabling with an explanatory label.
      option.disabled = true;
      option.textContent = collection.name + ' (visual — open in Browse)';
      option.title = 'Visual collections can only be used from Browse, where the filter bar resolves the visual-search clause.';
    }
    select.appendChild(option);
  });

  if (state.source && state.source.photo_ids) {
    var selectionOption = document.createElement('option');
    selectionOption.value = '__selection__';
    selectionOption.textContent = 'Selected photos (' + formatNumber(state.source.photo_ids.length) + ')';
    select.insertBefore(selectionOption, select.options[1] || null);
    select.value = '__selection__';
  } else if (state.source && state.source.scope === 'all') {
    select.value = 'all';
  } else if (state.source && state.source.collection_id != null) {
    select.value = String(state.source.collection_id);
  }
}

/** @param {LocationSource|null} source */ export function changeReviewSource(source) {
  if (state.isAssigning || hasPartialAssignmentProgress()) return;
  if (!source) {
    /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewMode')).value = state.mode;
    /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewGap')).value = String(state.gapMinutes);
    showToast('Choose a collection or All available photos before changing review options.', 'error');
    return;
  }
  var params = new URLSearchParams();
  // A review the Library opened keeps the Library's tabs and return button.
  const openedFromLibrary = new URLSearchParams(location.search).get('from') === 'library';
  if (source && source.collection_id != null) {
    params.set('collection_id', String(source.collection_id));
    const current = new URLSearchParams(location.search);
    const token = current.get('library_review');
    if (token && current.get('collection_id') === String(source.collection_id)) params.set('library_review', token);
  }
  else if (source && source.photo_ids) {
    params.set('source', 'selection');
    params.set('selection', new URLSearchParams(location.search).get('selection') || '');
  }
  else params.set('scope', 'all');
  if (/** @type {HTMLSelectElement} */ (document.getElementById('locationReviewMode')).value === 'time') {
    params.set('mode', 'time');
    params.set('gap_minutes', /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewGap')).value);
  }
  if (/** @type {HTMLSelectElement} */ (document.getElementById('locationReviewMode')).value === 'discrepancies') {
    var distance = /** @type {HTMLInputElement} */ (document.getElementById('locationReviewDistance'));
    if (!distance.reportValidity()) return;
    params.set('mode', 'discrepancies');
    params.set('minimum_distance_m', distance.value);
    params.set('include_reviewed', String(/** @type {HTMLInputElement} */ (document.getElementById('locationReviewIncludeKept')).checked));
  }
  if (openedFromLibrary) params.set('from', 'library');
  window.location.href = '/locations/review?' + params.toString();
}

/** @param {number} photoId */ export function dropPhotoFromSelectionSource(photoId) {
  if (!state.source || !Array.isArray(state.source.photo_ids)) return;
  if (state.source.photo_ids.indexOf(photoId) === -1) return;
  state.source.photo_ids = state.source.photo_ids.filter(function(id) {
    return id !== photoId;
  });
  if (selectionKey) {
    try {
      sessionStorage.setItem(selectionKey, JSON.stringify({photo_ids: state.source.photo_ids, returnUrl: state.returnUrl}));
    } catch {
      showToast('Could not update the saved selection. Start a new review from Browse before reloading.', 'warning');
    }
  }
  var selectionOption = document.querySelector(
    '#locationReviewCollection option[value="__selection__"]'
  );
  if (selectionOption) {
    selectionOption.textContent = 'Selected photos ('
      + formatNumber(state.source.photo_ids.length) + ')';
  }
}
