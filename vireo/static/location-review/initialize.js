// Opening the review set: options, collections, config, the map, and the preview.

import { formatNumber } from './format.js';
import { initMap } from './map.js';
import { renderCurrentGroup, showEmpty, updateProgress } from './queue.js';
import { previewRequest, checkPendingSync, safeFetch, showToast } from './shared.js';
import { loadCollectionChoices, parseSource } from './source.js';
import { state } from './state.js';

export async function initialize() {
  state.source = await parseSource();
  var sourceParams = new URLSearchParams(window.location.search);
  if (state.mode !== 'coordinates' && !state.source && !sourceParams.has('source') && !sourceParams.has('collection_id')) {
    state.source = {scope: 'all'};
  }
  if ([15, 30, 60, 120].indexOf(state.gapMinutes) === -1) state.gapMinutes = 60;
  /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewMode')).value = state.mode;
  /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewGap')).value = String(state.gapMinutes);
  document.body.classList.toggle('location-review-time', state.mode === 'time');
  document.body.classList.toggle('location-review-discrepancies', state.mode === 'discrepancies');
  document.querySelectorAll(/** @type {'div'} */ ('.discrepancy-only')).forEach(function(el) { el.hidden = state.mode !== 'discrepancies'; });
  /** @type {HTMLInputElement} */ (document.getElementById('locationReviewDistance')).value = String(state.minimumDistance);
  /** @type {HTMLInputElement} */ (document.getElementById('locationReviewIncludeKept')).checked = state.includeKept;
  document.querySelectorAll(/** @type {'div'} */ ('.time-only')).forEach(function(el) { el.hidden = state.mode !== 'time'; });
  if (state.mode === 'time') {
    /** @type {HTMLElement} */ (document.getElementById('locationReviewScope')).textContent = 'Grouping photos by capture time…';
    /** @type {HTMLElement} */ (document.getElementById('locationReviewLocationsHeading')).textContent = 'Choose a location';
    /** @type {HTMLElement} */ (document.getElementById('locationReviewBasisLabel')).textContent = 'Grouping evidence';
    /** @type {HTMLInputElement} */ (document.getElementById('locationReviewSearch')).placeholder = 'Search saved locations, find a place, or enter a name';
    /** @type {HTMLElement} */ (document.getElementById('locationReviewSuggestionMode')).hidden = true;
    try {
      /** @type {LocationSaved[]} */ var keywords = await safeFetch('/api/keywords/all', {}, {toast: false});
      state.savedLocations = keywords.filter(function(keyword) { return keyword.type === 'location'; });
    } catch (e) { showToast('Saved locations could not be loaded. You can still enter a custom name.', 'error'); }
  }
  try {
    await loadCollectionChoices();
  } catch (e) {
    if (!state.source) {
      /** @type {HTMLElement} */ (document.getElementById('locationReviewScope')).textContent = 'Collections could not be loaded';
      /** @type {HTMLElement} */ (document.getElementById('locationReviewProgressText')).textContent = 'Unavailable';
      showEmpty('Could not load collections', (e instanceof Error ? e.message : '') || 'The collection list is temporarily unavailable.', true);
      return;
    }
  }
  if (!state.source) {
    /** @type {HTMLElement} */ (document.getElementById('locationReviewScope')).textContent = 'Choose a collection to begin';
    /** @type {HTMLElement} */ (document.getElementById('locationReviewProgressText')).textContent = 'Ready';
    /** @type {HTMLElement} */ (document.getElementById('locationReviewRemaining')).textContent = '';
    /** @type {HTMLElement} */ (document.getElementById('locationReviewProgressFill')).style.width = '0';
    showEmpty(
      'Choose a collection',
      sourceParams.get('source') === 'selection'
        ? 'This selection has expired or is unavailable in this library. Return to Browse to select the photos again.'
        : 'Select a collection or All available photos above. To add locations to photos without GPS, choose Missing GPS · group by time.'
    );
    return;
  }
  try {
    state.config = await safeFetch('/api/config', {}, {toast: false});
  } catch (e) { state.config = {}; }
  await initMap();
  if (state.mode === 'discrepancies') {
    if (state.map) /** @type {HTMLElement} */ (document.getElementById('locationReviewMapMessage')).classList.add('location-review-hidden');
    else /** @type {HTMLElement} */ (document.getElementById('locationReviewMapMessage')).textContent = 'Map unavailable. Coordinates, distances and photo review are still available.';
    checkPendingSync();
    if (!state.config?.write_assigned_location_to_xmp) {
      /** @type {HTMLElement} */ (document.getElementById('locationReviewCorrectionStatus')).textContent = 'To queue corrections, first enable Write assigned locations to XMP in Settings.';
    }
  }
  await refreshLocationReview();
}

const previewOptions = previewRequest('location-review');

export async function refreshLocationReview() {
  if (!state.source) return;
  const scope = /** @type {HTMLElement} */ (document.getElementById('locationReviewScope'));
  scope.textContent = state.mode === 'discrepancies' ? 'Checking GPS differences…' : 'Grouping photos…';
  const options = previewOptions({
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(Object.assign({}, state.source, {mode: state.mode, gap_minutes: state.gapMinutes, minimum_distance_m: state.minimumDistance, include_reviewed: state.includeKept}))
  });
  try {
    /** @type {LocationPreview} */ var preview = await safeFetch('/api/location-review/preview', options, {toast:false});
    if (options.signal.aborted) return;
    state.groups = preview.groups || [];
    state.currentIndex = 0;
    state.assignedGroups = 0;
    state.skippedGroups = [];
    state.queuedCorrections = 0;
    state.renderToken += 1;
    state.initialGroupCount = state.groups.length;
    var scopeParts = [formatNumber(preview.reviewable) + (preview.reviewable === 1 ? ' photo' : ' photos') + ' ready for review'];
    var assigned = (preview.skipped || []).filter(function(photo) { return photo.reason === 'already_has_location'; }).length;
    var withCoordinates = (preview.skipped || []).length - assigned;
    if (assigned) scopeParts.push(formatNumber(assigned) + ' already assigned');
    if (withCoordinates) scopeParts.push(formatNumber(withCoordinates) + ' already have GPS');
    if ((preview.unresolved || []).length) scopeParts.push(formatNumber(preview.unresolved?.length) + ' without usable coordinates');
    /** @type {HTMLElement} */ (document.getElementById('locationReviewScope')).textContent = scopeParts.join(' · ');
    if (!state.groups.length) {
      showEmpty('No locations to review', state.mode === 'discrepancies' ? 'No unreviewed GPS differences exceed this distance. Photos need both GPS and an assigned place with coordinates. Existing sidecar corrections are excluded.' : preview.total ? (state.mode === 'time' ? 'Every photo in this set already has a location or usable GPS.' : 'Every photo in this set is already assigned or lacks usable coordinates.') : 'This set contains no photos.');
      updateProgress();
      return;
    }
    renderCurrentGroup();
  } catch (e) {
    if (options.signal.aborted) return;
    scope.textContent = 'Preview unavailable';
    showEmpty('Could not load locations', (e instanceof Error ? e.message : '') || 'The location review set could not be opened.', true);
  }
}
