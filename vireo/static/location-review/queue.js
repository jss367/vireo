// The group queue: the current group, its facts, progress, and moving between groups.

import {
  hasPartialAssignmentProgress, resetAssignmentProgress, setAssignmentNavigationDisabled,
} from './assignment.js';
import { renderDiscrepancyGroup } from './discrepancies.js';
import { distanceBetween, formatCaptureRange, formatDistance, formatNumber } from './format.js';
import { renderPhotoMarkers } from './map.js';
import { renderThumbnails } from './photos.js';
import { escapeHtml } from './shared.js';
import { state } from './state.js';
import { loadSuggestions } from './suggestions.js';

export function currentGroup() { return state.groups[state.currentIndex] || null; }

/** @param {string} title @param {string} message @param {boolean=} error */ export function showEmpty(title, message, error) {
  /** @type {HTMLElement} */ (document.getElementById('locationReviewMain')).classList.add('location-review-hidden');
  var empty = /** @type {HTMLElement} */ (document.getElementById('locationReviewEmpty'));
  empty.classList.remove('location-review-hidden');
  /** @type {HTMLElement} */ (document.getElementById('locationReviewEmptyTitle')).textContent = title;
  var messageEl = /** @type {HTMLElement} */ (document.getElementById('locationReviewEmptyMessage'));
  messageEl.textContent = message;
  messageEl.classList.toggle('location-review-error', !!error);
}

export function updateProgress() {
  var completed = state.assignedGroups;
  var total = state.initialGroupCount;
  var pct = total ? Math.round((completed / total) * 100) : 100;
  /** @type {HTMLElement} */ (document.getElementById('locationReviewProgressText')).textContent = completed + ' of ' + total + (state.mode === 'discrepancies' ? ' reviewed' : ' assigned');
  /** @type {HTMLElement} */ (document.getElementById('locationReviewRemaining')).textContent = state.groups.length ? state.groups.length + ' in queue' : '';
  /** @type {HTMLElement} */ (document.getElementById('locationReviewProgressFill')).style.width = pct + '%';
}

/** @param {LocationGroup} group */ export function refreshGroupMetadata(group) {
  if (!group || !group.photos.length) return;
  if (state.mode === 'time' || state.mode === 'discrepancies') {
    group.captured_from = group.photos[0]?.timestamp;
    group.captured_to = group.photos[group.photos.length - 1]?.timestamp;
    return;
  }
  var referenceLng = Number(group.photos[0]?.longitude);
  var centerLat = group.photos.reduce(function(total, photo) {
    return total + Number(photo.latitude);
  }, 0) / group.photos.length;
  var lngDeltas = group.photos.map(function(photo) {
    return ((Number(photo.longitude) - referenceLng + 180) % 360 + 360) % 360 - 180;
  });
  var centerLng = ((referenceLng + lngDeltas.reduce(function(total, value) {
    return total + value;
  }, 0) / group.photos.length + 180) % 360 + 360) % 360 - 180;
  var timestamps = group.photos.map(function(photo) { return photo.timestamp; }).filter(Boolean).sort();
  group.center = {lat: centerLat, lng: centerLng};
  group.bounds = {
    south: Math.min.apply(null, group.photos.map(function(photo) { return Number(photo.latitude); })),
    west: Math.min.apply(null, group.photos.map(function(photo) { return Number(photo.longitude); })),
    north: Math.max.apply(null, group.photos.map(function(photo) { return Number(photo.latitude); })),
    east: Math.max.apply(null, group.photos.map(function(photo) { return Number(photo.longitude); })),
  };
  group.spread_m = Math.round(Math.max.apply(null, group.photos.map(function(photo) {
    return distanceBetween(centerLat, centerLng, Number(photo.latitude), Number(photo.longitude));
  })) * 10) / 10;
  group.captured_from = timestamps.length ? timestamps[0] : null;
  group.captured_to = timestamps.length ? timestamps[timestamps.length - 1] : null;
}

/** @param {LocationGroup} group */ function renderGroupFacts(group) {
  /** @type {HTMLElement} */ (document.getElementById('locationReviewGroupTitle')).textContent = formatNumber(group.count) + (group.count === 1 ? ' photo' : ' photos');
  /** @type {HTMLElement} */ (document.getElementById('locationReviewGroupPosition')).textContent = (state.mode === 'time' ? 'Suggested outing ' : 'Coordinate group ') + (state.currentIndex + 1) + ' of ' + state.groups.length;
  /** @type {HTMLElement} */ (document.getElementById('locationReviewCaptured')).textContent = formatCaptureRange(group);
  /** @type {HTMLElement} */ (document.getElementById('locationReviewSpread')).textContent = state.mode === 'time' ? (group.captured_from ? 'Capture time · review before assigning' : 'Date unavailable · review individually') : group.spread_m < 10 ? 'Same point' : formatDistance(group.spread_m) + ' from center';
  /** @type {HTMLElement} */ (document.getElementById('locationReviewCoordinates')).textContent =
    state.mode === 'time' ? 'No usable GPS. Assigning a saved or searched place uses that place’s coordinates; a custom name adds a location label only.' :
    'Center: ' + locationGroupCenter(group).lat.toFixed(6) + ', ' + locationGroupCenter(group).lng.toFixed(6) + '. These are the original photo coordinates; assigning a name will not change them.';
  /** @type {HTMLElement} */ (document.getElementById('locationReviewFilenames')).innerHTML = group.photos.map(function(photo) {
    return '<div>' + escapeHtml(photo.filename) + '</div>';
  }).join('');
  /** @type {HTMLButtonElement} */ (document.getElementById('locationReviewPrevious')).disabled = state.groups.length < 2;
  /** @type {HTMLButtonElement} */ (document.getElementById('locationReviewNext')).disabled = state.groups.length < 2;
  renderThumbnails(group);
}

export function renderCurrentGroup() {
  state.assignment = null;
  state.isAssigning = false;
  resetAssignmentProgress();
  setAssignmentNavigationDisabled(false);
  var group = currentGroup();
  if (!group) {
    if (state.skippedGroups.length) {
      showEmpty(
        'Location review paused',
        formatNumber(state.skippedGroups.length) +
          (state.skippedGroups.length === 1 ? ' group was' : ' groups were') +
          ' skipped without changes. ' +
          (state.skippedGroups.length === 1 ? 'It will' : 'They will') +
          ' appear again the next time you open this review set.'
      );
    } else {
      showEmpty('All locations reviewed', 'There are no remaining groups in this set.');
    }
    if (state.mode === 'discrepancies' && state.queuedCorrections) {
      /** @type {HTMLElement} */ (document.getElementById('locationReviewEmptyMessage')).textContent += ' ' + state.queuedCorrections +
        ' corrections were queued. Review queued metadata changes and sync to write them to the sidecars.';
    }
    updateProgress();
    return;
  }
  // History can restore a group after the completed/empty screen hid these.
  /** @type {HTMLElement} */ (document.getElementById('locationReviewMain')).classList.remove('location-review-hidden');
  /** @type {HTMLElement} */ (document.getElementById('locationReviewEmpty')).classList.add('location-review-hidden');
  state.photoPage = 0;
  state.renderToken += 1;
  if (state.mode === 'discrepancies') { renderDiscrepancyGroup(group); updateProgress(); return; }
  var token = state.renderToken;
  state.selectedChoice = null;
  state.savedCandidates = [];
  state.googleCandidates = [];
  state.googleCandidatesLoaded = false;
  state.regionCandidates = [];
  state.searchedCandidate = null;
  /** @type {HTMLInputElement} */ (document.getElementById('locationReviewSearch')).value = '';
  var assign = /** @type {HTMLButtonElement} */ (document.getElementById('locationReviewAssign'));
  assign.disabled = true;
  assign.textContent = 'Select a location';
  /** @type {HTMLElement} */ (document.getElementById('locationReviewSuggestionStatus')).textContent = 'Looking nearby…';
  /** @type {HTMLElement} */ (document.getElementById('locationReviewCandidates')).innerHTML = '<div class="location-review-loading">Finding saved and nearby locations…</div>';
  renderGroupFacts(group);
  renderPhotoMarkers(group);
  updateProgress();
  loadSuggestions(group, token);
}

/** @param {number} direction */ export function moveGroup(direction) {
  if (state.isAssigning || hasPartialAssignmentProgress() || state.groups.length < 2) return;
  state.currentIndex = (state.currentIndex + direction + state.groups.length) % state.groups.length;
  renderCurrentGroup();
}

/** @param {LocationGroup} group @returns {LocationPoint} */
export function locationGroupCenter(group) {
  if (!group.center) throw new Error('The coordinate group has no center');
  return group.center;
}

/** @param {LocationGroup} group @returns {{name:string;latitude:number;longitude:number}} */
export function locationAssignedPlace(group) {
  if (!group.assigned_location) throw new Error('The GPS review group has no assigned location');
  return group.assigned_location;
}
