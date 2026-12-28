// Selection, ratings, reveal/copy, wildlife exclusion, and photo editing.
// ES module.

import { _grmActionTargetIds } from './group-changes.js';
import { renderGroupModal } from './group-render.js';
import { grmState } from './group-session.js';
import { findPhotoInResults } from './inspection.js';
import { grmHasPendingUserEdits, pipelineReviewVisiblePhotoList } from './lightbox-integration.js';
import { pipelineReviewUniquePhotoIds } from './organization.js';
import {
  isPhotoActionableInReviewScope, isScopedReviewView, notifyReadOnlyScopedView, photoIdsInReviewScope,
  refreshLatestScopeSnapshotIfCurrent,
} from './scope.js';
import {
  isTauri, nativeMenuPhotoIdsOverride, safeFetch, setEditNavList, showRevealFeedback, showToast,
} from './shared.js';
import { state } from './state.js';

// Expose the last explicit Process Review selection to the shared native
// Photo menu. The burst modal owns a real multi-selection; the main results
// grid is single-select and remembers the card most recently right-clicked.
// The non-Group-Review sources pass through the scope guard, so a photo a
// Folder/Collection scope hides never comes back as the native menu's target.
export function getActiveSelection() {
  var override = nativeMenuPhotoIdsOverride();
  if (override && override.length) {
    return photoIdsInReviewScope(
      pipelineReviewUniquePhotoIds(override)
    );
  }
  var overlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
  if (overlay && overlay.classList.contains('open') && grmState) {
    return pipelineReviewUniquePhotoIds(_grmActionTargetIds());
  }
  if (state.inspectPhotoId) return photoIdsInReviewScope([state.inspectPhotoId]);
  return photoIdsInReviewScope(state.pipelineReviewContextPhotoIds.slice());
}

/** @param {number[]} photoIds @param {number} rating */
export async function setPipelineReviewRating(photoIds, rating) {
  if (isScopedReviewView()) {
    notifyReadOnlyScopedView();
    return false;
  }
  if (grmState && grmState.applying) {
    showToast('Group Review is applying changes — wait for it to finish', 'warning');
    return false;
  }
  var ids = photoIdsInReviewScope(pipelineReviewUniquePhotoIds(photoIds));
  if (!ids.length) return false;
  try {
    await safeFetch('/api/batch/rating', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: ids, rating: rating}),
    });
  } catch(e) { return false; }
  ids.forEach(function(id) {
    var photo = findPhotoInResults(id);
    if (photo) photo.rating = rating;
  });
  if (/** @type {HTMLElement} */ (document.getElementById('grmOverlay')).classList.contains('open')) {
    renderGroupModal();
  }
  showToast('Rated ' + ids.length + ' photo' + (ids.length === 1 ? '' : 's') + ' ' + rating, 'success');
  refreshLatestScopeSnapshotIfCurrent();
  return true;
}

/** @param {number} photoId @param {number} rating */
export function setRatingFor(photoId, rating) {
  return setPipelineReviewRating([photoId], rating);
}

/** @param {number} rating */
export function batchSetRating(rating) {
  return setPipelineReviewRating(getActiveSelection(), rating);
}

/** @param {number} photoId */
export function revealPhoto(photoId) {
  return safeFetch('/api/files/reveal', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({photo_id: photoId}),
  }, {toast: false}).then(function(data) {
    showRevealFeedback(data);
  }).catch(function(err) {
    showToast('Reveal failed: ' + (err.message || 'request failed'), 'error');
  });
}

/** @param {number[]} photoIds */
export async function copyPhotoPaths(photoIds) {
  var ids = pipelineReviewUniquePhotoIds(photoIds);
  var settled = await Promise.allSettled(ids.map(function(id) {
    return /** @type {Promise<{path?: string}>} */ (safeFetch('/api/photos/' + id, {}, {toast: false}));
  }));
  var paths = settled.flatMap(result => result.status === 'fulfilled' && result.value.path ? [result.value.path] : []);
  if (!paths.length) {
    showToast('No paths could be copied', 'error');
    return false;
  }
  try {
    await navigator.clipboard.writeText(paths.join('\n'));
    showToast(paths.length === 1 ? 'Path copied' : paths.length + ' paths copied', 'success');
    return true;
  } catch(e) {
    showToast('Could not copy paths', 'error');
    return false;
  }
}

/** @param {number} photoId @param {boolean} excluded */
export async function setWildlifeExcludedFor(photoId, excluded) {
  if (isScopedReviewView()) {
    notifyReadOnlyScopedView();
    return false;
  }
  if (grmState && grmState.applying) {
    showToast('Group Review is applying changes — wait for it to finish', 'warning');
    return false;
  }
  if (!isPhotoActionableInReviewScope(photoId)) return false;
  try {
    await safeFetch('/api/photos/' + photoId + '/wildlife_excluded', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({excluded: !!excluded}),
    });
  } catch (e) { return false; }
  var photo = findPhotoInResults(photoId);
  if (photo) photo.wildlife_excluded = excluded ? 1 : 0;
  // A smart collection whose rules key on wildlife_excluded (either
  // directly or through a wildlife_excluded sub-clause) needs its
  // membership re-checked after this write, same as every other
  // mutation site. Without this, the dropped photo stays visible under a
  // collection scope until it is reselected or the page reloads.
  refreshLatestScopeSnapshotIfCurrent();
  return true;
}

/** @param {number} photoId */
export function openPipelinePhotoEditor(photoId) {
  if (isScopedReviewView()) {
    notifyReadOnlyScopedView();
    return false;
  }
  if (!isPhotoActionableInReviewScope(photoId)) return false;
  var url = '/edit/' + photoId;
  var groupOpen = /** @type {HTMLElement} */ (document.getElementById('grmOverlay')).classList.contains('open');
  var tauri = isTauri();
  if (groupOpen && tauri && grmHasPendingUserEdits()) {
    showToast('Apply or close Group Review before leaving this page', 'warning');
    return false;
  }
  setEditNavList(pipelineReviewVisiblePhotoList(photoId), photoId);
  if (groupOpen && !tauri) {
    // Inherit this tab's editor order, then detach before navigating.
    const editor = window.open('about:blank', '_blank');
    if (!editor) {
      showToast('Allow pop-ups to open the photo editor.', 'warning');
      return false;
    }
    editor.opener = null;
    editor.location.href = url;
  } else {
    window.location.href = url;
  }
  return true;
}
