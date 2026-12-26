// Duplicates page: one copy's card in a duplicate group, and the cards'
// library-aware right-click menu. The card's Keep and Trash
// buttons carry data-dup-action attributes that events.js handles.

import { state } from './state.js';
import { duplicateFileTrashIsPending, duplicateRequestError } from './cleanup.js';
import {
  buildPhotoMenu, escapeHtml, formatBytes, openContextMenu, safeFetch, showRevealFeedback, showToast,
  thumbnailUrl,
} from './shared.js';

/** @param {DuplicatePhoto} photo */
export function libraryMembership(photo) {
  if (!Array.isArray(photo.workspaces)) return '';
  if (!photo.workspaces.length) return '<div class="workspaces">Outside the library</div>';
  const label = Number.isSafeInteger(photo.id) && photo.id > 0
    ? '<a href="/library?photo_id=' + photo.id + '" title="Open in Library">In the library</a>'
    : 'In the library';
  return '<div class="workspaces">' + label + '</div>';
}

/** @param {DuplicatePhoto} photo @param {boolean} isWinner @param {string} [reason] @param {boolean} [isResolvedLoser] @param {boolean} [winnerMissingProtect] @param {boolean} [winnerOfflineProtect] */
export function renderCard(photo, isWinner, reason, isResolvedLoser, winnerMissingProtect, winnerOfflineProtect) {
  var cls = isWinner ? 'winner' : 'loser';
  // A copy on an offline volume is unknown, not missing — don't apply
  // the ``missing`` styling that renders it as gone.
  var missing = photo.exists === false && !photo.volume_offline;
  if (missing) cls += ' missing';
  var badge = isWinner ? 'KEEP' : (isResolvedLoser ? 'REJECTED' : 'WILL REJECT');
  // A catalog-wide scan can find copies outside the Library, where
  // /thumbnails/ 404s. /thumbnails/duplicate/ serves any group member.
  var thumbUrl = photo.id != null
    ? thumbnailUrl(photo)
        .replace(/^\/thumbnails\//, '/thumbnails/duplicate/')
    : null;
  var html = '<div class="dup-card ' + cls + '" data-photo-id="' +
             (photo.id != null ? photo.id : '') + '">';
  if (thumbUrl) {
    html += '<div class="thumb-wrap"><div class="thumb-placeholder">Loading thumbnail…</div>' +
            '<img class="thumb" decoding="async" width="180" height="135" data-thumbnail-src="' + escapeHtml(thumbUrl) +
            '" alt="' + escapeHtml(photo.filename || '') +
            '" data-dup-thumb></div>';
  } else {
    html += '<div class="thumb-placeholder">No thumbnail</div>';
  }
  html += '<span class="badge">' + badge + '</span>';
  if (state.filterMatchedIds && photo.id != null && state.filterMatchedIds.has(photo.id)) {
    html += '<span class="filter-match-badge" title="This member matches the active filters">Matches filter</span>';
  }
  if (missing) html += '<span class="missing-tag" title="File is no longer at this path on disk">Missing on disk</span>';
  html += '<div class="filename">' + escapeHtml(photo.filename || '') + '</div>';
  html += '<div class="path">' + escapeHtml(photo.path || '') + '</div>';
  html += libraryMembership(photo);
  html += '<div class="meta">' + copyMetadata(photo) + '</div>';
  if (reason) html += '<div class="reason">' + escapeHtml(reason) + '</div>';
  // Overrides the decision: this copy becomes the kept one. Not offered for a
  // copy that is missing or unreachable, which the server refuses anyway.
  if (isResolvedLoser && photo.id != null && !missing && !photo.volume_offline) {
    var busy = state.duplicateTrashActive || duplicateFileTrashIsPending(photo.id) || state.duplicateKeepPending.has(photo.id);
    html += '<button type="button" class="keep-btn" data-dup-action="keep-copy"' +
            (busy ? ' disabled' : '') + '>Keep this copy instead</button>';
  }
  if (isResolvedLoser && photo.id != null && !missing && !winnerMissingProtect) {
    var trashState = state.duplicateFileTrashState.get(photo.id);
    html += '<button type="button" class="trash-btn" data-dup-action="trash-copy"' +
            ((trashState && trashState.pending) || state.duplicateKeepPending.has(photo.id) ? ' disabled' : '') +
            '>Move file to Trash</button>';
    html += '<div class="trash-status" data-trash-status>' + escapeHtml(trashState ? trashState.message : '') + '</div>';
  } else if (isResolvedLoser && !missing && winnerMissingProtect) {
    // The kept-file is gone (or its volume is unreachable and we can't
    // tell), so this loser file may be the only remaining copy. Suppress
    // the trash button and explain why.
    var msg = winnerOfflineProtect
      ? 'Trash disabled \u2014 kept file is on an unreachable volume; reconnect it before removing copies.'
      : 'Trash disabled \u2014 kept file is missing, this may be the only copy.';
    html += '<div class="trash-status" data-trash-status>' + msg + '</div>';
  }
  html += '</div>';
  return html;
}

/** @param {number} photoId */
export async function revealDuplicatePhoto(photoId) {
  try {
    var data = await safeFetch('/api/files/reveal', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ photo_id: photoId, scope: 'duplicates' }),
    }, { toast: false });
    showRevealFeedback(data);
  } catch (caught) { const err = duplicateRequestError(caught);
    showToast('Reveal failed: ' + (err.message || 'request failed'), 'error');
  }
}

/** @param {DuplicatePhoto} photo */
export function copyMetadata(photo) {
  return [photo.rating ? photo.rating + '★' : '', photo.file_size != null ? formatBytes(photo.file_size) : '']
    .filter(Boolean).join(' · ');
}

// The results can include both exact duplicates and same-exposure groups.
// Refresh the label in place so a rating never resets the cleanup selection.
/** @param {DocumentEventMap['photo:metadatachanged']} event */
function reflectRating({detail}) {
  if (detail.field === 'rating') {
    refreshRatings(Object.fromEntries(detail.photoIds.map(id => [id, Number(detail.value)])));
  }
}

/** @param {Record<string, number>} ratings */
function refreshRatings(ratings) {
  if (!state.lastScanResult) return;
  /** @param {DuplicatePhoto} photo */
  function update(photo) {
    const rating = ratings[photo.id];
    if (rating === undefined) return;
    photo.rating = rating;
    document.querySelectorAll('.dup-card[data-photo-id="' + photo.id + '"] .meta').forEach(el => {
      el.textContent = copyMetadata(photo);
    });
  }
  for (const group of state.lastScanResult.proposals || []) {
    update(group.winner);
    group.other_kept?.forEach(update);
    group.losers.forEach(update);
  }
  for (const group of state.lastScanResult.same_shot_groups || []) group.photos.forEach(update);
}

// Delegate so restored results, fresh scans, and filter re-renders all work.
export function bindDuplicateCardContextMenu() {
  document.addEventListener('contextmenu', onDuplicateCardContextMenu);
  document.addEventListener('photo:metadatachanged', reflectRating);
  document.addEventListener('vireo:edit-history-changed', event => {
    const {result} = /** @type {CustomEvent<{result: {ratings?: Record<string, number>}}>} */ (event).detail;
    if (result.ratings) refreshRatings(result.ratings);
  });
}

/** @param {MouseEvent} e */
async function onDuplicateCardContextMenu(e) {
  if (!(e.target instanceof Element)) return;
  const card = e.target.closest(/** @type {'div'} */ (
    '#results .dup-card[data-photo-id], #sameShotResults .dup-card[data-photo-id], #sameShotCompare img[data-photo-id]'));
  if (!card) return;
  const closePreview = () => card.closest('dialog')?.close();
  var photoId = Number(card.dataset.photoId);
  if (!Number.isInteger(photoId) || photoId <= 0) return;
  e.preventDefault();
  // Duplicate scans span the catalog. Probe access for the shared editing
  // commands on demand. Reveal remains available even for copies outside
  // the Library.
  const reveal = () => revealDuplicatePhoto(photoId);
  let dismissed = false;
  openContextMenu(e, buildPhotoMenu([photoId], {reveal, closePreview, unavailableHint: 'Checking library access…'}),
    {onDismiss: () => { dismissed = true; }});
  let unavailableHint;
  try {
    await safeFetch('/api/photos/' + photoId, {}, {toast: false});
  } catch {
    unavailableHint = 'This copy could not be opened in the library editing tools';
  }
  if (dismissed) return;
  if (!card.isConnected) unavailableHint = 'This comparison has changed. Select the photo again.';
  openContextMenu(e, buildPhotoMenu([photoId], {reveal, closePreview, unavailableHint}));
}
