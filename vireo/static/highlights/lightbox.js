// The lightbox: advancing after a reject, the reject undo bar, and the
// highlight controls shown beside the open photo.
// ES module.

import {
  closeLightbox, escapeAttr, lightboxPhotoList, lightboxRequestedPhotoId, OFFLINE_MESSAGE, openLightbox, safeFetch,
  showToast,
} from './shared.js';
import { bestPhotoLabel } from './scope.js';
import { loadHighlights } from './loading.js';
import { findHighlightPhoto } from './ordering.js';
import { addSpeciesHighlight, confirmPhotoIds, makeTopHighlight, moveSpeciesHighlight, photoCurrentLabel, photoSpeciesName, removeSpeciesHighlight, showSpeciesModal } from './species.js';
import { state } from './state.js';

/** @param {number} photoId */
export function lightboxIsOpenOnPhoto(photoId) {
  var overlay = /** @type {HTMLElement} */ (document.getElementById('lightboxOverlay'));
  return !!(
    overlay &&
    overlay.classList.contains('active') &&
    lightboxRequestedPhotoId() === photoId
  );
}

/** @param {number} photoId */
export function advanceHighlightLightboxAfterReject(photoId) {
  if (!lightboxIsOpenOnPhoto(photoId)) return;
  var photoList = lightboxPhotoList();
  if (!Array.isArray(photoList) || !photoList.length) return;

  var idx = photoList.findIndex(function(p) { return p.id === photoId; });
  if (idx < 0) return;
  var nextList = photoList.filter(function(p) {
    return p.id !== photoId && p.flag !== 'rejected';
  });
  if (!nextList.length) {
    closeLightbox();
    return;
  }
  var nextIdx = Math.min(idx, nextList.length - 1);
  var next = /** @type {HighlightsLightboxPhoto} */ (nextList[nextIdx]);
  openLightbox(next.id, next.filename || '', nextList);
}

/** @param {HighlightsLightboxPhoto} photo @param {string | undefined} previousFlag */
export function showHighlightUndo(photo, previousFlag) {
  var undo = state.lastHighlightReject = {
    photoId: photo.id,
    filename: photo.filename || 'photo',
    previousFlag: previousFlag || 'none',
  };
  var bar = /** @type {HTMLElement} */ (document.getElementById('highlightUndo'));
  var text = /** @type {HTMLElement} */ (document.getElementById('highlightUndoText'));
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('highlightUndoBtn'));
  if (!bar || !text || !btn) return;
  text.textContent = 'Rejected ' + undo.filename + '.';
  btn.disabled = false;
  bar.classList.add('open');
}

export function hideHighlightUndo() {
  state.lastHighlightReject = null;
  var bar = /** @type {HTMLElement} */ (document.getElementById('highlightUndo'));
  if (bar) bar.classList.remove('open');
}

export async function undoLastHighlightReject() {
  if (!state.lastHighlightReject) return;
  var undo = state.lastHighlightReject;
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('highlightUndoBtn'));
  if (btn) btn.disabled = true;
  try {
    await safeFetch('/api/photos/' + undo.photoId + '/flag', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ flag: undo.previousFlag }),
    });
    state.rejectedFromGrid.delete(undo.photoId);
    delete state.rejectedAtLoadSeq[undo.photoId];
    hideHighlightUndo();
    await loadHighlights();
    updateHighlightsLightboxControls(state.activeLightboxPhotoId);
    if (typeof showToast === 'function') showToast('Reject undone', 'success');
  } finally {
    if (btn) btn.disabled = false;
  }
}

export function ensureHighlightsLightboxPanel() {
  var actions = /** @type {HTMLElement} */ (document.getElementById('lightboxCuration'));
  if (!actions) return null;
  var panel = /** @type {HTMLElement} */ (document.getElementById('highlightLightboxPanel'));
  if (!panel) {
    panel = document.createElement('div');
    panel.id = 'highlightLightboxPanel';
    panel.className = 'highlight-lb-panel';
    actions.insertBefore(panel, actions.firstChild);
  }
  return panel;
}

/** @param {number | null | undefined} photoId */
export function updateHighlightsLightboxControls(photoId) {
  var panel = ensureHighlightsLightboxPanel();
  if (!panel) return;
  // The shared lifelist panel's "Make best of all time" posts without a folder
  // scope; on Highlights that would quietly override the folder-scoped choice
  // this page's own panel records, so hide the duplicate here.
  var sharedLifeList = document.getElementById('lifeListLightboxPanel');
  if (sharedLifeList) sharedLifeList.style.display = 'none';
  var photo = findHighlightPhoto(photoId);
  if (!photo && !state.lastHighlightReject) {
    panel.style.display = 'none';
    panel.innerHTML = '';
    return;
  }
  panel.style.display = '';
  var html = photo
    ? '<span>' + escapeAttr(photoCurrentLabel(photo)) + '</span>'
    : '<span>Highlight photo removed</span>';
  if (photo) {
    var highlightSpecies = photoSpeciesName(photo);
    // A photo whose folder is not reachable cannot be newly chosen or
    // relabeled. One that is a highlight already keeps its place in the order.
    var offline = !!photo.offline;
    if (offline) {
      html += '<span>' + escapeAttr(OFFLINE_MESSAGE + '. Reconnect its drive to change this photo.') + '</span>';
    }
    if (highlightSpecies && (photo.is_highlighted || !offline)) {
      if (photo.is_highlighted) {
        html += '<button class="primary" data-lb-action="remove-highlight">Highlighted</button>';
        html += '<button data-lb-action="highlight-up">Move Up</button>';
        html += '<button data-lb-action="highlight-down">Move Down</button>';
      } else {
        html += '<button data-lb-action="add-highlight">Add to Highlights</button>';
      }
      // Leads this row already: the button still works, and settles a tie
      // with the row's other highlights in this photo's favor.
      var isTop = photo.is_highlighted && photo.highlight_rank === 1;
      html += '<button data-lb-action="make-top-highlight"' + (isTop ? ' class="primary"' : '') + '>'
        + escapeAttr(bestPhotoLabel(!isTop)) + '</button>';
    }
    if (photo.is_confirmable_prediction && !offline) {
      html += '<button class="primary" data-lb-action="confirm">Confirm</button>';
    }
    if (!offline) {
      html += '<button data-lb-action="change">' + (photo.is_confirmable_prediction || photo.has_accepted_species ? 'Change' : 'Set species') + '</button>';
    }
  }
  if (state.lastHighlightReject) {
    html += '<button class="primary" data-lb-action="undo-reject">Undo Reject</button>';
  }
  panel.innerHTML = html;
  panel.querySelectorAll('button').forEach(function(btn) {
    btn.addEventListener('click', function(event) {
      event.stopPropagation();
      var action = btn.getAttribute('data-lb-action');
      if (action === 'undo-reject') {
        undoLastHighlightReject();
      } else if (!photo) {
        return;
      } else if (action === 'confirm') {
        confirmPhotoIds([photo.id], photo.bucket_species || photoSpeciesName(photo), btn);
      } else if (action === 'add-highlight') {
        addSpeciesHighlight(photoSpeciesName(photo), photo.id, btn);
      } else if (action === 'remove-highlight') {
        removeSpeciesHighlight(photoSpeciesName(photo), photo.id, btn);
      } else if (action === 'highlight-up') {
        moveSpeciesHighlight(photoSpeciesName(photo), photo.id, 'up', btn);
      } else if (action === 'highlight-down') {
        moveSpeciesHighlight(photoSpeciesName(photo), photo.id, 'down', btn);
      } else if (action === 'make-top-highlight') {
        makeTopHighlight(photoSpeciesName(photo), photo.id, btn);
      } else {
        var modalTitle = (photo.is_confirmable_prediction || photo.has_accepted_species)
          ? 'Change species'
          : 'Set species';
        showSpeciesModal(
          modalTitle, photo.filename || '', [photo.id], photoSpeciesName(photo),
          photo.bucket_species || null
        );
      }
    });
  });
}
