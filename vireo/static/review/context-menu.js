// Right-click menus for review cards and Group Review cards.
// ES module.

import { acceptPrediction, rejectPrediction } from './decisions.js';
import { getConsensusSpecies } from './grid.js';
import { grmMoveCandidate, grmMovePick, grmMoveReject, grmRemoveFromGroup } from './group-changes.js';
import { _grmVisibleItems, renderGroupModal } from './group-render.js';
import { grmState } from './group-session.js';
import {
  copyReviewPhotoPath, openReviewLightbox, revealReviewPhoto, setReviewFlag, setReviewRating,
} from './photo-actions.js';
import {
  buildPhotoMenu, developPhotos, hasContextMenu, openContextMenu, openInEditorMenuItems,
  speciesHighlightMenuItems, speciesRepresentativeMenuItems,
} from './shared.js';
import { state } from './state.js';

// Prediction cards act on the clicked photo. In Group Review the Move
// commands operate on the selection, while photo commands keep that target.
/** @param {number} id @param {string} filename @param {(() => number[])=} editList */
function reviewPhotoItems(id, filename, editList) {
  return buildPhotoMenu([id], {
    editList,
    lightbox: () => openReviewLightbox(id, filename),
    reveal: () => revealReviewPhoto(id),
    copy: () => copyReviewPhotoPath(id),
    rate: value => setReviewRating(id, value),
    flag: value => setReviewFlag(id, value),
  }).concat(speciesHighlightMenuItems([id]), speciesRepresentativeMenuItems([id]));
}

/** @param {ReviewPrediction} pred */ function buildReviewCardContextMenu(pred) {
  var photoId = pred.photo_id;
  var predId = pred.id;
  var species = pred.group_id ? getConsensusSpecies(pred) : pred.species;
  var speciesLabel = species || 'species';
  var pending = pred.status === 'pending';

  /** @type {ReviewMenuItem[]} */ var items = [];
  items.push({
    label: 'Accept as "' + speciesLabel + '"',
    disabled: !pending,
    disabledHint: pending ? undefined : 'Already resolved',
    onClick: function() { acceptPrediction(predId); },
  });
  items.push({
    label: 'Not "' + speciesLabel + '"',
    disabled: !pending,
    disabledHint: pending ? undefined : 'Already resolved',
    onClick: function() { rejectPrediction(predId); },
  });
  items.push({ separator: true });
  return items.concat(reviewPhotoItems(photoId, pred.filename));
}

export function bindReviewCardContextMenu() {
  document.addEventListener('contextmenu', function(e) {
    if (!(e.target instanceof Element)) return;
    var card = e.target.closest(/** @type {'div'} */ ('.card[data-pred-id]'));
    if (!card) return;
    // Only hijack contextmenu for cards that live inside the review grid —
    // the burst-group modal and other surfaces handle their own menus.
    var grid = /** @type {HTMLElement} */ (document.getElementById('grid'));
    if (!grid || !grid.contains(card)) return;
    e.preventDefault();
    var predId = parseInt(card.dataset.predId || '', 10);
    var pred = state.predictions.find(function(p) { return p.id === predId; });
    if (!pred) return;
    if (!hasContextMenu()) return;
    openContextMenu(e, buildReviewCardContextMenu(pred));
  });
}

// Keep group navigation available in the editor and retain the open
// review in a browser tab when possible.
/** @param {number} photoId @param {string} filename */
function buildBurstGroupContextMenu(photoId, filename) {
  const editList = () => _grmVisibleItems().map(it => it.photo_id);
  /** @type {ReviewMenuItem[]} */
  const moves = [
    {label: '⬆  Move to Picks', onClick: grmMovePick},
    {label: '⬇  Move to Rejects', onClick: grmMoveReject},
    {label: '␣  Move to Candidates', onClick: grmMoveCandidate},
    {separator: true},
  ];
  return moves.concat(reviewPhotoItems(photoId, filename, editList), openInEditorMenuItems([photoId]), [
    {label: 'Develop in darktable', onClick: () => developPhotos([photoId])},
    {separator: true},
    {label: 'Remove from Group', onClick: grmRemoveFromGroup},
  ]);
}

export function bindBurstGroupContextMenu() {
  document.addEventListener('contextmenu', function(e) {
    if (!(e.target instanceof Element)) return;
    var card = e.target.closest(/** @type {'div'} */ ('.grm-card[data-photo-id]'));
    const loupe = e.target.closest('#grmLoupeImg, #grmLoupePhoto');
    if (!card && !loupe) return;
    // Only fire when the burst modal is actually open — the handler is on
    // document and grm-cards never exist outside #grmOverlay, but belt-and-
    // suspenders against any future render path that reuses the class.
    var overlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
    if (!overlay || !overlay.classList.contains('open')) return;
    e.preventDefault();
    var photoId = Number(card ? card.dataset.photoId : grmState.selected);
    if (!photoId) return;
    var item = grmState.items.find(function(it) { return it.photo_id === photoId; });
    var filename = item ? item.filename : '';
    // Force-select the right-clicked card so move/remove actions target it.
    grmState.selected = photoId;
    if (!grmState.selectedIds) grmState.selectedIds = new Set();
    if (!grmState.selectedIds.has(photoId)) {
      grmState.selectedIds = new Set([photoId]);
    }
    grmState.selectionAnchor = photoId;
    renderGroupModal();
    if (!hasContextMenu()) return;
    openContextMenu(e, buildBurstGroupContextMenu(photoId, filename));
  });
}
