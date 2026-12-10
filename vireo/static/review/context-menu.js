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
  developPhotos, hasContextMenu, isTauri, openContextMenu, openInBrowse, openInEditorMenuItems, revealLabel,
  setEditNavList, speciesHighlightMenuItems, speciesRepresentativeMenuItems, submitToInat,
} from './shared.js';
import { state } from './state.js';

/* ---------- Right-click context menu ----------
 * The review grid has no multi-select — the menu always targets the single
 * card under the cursor. Rating / flag chips POST directly to the batch
 * endpoints so they don't depend on helpers that only exist on browse.html.
 */

/** @param {ReviewPrediction} pred */ function buildReviewCardContextMenu(pred) {
  var photoId = pred.photo_id;
  var predId = pred.id;
  var species = pred.group_id ? getConsensusSpecies(pred) : pred.species;
  var speciesLabel = species || 'species';
  var pending = pred.status === 'pending';

  /** @param {number} n */ var rateChip = function(n) {
    return {
      label: n === 0 ? '\u2606' : String(n),
      title: n === 0 ? 'No rating' : 'Rate ' + n,
      onClick: function() { setReviewRating(photoId, n); },
    };
  };
  /** @param {string} f @param {string} icon @param {string} title */ var flagChip = function(f, icon, title) {
    return {
      label: icon, title: title,
      onClick: function() { setReviewFlag(photoId, f); },
    };
  };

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
  items.push({ chips: [0, 1, 2, 3, 4, 5].map(rateChip) });
  items.push({ chips: [
    flagChip('flagged', '\u2691', 'Flag as pick'),
    flagChip('rejected', '\u2715', 'Reject'),
    flagChip('none', '\u25CB', 'Unflag'),
  ] });
  items.push({ separator: true });
  items.push({
    label: 'Open in Lightbox',
    onClick: function() { openReviewLightbox(photoId, pred.filename); },
  });
  items = items.concat(speciesHighlightMenuItems([photoId]));
  items = items.concat(speciesRepresentativeMenuItems([photoId]));
  items.push({
    label: revealLabel(),
    onClick: function() { revealReviewPhoto(photoId); },
  });
  items.push({
    label: 'Copy Path',
    onClick: function() { copyReviewPhotoPath(photoId); },
  });
  return items;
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

/* ---------- Burst group modal context menu ----------
 * The grm-card selector (.grm-card[data-photo-id]) does NOT collide with
 * the review grid's .card[data-pred-id] handler above — different class
 * names, different closest() matches.
 *
 * Critical: grmMovePick / grmMoveReject / grmMoveCandidate / grmRemoveFromGroup
 * all operate on the active selection. On right-click we force the clicked
 * card to be the primary selection before opening the menu. If the clicked
 * card is already part of a multi-selection, preserve that set so drag
 * alignment state and batch actions are not lost.
 */
/** @param {number} photoId @param {string} filename */ function buildBurstGroupContextMenu(photoId, filename) {
  /** @param {number} n */ var rateChip = function(n) {
    return {
      label: n === 0 ? '\u2606' : String(n),
      title: n === 0 ? 'No rating' : 'Rate ' + n,
      onClick: function() { setReviewRating(photoId, n); },
    };
  };
  /** @param {string} f @param {string} icon @param {string} title */ var flagChip = function(f, icon, title) {
    return {
      label: icon, title: title,
      onClick: function() { setReviewFlag(photoId, f); },
    };
  };
  return /** @type {ReviewMenuItem[]} */ ([
    { label: '\u2B06  Move to Picks',      onClick: function() { grmMovePick(); } },
    { label: '\u2B07  Move to Rejects',    onClick: function() { grmMoveReject(); } },
    { label: '\u2423  Move to Candidates', onClick: function() { grmMoveCandidate(); } },
    { separator: true },
    { chips: [0, 1, 2, 3, 4, 5].map(rateChip) },
    { chips: [
        flagChip('flagged', '\u2691', 'Flag as pick'),
        flagChip('rejected', '\u2715', 'Reject'),
        flagChip('none', '\u25CB', 'Unflag'),
    ] },
    { separator: true },
    { label: 'Open in Lightbox',        onClick: function() { openReviewLightbox(photoId, filename); } },
  ]).concat(
    speciesHighlightMenuItems([photoId])
  ).concat(
    speciesRepresentativeMenuItems([photoId])
  ).concat([
    { label: revealLabel(), onClick: function() { revealReviewPhoto(photoId); } },
    { label: 'Copy Path',               onClick: function() { copyReviewPhotoPath(photoId); } },
    { separator: true },
    // Send-elsewhere actions: get the photo into another tool without losing
    // burst-review state. Browse opens in a new tab so the modal and current
    // pick/reject decisions stay intact.
    { label: 'Send to iNaturalist',
      onClick: function() { submitToInat(photoId); } },
    { label: 'Edit Photo',
      onClick: function() {
        // Hand the group's ordered photo list to the editor for Prev/Next,
        // mirroring the lightbox "Edit Photo" handoff. Use the visible
        // (non-removed) items so the editor can't navigate into frames the
        // user has already removed from the group.
        setEditNavList(_grmVisibleItems().map(function(it) { return it.photo_id; }), photoId);
        // Open in a new tab in a real browser so the modal stays alive with
        // any pending pick/reject/remove decisions — navigating in place
        // would tear it down and drop that unsaved work. Tauri has no tabs
        // and ignores window.open(_, '_blank'); navigate in place there,
        // same tradeoff as Open in Browse Mode.
        var url = '/edit/' + photoId;
        if (isTauri()) {
          window.location.href = url;
        } else {
          window.open(url, '_blank', 'noopener');
        }
      } },
  ]).concat(
    openInEditorMenuItems([photoId])
  ).concat([
    { label: 'Develop in darktable',
      onClick: function() { developPhotos([photoId]); } },
    { label: 'Open in Browse Mode',
      onClick: function() { openInBrowse(photoId); } },
    { separator: true },
    { label: 'Remove from Group',       onClick: function() { grmRemoveFromGroup(); } },
  ]);
}

export function bindBurstGroupContextMenu() {
  document.addEventListener('contextmenu', function(e) {
    if (!(e.target instanceof Element)) return;
    var card = e.target.closest(/** @type {'div'} */ ('.grm-card[data-photo-id]'));
    if (!card) return;
    // Only fire when the burst modal is actually open — the handler is on
    // document and grm-cards never exist outside #grmOverlay, but belt-and-
    // suspenders against any future render path that reuses the class.
    var overlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
    if (!overlay || !overlay.classList.contains('open')) return;
    e.preventDefault();
    var photoId = parseInt(card.dataset.photoId || '', 10);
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
