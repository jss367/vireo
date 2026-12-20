// Photo context menu construction and event routing.
// ES module.

import { openAnalysisRetry } from './analysis-retry.js';
import { setPipelineReviewFlag } from './flags.js';
import {
  _grmActionTargetIds, grmMoveCandidate, grmMovePick, grmMoveReject, grmRemoveFromGroup,
} from './group-changes.js';
import { grmRefreshSelectedLoupe } from './group-render.js';
import { grmState, grmSyncSelectionClasses } from './group-session.js';
import { openPipelineLightbox } from './lightbox-integration.js';
import { addToCollection, batchAddKeyword, pipelineReviewUniquePhotoIds } from './organization.js';
import {
  copyPhotoPaths, openPipelinePhotoEditor, revealPhoto, setPipelineReviewRating,
} from './photo-actions.js';
import { isScopedReviewView, photoIdsInReviewScope, scopedViewEditHint } from './scope.js';
import {
  buildPhotoMenu, canDevelopPhotos, developPhotos, hasContextMenu, nativeMenuPhotoIdsOverride,
  openContextMenu, openInBrowse, openInEditorMenuItems, setNativeMenuPhotoIdsOverride,
  speciesHighlightMenuItems, speciesRepresentativeMenuItems,
} from './shared.js';
import { state } from './state.js';

// A right-click sets pipelineReviewContextPhotoIds, and the shared native
// Photo menu resolves it through getActiveSelection() for keyboard-driven
// actions. If the user dismisses the menu and switches to a Folder/Collection
// scope that no longer contains that photo, filter mode stays writable, and
// the next action would silently edit a hidden out-of-scope photo. Scope
// changes clear the stale selection so the next action starts from a known
// in-scope target.
export function clearPipelineReviewContextSelection() {
  state.pipelineReviewContextPhotoIds = [];
  if (nativeMenuPhotoIdsOverride()) {
    setNativeMenuPhotoIdsOverride(null);
  }
}

// A membership refresh under a smart-collection scope can drop the
// right-clicked photo (e.g. a rating edit pushes it above the collection's
// rating cap). Drop remembered ids the scope guard no longer allows; keep the
// still-in-scope ones so a multi-photo override keeps the parts that are
// still visible. getActiveSelection() filters on read as well; this keeps the
// stored state honest for anything that inspects it directly.
export function filterPipelineReviewContextSelectionToScope() {
  if (state.pipelineReviewContextPhotoIds && state.pipelineReviewContextPhotoIds.length) {
    state.pipelineReviewContextPhotoIds = photoIdsInReviewScope(state.pipelineReviewContextPhotoIds);
  }
  var override = nativeMenuPhotoIdsOverride();
  if (override && override.length) {
    var filteredOverride = photoIdsInReviewScope(override);
    if (filteredOverride.length !== override.length) {
      setNativeMenuPhotoIdsOverride(filteredOverride.length
        ? filteredOverride
        : null);
    }
  }
}

/** @param {number[]} ids @param {string | undefined} disabledHint @returns {ReviewMenuItem} */
function analysisRetryMenuItem(ids, disabledHint) {
  return {label: 'Analysis details and retry…', title: disabledHint,
    onClick: function() { openAnalysisRetry(ids); }};
}

/** @param {number[]} photoIds @param {number} clickedPhotoId @param {boolean} inGroupReview */
export function buildPipelinePhotoContextMenu(photoIds, clickedPhotoId, inGroupReview) {
  // Scope guard: the menu's actions close over these ids, so drop any the
  // Folder/Collection scope hides (Group Review members stay allowed).
  photoIds = photoIdsInReviewScope(pipelineReviewUniquePhotoIds(photoIds));
  if (!photoIds.includes(clickedPhotoId)) return [];
  const scopedWriteHint = isScopedReviewView() ? scopedViewEditHint() : undefined;
  /** @type {ReviewMenuItem[]} */ var items = [];
  if (inGroupReview) {
    items = items.concat([
      {label: '\u2B06  Move to Picks', onClick: function() { grmMovePick(photoIds); }},
      {label: '\u2423  Move to Candidates', onClick: function() { grmMoveCandidate(photoIds); }},
      {label: '\u2B07  Move to Rejects', onClick: function() { grmMoveReject(photoIds); }},
      {separator: true},
    ]);
  }
  items = items.concat(buildPhotoMenu(photoIds, {
    readOnlyHint: scopedWriteHint,
    rate: value => setPipelineReviewRating(photoIds, value),
    stagesFlags: inGroupReview,
    flag: flag => {
      if (!inGroupReview) photoIds.forEach(id => setPipelineReviewFlag(id, flag));
      else if (flag === 'flagged') grmMovePick(photoIds);
      else if (flag === 'rejected') grmMoveReject(photoIds);
      else grmMoveCandidate(photoIds);
    },
    keyword: () => batchAddKeyword(photoIds),
    collection: () => addToCollection(photoIds),
    lightbox: () => openPipelineLightbox(clickedPhotoId),
    edit: () => openPipelinePhotoEditor(clickedPhotoId),
    reveal: () => revealPhoto(clickedPhotoId),
    copy: () => copyPhotoPaths(photoIds),
  }));
  items.push({separator: true}, analysisRetryMenuItem(photoIds, scopedWriteHint));
  if (!scopedWriteHint) {
    items = items.concat(speciesHighlightMenuItems(photoIds), speciesRepresentativeMenuItems(photoIds));
  }
  items = items.concat(openInEditorMenuItems(photoIds));
  if (canDevelopPhotos()) {
    items.push({label: 'Develop in darktable', disabled: !!scopedWriteHint,
      disabledHint: scopedWriteHint,
      onClick: function() { developPhotos(photoIds); }});
  }
  if (inGroupReview && grmState && grmState.allowRemove !== false) {
    items.push({separator: true});
    items.push({label: 'Remove from Group', onClick: function() { grmRemoveFromGroup(photoIds); }});
  }
  return items;
}

/** @param {MouseEvent} e */
function pipelineContextPhotoIdFromEvent(e) {
  var card = /** @type {HTMLElement} */ (e.target).closest('.photo-card[data-photo-id], .grm-card[data-photo-id]');
  if (card) {
    var cardPid = parseInt(card.getAttribute('data-photo-id') || '', 10);
    if (cardPid) {
      return {
        photoId: cardPid,
        card: card,
      };
    }
  }

  // The burst-review loupe is an image too, but it is not nested in a
  // data-photo-id card. Resolve it through the modal's current selection so
  // the same context menu actions work on the large preview.
  var loupe = /** @type {HTMLElement} */ (e.target).closest('#grmLoupeImg, #grmLoupePhoto');
  var overlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
  if (
    loupe &&
    overlay &&
    overlay.classList.contains('open') &&
    grmState &&
    grmState.selected
  ) {
    return {
      photoId: Number(grmState.selected),
      card: null,
    };
  }

  return null;
}

export function bindPipelineReviewContextMenu() {
    /* --- Right-click menu ---
     * Catches contextmenu on photo cards (main grid), grm-cards (group review
     * modal), and the group-review loupe preview. Browse opens in a new tab
     * (browser) or navigates in place (Tauri app window) via openInBrowse, so the
     * user reaches the photo either way. */
    document.addEventListener('contextmenu', function(e) {
      var target = pipelineContextPhotoIdFromEvent(e);
      if (!target) return;
      var pid = target.photoId;
      var card = target.card;
      e.preventDefault();
      var inGroupReview = !!(card && card.classList.contains('grm-card')) ||
        !!/** @type {HTMLElement} */ (e.target).closest('#grmLoupeImg, #grmLoupePhoto');
      if (inGroupReview && grmState) {
        var prevSelected = grmState.selected;
        grmState.selected = pid;
        if (!grmState.selectedIds) grmState.selectedIds = new Set();
        if (!grmState.selectedIds.has(pid)) {
          grmState.selectedIds = new Set([pid]);
        }
        grmState.selectionAnchor = pid;
        grmSyncSelectionClasses();
        // Keep the right-hand loupe in sync with the newly selected card so it
        // doesn't stay on the previous photo if the user dismisses the menu.
        if (prevSelected !== pid) {
          grmRefreshSelectedLoupe();
        }
      }
      var ids = inGroupReview ? _grmActionTargetIds() : [pid];
      state.pipelineReviewContextPhotoIds = pipelineReviewUniquePhotoIds(ids);
      if (hasContextMenu()) {
        openContextMenu(e, buildPipelinePhotoContextMenu(ids, pid, inGroupReview));
      } else {
        openInBrowse(pid);
      }
    });
}
