// Page startup: the module the template loads. Registers the page hooks, binds
// the template's data-review-on controls, then runs the page's load-time work
// in order: the identity panel's and the boxes button's DOMContentLoaded
// handlers, the shortcut config fetch, the bootstrap requests and filter bar,
// the edit-history listener, and each listener.
// ES module.

import { loadCollectionFilter, switchCollection } from './collections.js';
import { bindBurstGroupContextMenu, bindReviewCardContextMenu } from './context-menu.js';
import { changeSort, setMinConfidence, switchModel, updateThumbSize } from './controls.js';
import { acceptAllPending, acceptPrediction, rejectPrediction, visiblePendingCards } from './decisions.js';
import { applyReviewQueryParams, isWholeLibraryLink } from './deep-links.js';
import {
  _syncReviewDetectionBoxesBtn, bindReviewDetectionBoxRenderSync, toggleReviewDetectionBoxes,
} from './detection-boxes.js';
import { bindReviewRenderedMarkup } from './events.js';
import { bindReviewEvidence } from './evidence.js';
import { bindReviewGridClicks, bindReviewGridMore } from './grid.js';
import { grmCalculateBoxSharpness, grmResetAllOffsets } from './group-cards.js';
import {
  bindBurstGroupKeyboard, grmApply, grmRemoveFromGroup, grmUpdateApplyLabel,
} from './group-changes.js';
import {
  grmLoupeMouseDown, grmLoupeMove, grmLoupeReset, grmLoupeToggleLock, grmLoupeZoom,
  grmUpdateSelectedEyeCrosshair,
} from './group-loupe.js';
import { bindIdentifyComparison } from './comparison.js';
import { grmLoupeImgLoaded, grmSetLoupeZoom, grmSetResolution } from './group-resolution.js';
import { closeGroupReview, grmNativeMenuSelection, groupHasPendingDecisions } from './group-session.js';
import { bindIdentityAlternatives } from './identity-alternatives.js';
import { bindReviewKeyboard, setReviewShortcuts } from './keyboard.js';
import { loadPredictions, reviewLoadStatus } from './loading.js';
import {
  bindReviewLifeListEvents, revealReviewPhoto, reviewErrorMessage, setReviewRating,
} from './photo-actions.js';
import {
  initializeReviewQueue, reviewQueue, reviewQueueSelectCollection, rqRestoreFilters,
} from './queue-state.js';
import { bindReviewQueue, flagReviewPhoto, queuePhotoMenuOptions } from './queue.js';
import {
  VireoFilter, VireoViewPreferences, formatShortcut, publishKeyboardShortcuts, registerPageHooks, reviewShortcutDefaults, safeFetch,
  showToast,
} from './shared.js';
import { state } from './state.js';
import { bindReviewToolReorder } from './tool-reorder.js';

/**
 * The template's controls name their handlers in `data-review-on="event:name"`
 * instead of inline on*= attributes; an unknown name throws so a typo fails
 * loudly. A handler that reads its control's value gets the element.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
var REVIEW_HANDLERS = {
  switchCollection: function(_event, el) { return switchCollection(/** @type {HTMLSelectElement} */ (el).value); },
  switchModel: function(_event, el) { switchModel(/** @type {HTMLSelectElement} */ (el).value); },
  changeSort: function(_event, el) { changeSort(/** @type {HTMLSelectElement} */ (el).value); },
  acceptAllPending: function() { return acceptAllPending(); },
  toggleDetectionBoxes: function() { toggleReviewDetectionBoxes(); },
  updateThumbSize: function(_event, el) { updateThumbSize(/** @type {HTMLInputElement} */ (el).value); },
  setMinConfidence: function(_event, el) {
    var value = /** @type {HTMLInputElement} */ (el).value;
    /** @type {HTMLElement} */ (document.getElementById('confFilterVal')).textContent = value + '%';
    setMinConfidence(Number(value) / 100);
  },
  closeGroupReview: function() { closeGroupReview(); },
  loupeMouseDown: function(event) { grmLoupeMouseDown(/** @type {MouseEvent} */ (event)); },
  loupeMove: function(event) { grmLoupeMove(/** @type {MouseEvent} */ (event)); },
  loupeReset: function() { grmLoupeReset(); },
  loupeToggleLock: function(event) { grmLoupeToggleLock(/** @type {MouseEvent} */ (event)); },
  loupeZoom: function(event) { grmLoupeZoom(/** @type {WheelEvent} */ (event)); },
  loupeImageLoaded: function() { grmLoupeImgLoaded(); },
  resetAllOffsets: function() { grmResetAllOffsets(); },
  calculateBoxSharpness: function() { return grmCalculateBoxSharpness(); },
  updateApplyLabel: function() { grmUpdateApplyLabel(); },
  removeFromGroup: function() { grmRemoveFromGroup(); },
  setGroupResolution: function(_event, el) { grmSetResolution(/** @type {HTMLInputElement} */ (el).value); },
  setLoupeZoom: function(_event, el) { grmSetLoupeZoom(/** @type {HTMLInputElement} */ (el).value); },
  applyGroup: function() { return grmApply(); },
};

function bindReviewMarkup() {
  document.querySelectorAll('[data-review-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.reviewOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = REVIEW_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Identify handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

// The shared navbar's native menu and the lightbox call these through
// Vireo.pageHook (see vireo-page-hooks.js).
registerPageHooks({
  getGroupModalSelection: grmNativeMenuSelection,
  getPhotoMenuOptions: queuePhotoMenuOptions,
  getLightboxBrowseDisabledHint: (_id, inPlace) => inPlace && groupHasPendingDecisions()
    ? 'Apply or close Group Review before leaving this page' : null,
  getPredictions: function() {
    return state.mode === 'review' && !state.predictionsReloading ? visiblePendingCards() : [];
  },
  setReviewRating: setReviewRating,
  setReviewFlag: flagReviewPhoto,
  revealReviewPhoto: revealReviewPhoto,
  acceptPrediction: acceptPrediction,
  rejectPrediction: rejectPrediction,
  acceptAllPending: function() {
    if (state.mode === 'review') return acceptAllPending();
  },
});

// The sort select and the photo size slider also get a view-preference
// listener from the bootstrap below; binding here keeps the page's handler
// ahead of it.
bindReviewMarkup();

bindIdentityAlternatives();
document.addEventListener('DOMContentLoaded', _syncReviewDetectionBoxesBtn);

(async function() {
  const shortcuts = {...reviewShortcutDefaults};
  try {
    /** @type {{keyboard_shortcuts?:Record<string,{accept:string;reject:string;skip_pending:string}>}} */ var cfg = await safeFetch('/api/config', {}, { toast: false });
    Object.assign(shortcuts, cfg.keyboard_shortcuts?.review);
    setReviewShortcuts(shortcuts);
    publishKeyboardShortcuts(cfg.keyboard_shortcuts || {});
    var el = /** @type {HTMLElement} */ (document.getElementById('kbdHintReview'));
    if (el) el.textContent = 'Keyboard: ' + formatShortcut(shortcuts.accept) + ' = accept, ' + formatShortcut(shortcuts.reject) + ' = reject prediction, ' + formatShortcut(shortcuts.skip_pending) + ' = skip for now';
  } catch(e) {
    setReviewShortcuts(reviewShortcutDefaults);
  }
})();

/* ---------- Bootstrap ---------- */
async function initializeReviewPage() {
  // The queue, the collection list and the saved filters load before the
  // predictions do; the line covers that wait too.
  reviewLoadStatus().start('Loading photos…');
  VireoViewPreferences.restoreAll(/** @type {HTMLElement} */ (document.getElementById('reviewBar')));
  state.currentSort = /** @type {HTMLSelectElement} */ (document.getElementById('sortSelect')).value;
  updateThumbSize(/** @type {HTMLInputElement} */ (document.getElementById('thumbSizeSlider')).value);
  applyReviewQueryParams();
  await initializeReviewQueue();
  applyReviewQueryParams();
  await loadCollectionFilter();
  reviewQueueSelectCollection();
  await VireoFilter.init({
    page: 'review',
    root: /** @type {HTMLElement} */ (document.getElementById('vireoFilterBar')),
    scopeLabel: 'Identify · Predictions',
    onChange: loadPredictions,
    // Review keeps its collection scope outside the filter tree and passes
    // it separately as ``collection_id`` on /api/predictions. The Misses
    // handoff payload only serializes ``state.root``/``state.visual``, so
    // without exposing this scope the handoff menu would offer Misses under
    // a Review-collection view and land on workspace-wide misses matching
    // the chip — with bulk reject/recompute enabled against photos
    // outside the source collection.
    getScope: function() {
      if (state.currentCollection === 'all') {
        return { folder_id: null, collection_id: null };
      }
      var collId = parseInt(state.currentCollection, 10);
      return {
        folder_id: null,
        collection_id: isNaN(collId) ? null : collId,
      };
    },
  }).catch(function(error) {
    throw new Error('Could not restore Identify filters: ' + reviewErrorMessage(error, 'Reload to retry.'));
  });
  if (isWholeLibraryLink() && (VireoFilter.hasFilters() || VireoFilter.getVisual())) {
    // Filters persisted from an earlier visit would silently narrow the
    // whole-library review the Library just opened.
    VireoFilter.clearAll(true);
  }
  rqRestoreFilters();
  await switchCollection(state.currentCollection);
  bindReviewQueue();
  bindReviewToolReorder();
}
initializeReviewPage().catch(function(error) {
  var message = 'Could not initialize Identify: ' + reviewErrorMessage(error, 'Reload to retry.');
  showToast(message, 'error');
  reviewLoadStatus().fail(message, {
    retry: function() { window.location.reload(); },
    retryLabel: 'Reload',
  });
});

// Undo/redo lives in the shared navbar. The database changes there, but this
// page otherwise keeps rendering the status snapshot fetched on initial load.
// Refetch after a history change so cards, tabs, and counts match the database.
// Route through ``switchCollection`` (not ``loadPredictions`` directly) so the
// active collection's ``collectionPhotoIds`` snapshot is refreshed too — an
// undo can move a photo into a rating- or keyword-based collection, and
// ``loadPredictions`` would otherwise intersect the fresh server response with
// the stale set and drop the newly matching card.
document.addEventListener('vireo:edit-history-changed', function() {
  reviewQueue.current = null;
  ++reviewQueue.sequence;
  switchCollection(state.currentCollection);
});

bindReviewDetectionBoxRenderSync();
// A card's decision buttons are heard before the grid's other click listeners.
bindReviewRenderedMarkup();
bindReviewGridClicks();
bindReviewGridMore();
bindReviewEvidence();
bindReviewKeyboard();
bindReviewCardContextMenu();
bindIdentifyComparison();
bindBurstGroupContextMenu();
window.addEventListener('resize', grmUpdateSelectedEyeCrosshair);
bindBurstGroupKeyboard();
bindReviewLifeListEvents();
