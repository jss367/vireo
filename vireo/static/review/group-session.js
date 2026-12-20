// Group Review state, opening and closing the modal, and loading a burst.
// ES module.

import { grmRefreshResetAllVisibility } from './group-cards.js';
import { grmLoupeMouseMove, grmLoupeMouseUp } from './group-loupe.js';
import { grmRefreshSelectedLoupe, renderGroupModal } from './group-render.js';
import {
  GRM_CARD_W, grmResolutionIdx, grmSetLoupeZoom, grmSetThumbSize, grmUpdateResLabel, grmView,
} from './group-resolution.js';
import { resetIdentifyComparison } from './comparison.js';
import { safeFetch, showToast } from './shared.js';

/* ==================== Group Review Modal ==================== */
/** @type {ReviewGroupState} */ export var grmState = { groupId: null, model: null, items: [], picks: new Set(), rejects: new Set(), cleared: new Set(), removed: new Set(), selected: null, selectedIds: new Set(), selectionAnchor: null, upgraded: false };

/**
 * The Group Review selection the shared navbar's native menu acts on while
 * the modal is open (the getGroupModalSelection page hook).
 * @returns {number[]}
 */
export function grmNativeMenuSelection() {
  if (grmState.selectedIds && grmState.selectedIds.size) {
    return /** @type {number[]} */ (Array.from(grmState.selectedIds));
  }
  if (grmState.selected != null) return [/** @type {number} */ (grmState.selected)];
  return [];
}

/** @param {string} groupId @param {string} model */ export function openGroupReview(groupId, model) {
  if (grmState.applying) return;
  grmState = { groupId: groupId, model: model, items: [], picks: new Set(), rejects: new Set(), cleared: new Set(), removed: new Set(), selected: null, selectedIds: new Set(), selectionAnchor: null, upgraded: false };
  const field = /** @type {HTMLInputElement} */ (document.getElementById('grmSpecies'));
  field.value = '';
  field.disabled = false;
  /** @type {HTMLInputElement} */ (document.getElementById('grmPredictions')).checked = true;
  /** @type {HTMLButtonElement} */ (document.getElementById('grmApplyBtn')).disabled = true;
  /** @type {HTMLElement} */ (document.getElementById('grmCandidates')).replaceChildren();
  /** @type {HTMLElement} */ (document.getElementById('grmCount')).textContent = 'Loading…';
  grmRefreshSelectedLoupe();
  resetIdentifyComparison();
  initialDecisions = groupDecisions();
  grmView.loupeLocked = false;
  // Reset zoom state so a high zoom from a prior burst doesn't leak in. With
  // the natural-size layout, _grmZoomLevel is now a multiplier above
  // cover-fit (1 = no zoom).
  grmView.zoomLevel = 1;
  grmView.loupeZoomLevel = 1;
  grmView.offsets = {};
  grmView.dragging = null;
  grmView.loupeAlignDragging = null;
  document.removeEventListener('mousemove', grmLoupeMouseMove);
  document.removeEventListener('mouseup', grmLoupeMouseUp);
  grmView.suppressNextClick = false;
  grmView.suppressLoupeClick = false;
  grmView.loupeLastX = 50;
  grmView.loupeLastY = 50;
  grmView.loupeHovering = false;
  grmView.pendingSnap = false;
  grmView.loupeOneToOne = false;
  grmView.loupePendingOneToOne = false;
  grmRefreshResetAllVisibility();
  /** @type {HTMLElement} */ (document.getElementById('grmOverlay')).classList.add('open');
  grmSetThumbSize(GRM_CARD_W, false);
  var resSlider = /** @type {HTMLInputElement} */ (document.getElementById('grmResSlider'));
  if (resSlider) resSlider.value = String(grmResolutionIdx);
  grmSetLoupeZoom(100);
  grmUpdateResLabel();
  loadGroupData(groupId);
}

// Compare with the initial suggestions so opening the group alone never
// blocks navigation. Include the species field and removed predictions.
let initialDecisions = '';
function groupDecisions() {
  const species = /** @type {HTMLInputElement} */ (document.getElementById('grmSpecies'));
  const predictions = /** @type {HTMLInputElement} */ (document.getElementById('grmPredictions'));
  return JSON.stringify([predictions.checked, species.value.trim(), [...grmState.picks].sort(),
    [...grmState.rejects].sort(), [...grmState.cleared].sort(), [...grmState.removed].sort()]);
}

export function groupHasPendingDecisions() {
  return document.getElementById('grmOverlay')?.classList.contains('open') &&
    initialDecisions !== groupDecisions();
}

export function closeGroupReview() {
  /** @type {HTMLElement} */ (document.getElementById('grmOverlay')).classList.remove('open');
  grmView.offsets = {};
  grmView.dragging = null;
  grmView.loupeAlignDragging = null;
  document.removeEventListener('mousemove', grmLoupeMouseMove);
  document.removeEventListener('mouseup', grmLoupeMouseUp);
  grmRefreshResetAllVisibility();
}

/** @param {string} groupId */ async function loadGroupData(groupId) {
  const session = grmState;
  try {
    const items = await safeFetch('/api/predictions/group/' + encodeURIComponent(groupId), {}, { toast: false });

    if (session !== grmState || !document.getElementById('grmOverlay')?.classList.contains('open')) return;
    grmState.items = items;
    resetIdentifyComparison();

    // Auto-pick the AI best (highest quality score)
    /** @type {ReviewPrediction|null} */ var best = grmState.items.reduce(function(best, item) { return !best || (item.quality_score || 0) > (best.quality_score || 0) ? item : best; }, /** @type {ReviewPrediction|null} */ (null));
    if (best) grmState.picks.add(best.photo_id);

    // Auto-reject the lowest quality
    if (grmState.items.length > 2) {
      var sorted = grmState.items.slice().sort(function(a, b) { return (a.quality_score || 0) - (b.quality_score || 0); });
      var worstThird = Math.max(1, Math.floor(sorted.length / 3));
      for (var i = 0; i < worstThird; i++) {
        var item = sorted[i]; if (item && !grmState.picks.has(item.photo_id)) {
          grmState.rejects.add(item.photo_id);
        }
      }
    }

    // Auto-select the best photo for the loupe
    if (best) {
      grmState.selected = best.photo_id;
      grmState.selectedIds = new Set([best.photo_id]);
      grmState.selectionAnchor = best.photo_id;
      renderGroupModal();
      grmRefreshSelectedLoupe();
    } else {
      renderGroupModal();
    }
    initialDecisions = groupDecisions();
  } catch(e) {
    if (session !== grmState) return;
    /** @type {HTMLElement} */ (document.getElementById('grmCount')).textContent = 'Could not load burst';
    showToast('Could not load this burst. Close it and try again.', 'error');
  }
}
