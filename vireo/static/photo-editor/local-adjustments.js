// Subject/background adjustments, the mask snapshot, and the mask overlay.
// ES module.

import { cancelPointColorPicker, opticsOnly } from './color.js';
import { markChanged } from './crop.js';
import { cancelMaskBrush, maskBrush } from './mask-brush.js';
import { lensProfileSourcePending } from './optics.js';
import { editorPreviewSession, previewRenderSize, scheduleMaskOverlayRefresh } from './preview.js';
import { syncRangeControls, syncRangeOverlayButton } from './range-masks.js';
import { previewRecipeFor } from './recipe.js';
import { renderHistoryControls, safeFetch, showToast } from './shared.js';
import { editorErrorMessage, setButtonActive, state } from './state.js';
import { editorPreviewAppliesCrop } from './zoom.js';

// --- Local (mask-weighted) adjustments --------------------------------------
// Subject/Background deltas driven by the photo's SAM mask, frozen into an
// edit-mask snapshot on first touch so saved renders never shift under a
// regenerated mask. See docs/plans/2026-07-03-local-adjustments-design.md.

/** @type {('subject'|'background')[]} */ var LOCAL_REGIONS = ['subject', 'background'];
/** @type {[string,string,number,number,number,boolean][]} */ var LOCAL_CONTROL_DEFS = [
  ['exposure', 'Exposure', -5, 5, 0.1, true],
  ['shadows', 'Shadows', -100, 100, 1, false],
  ['highlights', 'Highlights', -100, 100, 1, false],
  ['saturation', 'Saturation', -100, 100, 1, false],
  ['sharpen', 'Sharpen', -100, 100, 1, false],
  ['noise_reduction', 'Denoise', -100, 100, 1, false],
];

export function buildLocalControls() {
  LOCAL_REGIONS.forEach(function(region) {
    const host = /** @type {HTMLElement} */ (document.getElementById(region + 'LocalControls'));
    if (!host || host.childElementCount) return;
    LOCAL_CONTROL_DEFS.forEach(function(def) {
      var key = def[0];
      var id = 'local_' + region + '_' + key;
      var row = document.createElement('div');
      row.className = 'control-row';
      row.innerHTML =
        '<label for="' + id + 'Range">' + def[1] + '</label>' +
        '<input id="' + id + 'Range" type="range" min="' + def[2] +
        '" max="' + def[3] + '" step="' + def[4] + '" value="0">' +
        '<span class="control-value" id="' + id + 'Value">' +
        (def[5] ? '0.0' : '0') + '</span>';
      host.appendChild(row);
      row.querySelector('input')?.addEventListener('input', function() {
        setLocalAdjustment(region, key, this.value, def[5]);
      });
    });
  });
}

/** @param {EditorRecipe} recipe */ function localRegionValues(recipe) {
  /** @type {EditorLocalDraft} */ var out = {subject: {}, background: {}, feather: 0, backgroundDenoise: 0};
  var local = recipe.local;
  (local?.regions || []).forEach(function(entry) {
    if (out[entry.region]) {
      out[entry.region] = Object.assign({}, entry.adjustments || {});
    }
  });
  out.feather = Number((local?.mask || {}).feather || 0);
  out.backgroundDenoise = Number(local?.background_denoise || 0);
  return out;
}

/** @param {EditorRangeMask[]=} ranges */
export function rebuildLocalSection(ranges = state.recipe.local?.ranges || []) {
  var draft = state.localDraft;
  /** @type {EditorLocalRegion[]} */ var regions = [];
  LOCAL_REGIONS.forEach(function(region) {
    /** @type {Record<string,number>} */ var adj = {};
    // Keep API-authored controls that have no base-region slider.
    for (const key of ['contrast', 'sharpen_radius']) {
      const value = draft[region][key];
      if (value) adj[key] = value;
    }
    LOCAL_CONTROL_DEFS.forEach(function(def) {
      var v = Number(draft[region][def[0]] || 0);
      if (Math.abs(v) > 0.000001) adj[def[0]] = v;
    });
    if (Object.keys(adj).length) regions.push({region: region, adjustments: adj});
  });
  // Mirror normalize_recipe's canonical region order so the dirty-state
  // comparison stays stable against the server's saved form.
  regions.sort(function(a, b) { return a.region < b.region ? -1 : 1; });
  if (!ranges.length && !regions.length && !draft.backgroundDenoise && !(state.localMask && state.localMask.corrected)) {
    delete state.recipe.local;
    // No adjustment retains this snapshot. Preview and the next adjustment
    // must both use the current active generation, including after zeroing
    // the last region while a snapshot request is still in flight.
    state.localMask = null;
    state.localMaskPromise = null;
    state.localMaskUpdateSeq++;
    return;
  }
  if (!state.localMask) {
    delete state.recipe.local;
    return;
  }
  /** @type {EditorMask} */ var mask = {
    ref: state.localMask.ref,
    source_digest: state.localMask.source_digest,
  };
  if (state.localMask.corrected) mask.corrected = true;
  if (Math.abs(Number(draft.feather || 0)) > 0.000001) {
    mask.feather = Number(draft.feather);
  }
  state.recipe.local = {mask: mask, regions: regions};
  if (ranges.length) state.recipe.local.ranges = ranges;
  if (draft.backgroundDenoise) state.recipe.local.background_denoise = draft.backgroundDenoise;
}

export function syncLocalControls() {
  if (maskBrush.rangeIndex !== null) cancelMaskBrush();
  var vals = localRegionValues(state.recipe);
  state.localDraft = {
    subject: vals.subject,
    background: vals.background,
    feather: vals.feather,
    backgroundDenoise: vals.backgroundDenoise,
  };
  var savedMask = (state.recipe.local || {}).mask;
  if (savedMask && savedMask.ref) {
    state.localMask = {
      ref: savedMask.ref,
      source_digest: savedMask.source_digest,
      corrected: savedMask.corrected === true,
    };
  } else {
    // No saved local recipe: clear the cached snapshot so the next local
    // slider touch re-freezes the CURRENT active mask instead of taking the
    // stale-ref fast path in ensureLocalMask().
    state.localMask = null;
    state.localMaskPromise = null;
  }
  LOCAL_REGIONS.forEach(function(region) {
    LOCAL_CONTROL_DEFS.forEach(function(def) {
      var id = 'local_' + region + '_' + def[0];
      var input = /** @type {HTMLInputElement} */ (document.getElementById(id + 'Range'));
      var label = /** @type {HTMLElement} */ (document.getElementById(id + 'Value'));
      var v = Number(vals[region][def[0]] || 0);
      if (input) input.value = String(v);
      if (label) label.textContent = def[5] ? v.toFixed(1) : String(Math.round(v));
    });
  });
  var feather = /** @type {HTMLInputElement} */ (document.getElementById('featherRange'));
  if (feather) feather.value = String(vals.feather || 0);
  var featherLabel = /** @type {HTMLElement} */ (document.getElementById('featherValue'));
  if (featherLabel) featherLabel.textContent = String(Math.round(vals.feather || 0));
  syncBackgroundDenoiseControl();
  syncRangeControls();
  updateLocalBandVisibility();
}

function syncBackgroundDenoiseControl() {
  var amount = state.localDraft.backgroundDenoise;
  var input = /** @type {HTMLInputElement|null} */ (document.getElementById('backgroundDenoiseRange'));
  var value = document.getElementById('backgroundDenoiseValue');
  var overlay = document.getElementById('maskOverlayBtn');
  if (input) input.value = String(amount);
  if (value) value.textContent = amount ? String(amount) : 'Off';
  if (overlay) overlay.textContent = amount ? 'Show Protection' : 'Show Mask';
}

/** @param {string} raw */ export function setBackgroundDenoise(raw) {
  if (state.loading) return;
  state.localDraft.backgroundDenoise = Math.max(0, Math.min(100, Number(raw) || 0));
  syncBackgroundDenoiseControl();
  if (state.localMask) {
    rebuildLocalSection();
    markChanged(true);
    return;
  }
  if (!state.localDraft.backgroundDenoise) return;
  var photoId = state.photoId;
  var updateSeq = state.localMaskUpdateSeq;
  ensureLocalMask().then(function() {
    if (state.photoId !== photoId || state.localMaskUpdateSeq !== updateSeq) return;
    rebuildLocalSection();
    markChanged(true);
  }).catch(function() {
    if (state.photoId !== photoId || state.localMaskUpdateSeq !== updateSeq) return;
    state.localDraft.backgroundDenoise = 0;
    syncBackgroundDenoiseControl();
  });
}

export function updateLocalBandVisibility() {
  var available = state.localAvailable || !!state.recipe.local;
  var band = /** @type {HTMLElement} */ (document.getElementById('localBand'));
  var unavailable = /** @type {HTMLElement} */ (document.getElementById('localUnavailableBand'));
  if (band) band.style.display = available ? '' : 'none';
  if (unavailable) unavailable.style.display = available ? 'none' : '';
  var banner = /** @type {HTMLElement} */ (document.getElementById('localStaleBanner'));
  if (banner) {
    banner.style.display = state.localStale ? '' : 'none';
    var corrected = ((state.recipe.local || {}).mask || {}).corrected === true;
    var text = banner.querySelector('span'); if (text) text.textContent = corrected
      ? 'Newer subject mask available. Replacing it clears painted corrections; Undo restores them.'
      : 'Newer subject mask available';
    var button = banner.querySelector('button'); if (button) button.textContent = corrected ? 'Replace Mask' : 'Update';
  }
}

export function ensureLocalMask() {
  if (state.localMask) return Promise.resolve(state.localMask);
  if (!state.localMaskPromise) {
    var photoId = state.photoId;
    // A concurrent resetLocal() / photo change clears localMaskPromise while
    // the snapshot POST is in flight; without the identity guard below, the
    // late resolver would re-cache a pre-reset snapshot and the next slider
    // touch would save that stale ref instead of freezing the current mask.
    var pending = safeFetch(
      '/api/photos/' + photoId + '/local-mask/snapshot',
      {method: 'POST'}, {toast: false}
    ).then(/** @param {{mask:EditorMask}} data */ function(data) {
      if (state.photoId === photoId && state.localMaskPromise === pending) {
        state.localMask = data.mask;
      }
      return data.mask;
    }).catch(function(e) {
      if (state.photoId === photoId && state.localMaskPromise === pending) {
        state.localMaskPromise = null;
        state.localAvailable = false;
        renderHistoryControls();
        updateLocalBandVisibility();
        showToast(editorErrorMessage(e) || 'Could not snapshot the subject mask', 'error');
      }
      throw e;
    });
    state.localMaskPromise = pending;
    renderHistoryControls();
  }
  return state.localMaskPromise;
}

/** @param {'subject'|'background'} region @param {string} key @param {string} raw @param {boolean} fixed */ export function setLocalAdjustment(region, key, raw, fixed) {
  if (state.loading) return;
  var v = Number(raw) || 0;
  state.localDraft[region][key] = v;
  var label = /** @type {HTMLElement} */ (document.getElementById('local_' + region + '_' + key + 'Value'));
  if (label) label.textContent = fixed ? v.toFixed(1) : String(Math.round(v));
  if (state.localMask) {
    rebuildLocalSection();
    markChanged(true);
  } else {
    // First touch: freeze the active mask into a snapshot, then attach the
    // pending slider state. The snapshot is content-addressed, so repeat
    // calls are idempotent.
    var photoId = state.photoId;
    var updateSeq = state.localMaskUpdateSeq;
    ensureLocalMask().then(function() {
      if (state.photoId !== photoId || state.localMaskUpdateSeq !== updateSeq) return;
      rebuildLocalSection();
      markChanged(true);
    }).catch(function() { /* ensureLocalMask shows the error. */ });
  }
}

/** @param {string} raw */ export function setLocalFeather(raw) {
  if (state.loading) return;
  var v = Number(raw) || 0;
  state.localDraft.feather = v;
  var label = /** @type {HTMLElement} */ (document.getElementById('featherValue'));
  if (label) label.textContent = String(Math.round(v));
  // Feather alone previews the live mask. Freeze it only when a region
  // adjustment begins, so the overlay and that adjustment use the same mask.
  if (!state.recipe.local && !state.localMask) {
    scheduleMaskOverlayRefresh();
    return;
  }
  if (state.localMask) {
    rebuildLocalSection();
    markChanged(true);
  } else {
    var photoId = state.photoId;
    var updateSeq = state.localMaskUpdateSeq;
    ensureLocalMask().then(function() {
      if (state.photoId !== photoId || state.localMaskUpdateSeq !== updateSeq) return;
      rebuildLocalSection();
      markChanged(true);
    }).catch(function() { /* ensureLocalMask shows the error. */ });
  }
}

export function resetLocal() {
  cancelPointColorPicker();
  cancelMaskBrush();
  state.localMaskUpdateSeq++;
  state.localDraft = {subject: {}, background: {}, feather: 0, backgroundDenoise: 0};
  delete state.recipe.local;
  syncLocalControls();
  markChanged(true);
}

export async function updateLocalMask() {
  cancelMaskBrush();
  var photoId = state.photoId;
  var updateSeq = ++state.localMaskUpdateSeq;
  try {
    /** @type {{mask:EditorMask}} */ var data = await safeFetch(
      '/api/photos/' + photoId + '/local-mask/snapshot',
      {method: 'POST'}, {toast: false}
    );
    if (state.photoId !== photoId ||
        state.localMaskUpdateSeq !== updateSeq) return;
    state.localMask = data.mask;
    state.localStale = false;
    rebuildLocalSection();
    updateLocalBandVisibility();
    markChanged(true);
    showToast('Subject mask updated — save to keep it', 'success');
  } catch (e) {
    if (state.photoId !== photoId ||
        state.localMaskUpdateSeq !== updateSeq) return;
    showToast(editorErrorMessage(e) || 'Could not update the subject mask', 'error');
  }
}

/** @param {'mask'|'range'|null} target */
export function showOverlay(target) {
  state.maskOverlay = !!target;
  state.rangeOverlay = target === 'range';
  setButtonActive('maskOverlayBtn', target === 'mask');
  syncRangeOverlayButton();
  refreshMaskOverlay();
}

export function toggleMaskOverlay() {
  if (maskBrush.rangeIndex !== null) cancelMaskBrush();
  showOverlay(state.maskOverlay && !state.rangeOverlay ? null : 'mask');
}

// The load and error listeners of the overlay request in flight; aborting detaches both.
/** @type {AbortController|null} */ var maskOverlayListeners = null;

export function refreshMaskOverlay() {
  var overlay = /** @type {HTMLImageElement} */ (document.getElementById('maskOverlayImg'));
  if (!overlay) return;
  // Keep crop in the overlay recipe. /edit-mask-preview strips crop only
  // for geometry alignment with the uncropped editor preview, but still
  // uses the ORIGINAL cropped recipe to compute the saved-render feather
  // scale (mirroring what /edit-preview passes to
  // apply_recipe_to_loaded_image). Sending a crop-stripped recipe here
  // would let the endpoint recompute the scale from the uncropped
  // dimensions and the overlay halo would drift from the pixels the
  // saved cropped render actually weights.
  var source = state.showBefore ? state.savedRecipe : state.recipe;
  var recipe = previewRecipeFor(source, true);
  // With no local section yet, the endpoint previews the photo's active
  // mask at the Feather slider's value — the mask the first local slider
  // would freeze — so the user can check it before adjusting anything.
  var previewActiveMask = !source.local && state.localAvailable;
  const range = state.rangeOverlay ? recipe.local?.ranges?.[state.rangeIndex] : null;
  if (!state.maskOverlay || !(recipe.local || previewActiveMask) || lensProfileSourcePending(recipe) ||
      (state.rangeOverlay && (!range || state.showBefore))) {
    // Bump the sequence and clear handlers so any in-flight preview load
    // can't win the race and re-show an overlay the user just hid (or one
    // from a previous photo during navigation).
    state.maskOverlaySeq++;
    maskOverlayListeners?.abort();
    maskOverlayListeners = null;
    overlay.style.display = 'none';
    delete overlay.dataset.maskUrl;
    overlay.removeAttribute('src');
    return;
  }
  // The overlay is stretched to the displayed image, so its render never
  // needs to exceed 3840 even when the preview is a native-resolution 1:1
  // render — a full-res RGBA weight map would just burn memory and encode time.
  var size = Math.min(previewRenderSize(), 3840);
  const endpoint = range ? '/edit-preview?range_index=0&size=' : '/edit-mask-preview?size=';
  if (range && recipe.local) {
    // Only geometry, optics and the selected range can change this overlay.
    recipe.local = {mask: recipe.local.mask, regions: [], ranges: [{...range, adjustments: {}}]};
    recipe.adjustments = opticsOnly(recipe.adjustments || {});
  }
  var url = '/photos/' + state.photoId + endpoint +
    size + '&apply_crop=' + (editorPreviewAppliesCrop() ? '1' : '0') +
    '&recipe=' + encodeURIComponent(JSON.stringify(recipe)) +
    '&profile_source=' + (document.getElementById('editorImg')?.dataset.previewSourceKind || 'srgb');
  if (previewActiveMask) {
    url += '&feather=' + encodeURIComponent(Number(state.localDraft.feather) || 0);
  }
  if (overlay.dataset.maskUrl === url && !overlay.complete) return;
  if (overlay.dataset.maskUrl === url && overlay.complete && overlay.naturalWidth) {
    // Identical overlay already loaded — just make sure it's placed and shown.
    state.maskOverlaySeq++;
    positionMaskOverlay();
    overlay.style.display = '';
    return;
  }
  var seq = ++state.maskOverlaySeq;
  maskOverlayListeners?.abort();
  var listeners = maskOverlayListeners = new AbortController();
  overlay.addEventListener('load', function() {
    if (seq !== state.maskOverlaySeq) return;
    positionMaskOverlay();
    overlay.style.display = '';
  }, {signal: listeners.signal});
  overlay.addEventListener('error', function() {
    if (seq !== state.maskOverlaySeq) return;
    overlay.style.display = 'none';
    if (range) {
      showOverlay(null);
      const hint = range.brush ? 'Check the photo and mask, or reset the range brush.' :
        'Check that the photo and mask are available.';
      showToast('Could not preview this range. ' + hint, 'error');
    }
  }, {signal: listeners.signal});
  overlay.dataset.maskUrl = url;
  overlay.style.display = 'none';
  if (range) {
    // A separate session lets the worker cancel stale overlays independently.
    const session = (editorPreviewSession.startsWith('0') ? '1' : '0') + editorPreviewSession.slice(1);
    url += '&preview_session=' + session + '&preview_seq=' + seq;
  }
  overlay.src = url;
}

export function positionMaskOverlay() {
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  var overlay = /** @type {HTMLImageElement} */ (document.getElementById('maskOverlayImg'));
  if (!img || !overlay) return;
  overlay.style.width = img.clientWidth + 'px';
  overlay.style.height = img.clientHeight + 'px';
}
