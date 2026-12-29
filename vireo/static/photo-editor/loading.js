// Loading a photo, the empty state, and editor initialization.
// ES module.

import { reviewExport } from './export.js';
import { loadHistory } from './checkpoints.js';
import { cancelPointColorPicker } from './color.js';
import { initEditorContextMenu } from './context-menu.js';
import { initCropDrag } from './crop-drag.js';
import { ensureCrop } from './crop-geometry.js';
import {
  acknowledgeCropRatioPreference, adoptCommittedCropRatioPreference, COMMITTED_CROP_RATIO_KEY,
  pendingCropRatioPreference, rememberedCropRatio, saveCropRatioPreference,
  writeCommittedCropRatioPreference,
} from './crop-ratio.js';
import { updateAspectButtons } from './crop.js';
import { recordEditorHistory, refreshEditorHistoryLocalStaleness, resetEditorHistory } from './history.js';
import { initEditorKeyboard } from './keyboard.js';
import { buildLocalControls, refreshMaskOverlay, updateLocalBandVisibility } from './local-adjustments.js';
import { cancelMaskBrush } from './mask-brush.js';
import { initUnloadGuard, updateNavControls } from './navigation.js';
import { showPreviewSource } from './optics.js';
import { loadPresets } from './presets.js';
import { cancelEditorPreview, clearHistogramFeedback, updatePreview } from './preview.js';
import { recipeForSave, syncControls } from './recipe.js';
import { recipeForEditing } from './sections.js';
import { editNav, exportHistory, refreshNavigationHrefs, safeFetch, showToast } from './shared.js';
import {
  editorErrorMessage, setButtonActive, setEditorLoading, setStatus, state,
  updateFeedbackControls,
} from './state.js';
import { editorRecipeUrl, loadEditorVersions } from './versions.js';
import { setZoomMode } from './zoom.js';

function editorEmptyState() {
  /** @type {HTMLElement} */ (document.getElementById('editorFilename')).textContent = 'No photo to edit';
  /** @type {HTMLElement} */ (document.getElementById('editorSubhead')).textContent = 'Open a photo from Browse, then choose Edit.';
  setStatus('');
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  if (img) img.removeAttribute('src');
  var box = /** @type {HTMLElement} */ (document.getElementById('editorCropBox'));
  if (box) box.style.display = 'none';
  ['prevBtn', 'nextBtn', 'copySettingsBtn', 'beforeBtn', 'fitBtn', 'actualBtn',
   'editorZoomOut', 'editorZoomIn', 'editorZoomSlider', 'saveBtn', 'exportBtn'].forEach(function(id) {
    var b = /** @type {HTMLElement} */ (document.getElementById(id));
    if (b instanceof HTMLButtonElement || b instanceof HTMLInputElement) b.disabled = true;
  });
}

/** @param {number} photoId @param {number} loadSeq @param {number} savedRecipeSeq @param {{local_mask_stale?:boolean}} data */ export function applyLoadedLocalStaleness(photoId, loadSeq, savedRecipeSeq, data) {
  if (state.photoId !== photoId || state.loadSeq !== loadSeq ||
      state.savedRecipeSeq !== savedRecipeSeq) return false;
  state.savedLocalStale = !!data.local_mask_stale;
  refreshEditorHistoryLocalStaleness();
  updateLocalBandVisibility();
  return true;
}

/** @typedef {{skipUrl?:boolean;versionId?:string|null;inatDraft?:EditorRecipe|null}} PhotoLoadOptions */

/** @param {number} photoId @param {PhotoLoadOptions=} opts */
function beginEditorPhotoLoad(photoId, opts) {
  cancelPointColorPicker();
  cancelMaskBrush();
  cancelEditorPreview({abortActive: true});
  showPreviewSource(undefined);
  state.previewInputAt = performance.now();
  opts = opts || {};
  photoId = Number(photoId);

  // Rapid Next/Prev can leave multiple /api/photos/:id requests in flight; the
  // seq lets a stale resolution bail out instead of overwriting newer state.
  var seq = ++state.loadSeq;
  state.localMaskUpdateSeq++;
  state.photoId = photoId;
  state.versionId = opts.versionId || null;
  state.version = null;
  var versionId = state.versionId;
  state.photo = null;
  document.getElementById('editorExports')?.replaceChildren();
  // Reset recipe state so a Save click during the load window can't write the
  // previous (possibly dirty) photo's recipe onto the new photoId. syncControls
  // re-runs updateDirtyState after the new photo loads, restoring Save state.
  state.inatDraft = false;
  state.savedRecipe = {};
  state.savedRecipeSeq++;
  state.recipe = {};
  resetEditorHistory();
  var saveBtn = /** @type {HTMLButtonElement} */ (document.getElementById('saveBtn'));
  if (saveBtn) saveBtn.disabled = true;
  ['copySettingsBtn', 'beforeBtn', 'fitBtn', 'actualBtn', 'editorZoomOut',
   'editorZoomIn', 'editorZoomSlider', 'exportBtn'].forEach(function(id) {
    var b = /** @type {HTMLElement} */ (document.getElementById(id));
    if (b instanceof HTMLButtonElement || b instanceof HTMLInputElement) b.disabled = false;
  });
  state.showBefore = false;
  state.cropEditing = true;
  // Restore only the resizing constraint; opening a photo must not change
  // its saved crop or create an unsaved edit. Sync the last committed
  // preference first so navigation adopts a newer choice made in another tab
  // even before its storage event has been delivered.
  adoptCommittedCropRatioPreference();
  state.cropAspect = rememberedCropRatio.preference.enabled ? rememberedCropRatio.preference.aspect : null;
  updateAspectButtons();
  editNav()?.setLastPhoto(photoId);
  // Keep the URL in sync so refresh / bookmark / Back behave sensibly.
  if (!opts.skipUrl) {
    try { window.history.replaceState({photoId: photoId}, '', '/edit/' + photoId + (versionId ? '?version=' + versionId : '')); } catch (_) { /* The editor still works; only the address is stale. */ }
  }
  refreshNavigationHrefs();
  setStatus('Loading...');
  /** @type {HTMLElement} */ (document.getElementById('editorFilename')).textContent = 'Loading photo...';
  updateNavControls();
  setEditorLoading(true);
  return {seq: seq, versionId: versionId};
}

/** @param {number} photoId @param {PhotoLoadOptions=} opts */
export async function loadPhoto(photoId, opts) {
  photoId = Number(photoId);
  if (!Number.isInteger(photoId) || photoId <= 0) return;
  var started = beginEditorPhotoLoad(photoId, opts);
  var seq = started.seq, versionId = started.versionId;
  try {
    /** @type {EditorPhoto} */ var photo = await safeFetch('/api/photos/' + photoId, {}, {toast: false});
    if (seq !== state.loadSeq) return;
    if (versionId) {
      /** @type {{version:EditorVersion;recipe:EditorRecipe|null}} */ var versionData = await safeFetch(editorRecipeUrl(photoId, versionId), {}, {toast: false});
      if (seq !== state.loadSeq) return;
      if (versionData.version.kind !== 'copy') throw new Error('Open an editable copy to restore this snapshot.');
      state.version = versionData.version;
      photo.edit_recipe = versionData.recipe || undefined;
    }
    state.photo = photo;
    state.savedRecipe = recipeForEditing(photo.edit_recipe || {});
    state.savedRecipeSeq++;
    state.recipe = recipeForEditing(photo.edit_recipe || {});
    ensureCrop(state.recipe);
    state.cropEditing = !recipeForSave(state.recipe).crop;
    state.localMask = null;
    state.localMaskPromise = null;
    state.localAvailable = false;
    state.localStale = false;
    state.savedLocalStale = false;
    resetEditorHistory();
    if (opts?.inatDraft && !versionId) loadInatDraft(photo, opts.inatDraft);
    state.maskOverlay = false;
    state.rangeOverlay = false;
    state.rangeIndex = 0;
    setButtonActive('maskOverlayBtn', false);
    refreshMaskOverlay();
    safeFetch('/api/photos/' + photoId + '/masks')
      .then(/** @param {{active?:unknown;local_mask_stale?:boolean}} d */ function(d) {
        if (state.photoId !== photoId) return;
        var becameAvailable = !state.localAvailable && !!d.active;
        state.localAvailable = !!d.active;
        updateLocalBandVisibility();
        // If the user already clicked Show Mask before this resolved,
        // the overlay was cleared because availability was still false.
        // Retry the overlay now that we know an active mask exists.
        if (becameAvailable && state.maskOverlay) {
          refreshMaskOverlay();
        }
      }).catch(function() { /* safeFetch shows the error. */ });
    if (state.savedRecipe.local) {
      var localStaleSavedRecipeSeq = state.savedRecipeSeq;
      safeFetch(editorRecipeUrl(photoId, versionId), {}, {toast: false})
        .then(/** @param {{active?:unknown;local_mask_stale?:boolean}} d */ function(d) {
          applyLoadedLocalStaleness(
            photoId, seq, localStaleSavedRecipeSeq, d
          );
        }).catch(function() { /* The saved mask still applies; only the newer-mask notice is missing. */ });
    }
    /** @type {HTMLElement} */ (document.getElementById('editorFilename')).textContent = photo.filename || ('Photo ' + photoId);
    var dim = photo.width && photo.height ? photo.width + ' x ' + photo.height : 'Photo ' + photoId;
    /** @type {HTMLElement} */ (document.getElementById('editorSubhead')).textContent = dim + (state.version ? ' · ' + state.version.name : ' · Original');
    updateFeedbackControls();
    setEditorLoading(false);
    syncControls();
    updatePreview();
    document.getElementById('editorExports')?.replaceChildren(exportHistory(photoId, row => {
      if (state.photoId !== photoId || state.loading) return;
      if ((row.version?.id || null) !== state.versionId) {
        throw new Error('Select the matching version first, or re-export from the Library.');
      }
      return reviewExport(row);
    }, 'popover' in HTMLElement.prototype ? 'publicationHistory' : undefined));
    loadHistory(photoId);
    loadEditorVersions();
  } catch (e) {
    if (seq !== state.loadSeq) return;
    // Keep the editing surface frozen (editor-loading) on failure: the stage
    // still shows the previous photo's pixels, the history panel still lists
    // its checkpoints, and the recipe state was reset above — re-enabling the
    // panels would let a slider tweak build a recipe from scratch and save it
    // over this photo's real saved recipe. Prev/Next/Back in the topbar stay
    // usable to retry or leave.
    /** @type {HTMLElement} */ (document.getElementById('editorFilename')).textContent = 'Photo unavailable';
    setStatus(editorErrorMessage(e) || 'Could not load photo', true);
  }
}

// Keep the catalog edit as the clean baseline. The suggestion is one
// undoable working change and only an explicit save makes it permanent.
/** @param {EditorPhoto} photo @param {EditorRecipe} draft */
function loadInatDraft(photo, draft) {
  const back = document.querySelector('[data-editor-on="click:goBackToBrowse"]');
  if (back) back.textContent = 'Back to iNaturalist';
  if (photo.edit_recipe) {
    showToast('This photo has changed. Showing your saved edits.', 'warning');
    return;
  }
  state.inatDraft = true;
  state.recipe = recipeForEditing(draft);
  ensureCrop(state.recipe);
  state.cropEditing = !recipeForSave(state.recipe).crop;
  recordEditorHistory();
}

export async function initEditor() {
  setEditorLoading(true);
  var pending = pendingCropRatioPreference();
  if (pending) rememberedCropRatio.preference = pending;
  try {
    /** @type {EditorPendingCropRatio} */ var saved = await safeFetch('/api/editor/crop-ratio', {}, {toast: false});
    // Another tab can acknowledge and clear the shared pending slot while
    // this GET is in flight. Keep the newer evidence captured before it.
    var latestPending = pendingCropRatioPreference();
    if (latestPending && (!pending || latestPending.revision > pending.revision)) {
      pending = latestPending;
    }
    if (pending && pending.revision > (saved.revision || 0)) {
      rememberedCropRatio.preference = pending;
      saveCropRatioPreference(pending);
    } else {
      rememberedCropRatio.preference = saved;
      acknowledgeCropRatioPreference(saved.revision || 0);
    }
    // Seed the shared committed key so any other tab open on this origin can
    // see the authoritative revision even before its next PUT round-trips.
    writeCommittedCropRatioPreference(rememberedCropRatio.preference);
    // Then adopt any newer committed value that arrived from another tab
    // while this GET was in flight.
    adoptCommittedCropRatioPreference();
  } catch (_) {
    showToast('Could not load your remembered crop ratio.', 'error');
  }
  window.addEventListener('storage', function(event) {
    if (event.key !== COMMITTED_CROP_RATIO_KEY) return;
    // A sibling editor tab persisted a newer preference. Reflect it in
    // memory so subsequent Next/Prev navigation opens photos with the
    // updated resizing constraint without needing a reload.
    adoptCommittedCropRatioPreference();
  });
  setEditorLoading(false);
  initCropDrag();
  initEditorKeyboard();
  initEditorContextMenu();
  initUnloadGuard();
  buildLocalControls();
  clearHistogramFeedback();
  setZoomMode('fit');
  loadPresets();
  var nav = editNav();
  var match = window.location.pathname.match(/\/edit\/(\d+)/);
  var photoId = match
    ? Number(match[1])
    : (nav ? nav.getLastPhoto() : null);
  if (!photoId) {
    editorEmptyState();
    return;
  }
  if (window.location.hash === '#versions') {
    const panel = document.getElementById('versions');
    if (panel instanceof HTMLDetailsElement) panel.open = true;
  }
  const versionId = new URLSearchParams(window.location.search).get('version');
  const inatDraft = match && !versionId ? nav?.getInatDraft(photoId) : null;
  state.navIds = inatDraft ? [] : nav?.getList() || [];
  state.baseNavIds = state.navIds.slice();
  await loadPhoto(photoId, {skipUrl: !!match, versionId, inatDraft});
}
