// Crop box, crop fields, rotate/flip/straighten, aspect ratios, and committing a crop.
// ES module.

import { clampCrop, ensureCrop, transformCropForFlip, transformCropForRotation } from './crop-geometry.js';
import { rememberCropRatio, rememberedCropRatio } from './crop-ratio.js';
import { recordEditorHistory } from './history.js';
import {
  scheduleHistogramRefresh, scheduleMaskOverlayRefresh, schedulePreview, updatePreview,
} from './preview.js';
import { recipeForSave, syncControls, updateDirtyState } from './recipe.js';
import { saveRecipe } from './save.js';
import { cloneRecipe, setButtonActive, setButtonDisabled, state, updateFeedbackControls } from './state.js';
import {
  editorImageMatchesZoomRecipe, editorNativeRecipeDimensions, updateEditorZoomControl,
} from './zoom.js';

/** @param {boolean=} forceInputs */ export function renderCropBox(forceInputs) {
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  var box = /** @type {HTMLElement} */ (document.getElementById('editorCropBox'));
  if (!box) return;
  var crop = state.showBefore
    ? Object.assign({x: 0, y: 0, w: 1, h: 1}, state.savedRecipe.crop || {})
    : ensureCrop(state.recipe);
  var showCropBox = state.cropEditing && !state.showBefore &&
    editorImageMatchesZoomRecipe(img);
  box.style.display = showCropBox ? '' : 'none';
  var editBtn = /** @type {HTMLButtonElement} */ (document.getElementById('editCropBtn'));
  if (editBtn) {
    editBtn.disabled = !!state.loading || !!state.showBefore || state.cropEditing;
    editBtn.classList.toggle('active', state.cropEditing);
  }
  /** @type {(keyof EditorCrop)[]} */ (['x', 'y', 'w', 'h']).forEach(function(key) {
    var input = /** @type {HTMLInputElement} */ (document.getElementById('crop' + key.toUpperCase()));
    if (!input) return;
    // While the user is typing in a field, don't overwrite it from a stray
    // redraw — but a forced pass (after commit) snaps it to the clamped value.
    if (forceInputs || document.activeElement !== input) {
      input.value = String(Math.round(crop[key] * 1000) / 10);
    }
    input.disabled = !!state.showBefore;
  });
  if (!showCropBox || !img || !img.complete || !img.clientWidth || !img.clientHeight) return;
  box.style.left = (crop.x * img.clientWidth) + 'px';
  box.style.top = (crop.y * img.clientHeight) + 'px';
  box.style.width = (crop.w * img.clientWidth) + 'px';
  box.style.height = (crop.h * img.clientHeight) + 'px';
}

function activateCropEditing() {
  if (state.loading || state.showBefore || state.cropEditing) return false;
  state.cropEditing = true;
  state.zoomMode = 'fit';
  updateEditorZoomControl();
  renderCropBox();
  return true;
}

export function beginCropEdit() {
  if (!activateCropEditing()) return;
  updatePreview();
}

/** @param {keyof EditorCrop} key @param {string} raw */ export function setCropField(key, raw) {
  if (state.loading || state.showBefore) return;
  var reopenedCrop = activateCropEditing();
  var v = Number(raw);
  if (!Number.isFinite(v)) { renderCropBox(true); return; }
  v = Math.max(0, Math.min(100, v)) / 100;
  var crop = cloneRecipe({crop: ensureCrop(state.recipe)}).crop;
  crop[key] = v;
  if (state.cropAspect && (key === 'w' || key === 'h')) {
    var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
    var dims = editorNativeRecipeDimensions(state.recipe || {}, false);
    var useLoadedImage = img && img.clientWidth && img.clientHeight &&
      editorImageMatchesZoomRecipe(img);
    var imageWidth = useLoadedImage ? img.clientWidth : (dims && dims.width);
    var imageHeight = useLoadedImage ? img.clientHeight : (dims && dims.height);
    if (imageWidth && imageHeight) {
      var k = state.cropAspect * imageHeight / imageWidth;
      // Cap the edited dimension so the paired one still fits in the frame.
      // Otherwise clampCrop would clamp only the overflowing side (w=100 on
      // a 1:1 lock over a 2:1 landscape → h clipped to 1, w stays 1) and
      // silently break the lock while the ratio button remains active.
      if (key === 'w') {
        crop.w = Math.min(crop.w, k);
        crop.h = crop.w / k;
      } else {
        crop.h = Math.min(crop.h, 1 / k);
        crop.w = crop.h * k;
      }
    }
  }
  state.recipe.crop = clampCrop(crop);
  markChanged(reopenedCrop);
  renderCropBox(true);
}

export function currentCropAspect() {
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  var dims = editorNativeRecipeDimensions(state.recipe || {}, false);
  var useLoadedImage = img && img.clientWidth && img.clientHeight &&
    editorImageMatchesZoomRecipe(img);
  var imageWidth = useLoadedImage ? img.clientWidth : (dims && dims.width);
  var imageHeight = useLoadedImage ? img.clientHeight : (dims && dims.height);
  if (!imageWidth || !imageHeight) return null;
  var crop = ensureCrop(state.recipe);
  var aspect = (crop.w * imageWidth) / (crop.h * imageHeight);
  return Number.isFinite(aspect) && aspect > 0 ? aspect : null;
}

/** @param {EditorCrop} crop @param {number} normalizedRatio */ export function cropBoxForAspect(crop, normalizedRatio) {
  var current = clampCrop(crop);
  if (!Number.isFinite(normalizedRatio) || normalizedRatio <= 0) return current;
  var centerX = current.x + current.w / 2;
  var centerY = current.y + current.h / 2;
  var w = current.w;
  var h = current.h;
  // Fit the requested ratio inside the crop the user most recently shaped.
  // This keeps its center and avoids restoring discarded pixels except when
  // the crop must grow to satisfy the editor's minimum selectable size.
  if (w / h > normalizedRatio) w = h * normalizedRatio;
  else h = w / normalizedRatio;
  // clampCrop enforces a 2% floor on each axis independently. Scale both
  // dimensions together first so that floor cannot break the selected ratio.
  var minScale = Math.max(1, 0.02 / w, 0.02 / h);
  w *= minScale;
  h *= minScale;
  return clampCrop({
    x: centerX - w / 2,
    y: centerY - h / 2,
    w: w,
    h: h,
  });
}

/** @param {boolean=} render */ export function markChanged(render) {
  if (state.loading) return;
  recordEditorHistory();
  var wasShowingBefore = state.showBefore;
  if (wasShowingBefore) state.showBefore = false;
  updateFeedbackControls();
  updateDirtyState();
  renderCropBox();
  if (render || wasShowingBefore) schedulePreview();
  else {
    // Crop-only edits (resetCrop, setAspect, drag pointermove) pass
    // render=false, so the preview isn't rescheduled — but the histogram
    // samples inside the crop, and the mask overlay depends on the current
    // crop for its feather scale, so both must refresh anyway.
    scheduleHistogramRefresh();
    if (state.maskOverlay) scheduleMaskOverlayRefresh();
  }
}

/** @param {number} delta */ export function rotateRecipe(delta) {
  var crop = ensureCrop(state.recipe);
  var current = Number(state.recipe.rotation || 0);
  var next = (current + delta) % 360;
  if (next < 0) next += 360;
  state.recipe.rotation = next;
  state.recipe.crop = transformCropForRotation(crop, delta, state.recipe.flip || {});
  if (state.cropAspect && ((Math.abs(delta) % 180) !== 0)) {
    // A 90° rotation turns a 3:2 box into 2:3 — the lock no longer matches
    // any button, so release it rather than silently hold an invisible ratio.
    state.cropAspect = null;
    updateAspectButtons();
  }
  markChanged(true);
}

/** @param {keyof EditorFlip} axis */ export function flipRecipe(axis) {
  var crop = ensureCrop(state.recipe);
  var flip = state.recipe.flip || {};
  flip[axis] = !flip[axis];
  state.recipe.flip = flip;
  state.recipe.crop = transformCropForFlip(crop, axis);
  markChanged(true);
}

/** @param {string} value */ export function setStraighten(value) {
  var v = Number(value);
  if (!Number.isFinite(v)) v = 0;
  v = Math.max(-45, Math.min(45, v));
  state.recipe.straighten = v;
  /** @type {HTMLElement} */ (document.getElementById('straightenValue')).textContent = v.toFixed(1);
  markChanged(true);
}

export function updateAspectButtons() {
  /** @type {HTMLInputElement} */ (document.getElementById('rememberCropRatio')).checked = rememberedCropRatio.preference.enabled;
  /** @type {Record<string,number>} */ var map = { aspect32Btn: 1.5, aspect43Btn: 1.3333333333, aspect11Btn: 1 };
  setButtonActive('aspectLockBtn', !!state.cropAspect);
  setButtonDisabled('aspectLockBtn', !!state.showBefore || !!state.loading);
  Object.keys(map).forEach(function(id) {
    setButtonActive(id, Math.abs(Number(state.cropAspect || 0) - (map[id] || 0)) < 0.0001);
    setButtonDisabled(id, !!state.showBefore || !!state.loading);
  });
}

export function resetCrop() {
  var reopenedCrop = activateCropEditing();
  state.cropAspect = null;
  rememberCropRatio();
  updateAspectButtons();
  state.recipe.crop = { x: 0, y: 0, w: 1, h: 1 };
  markChanged(reopenedCrop);
}

/** @param {number} aspect */ export function setAspect(aspect) {
  if (state.loading || state.showBefore) return;
  var reopenedCrop = activateCropEditing();
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  var dims = editorNativeRecipeDimensions(state.recipe || {}, false);
  var useLoadedImage = !reopenedCrop && img && img.clientWidth &&
    img.clientHeight && editorImageMatchesZoomRecipe(img);
  var imageWidth = useLoadedImage ? img.clientWidth : (dims && dims.width);
  var imageHeight = useLoadedImage ? img.clientHeight : (dims && dims.height);
  if (!imageWidth || !imageHeight) return;
  if (Math.abs(Number(state.cropAspect || 0) - aspect) < 0.0001) {
    // Second click on the active ratio unlocks it and leaves the crop alone.
    state.cropAspect = null;
    rememberCropRatio();
    updateAspectButtons();
    if (reopenedCrop) updatePreview();
    return;
  }
  state.cropAspect = aspect;
  rememberCropRatio();
  updateAspectButtons();
  var imageAspect = imageWidth / imageHeight;
  var normalizedRatio = aspect / imageAspect;
  state.recipe.crop = cropBoxForAspect(
    ensureCrop(state.recipe), normalizedRatio
  );
  markChanged(reopenedCrop);
}

export function toggleAspectLock() {
  if (state.loading || state.showBefore) return;
  var reopenedCrop = activateCropEditing();
  if (state.cropAspect) {
    state.cropAspect = null;
  } else {
    var aspect = currentCropAspect();
    if (!aspect) return;
    state.cropAspect = aspect;
  }
  rememberCropRatio();
  updateAspectButtons();
  if (reopenedCrop) updatePreview();
}

export function commitCropView() {
  var saveBtn = /** @type {HTMLButtonElement} */ (document.getElementById('saveBtn'));
  if (saveBtn && !saveBtn.disabled) {
    saveRecipe();
    return;
  }
  // Re-entering an existing saved crop does not make the recipe dirty. Enter
  // still means "accept this crop", so return to the fitted committed view
  // without issuing a redundant history-writing PUT.
  if (state.cropEditing && recipeForSave(state.recipe).crop) {
    state.cropEditing = false;
    state.zoomMode = 'fit';
    syncControls();
    updatePreview();
  }
}
