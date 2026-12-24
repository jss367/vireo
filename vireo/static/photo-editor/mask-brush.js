// Add/subtract mask painting, inverse geometry, and immutable correction requests.
// ES module.

import { cancelPointColorPicker } from './color.js';
import { markChanged } from './crop.js';
import { editorHistoryOwnsEvent, finishEditorHistoryGesture } from './history.js';
import { ensureLocalMask, rebuildLocalSection, refreshMaskOverlay, showOverlay } from './local-adjustments.js';
import {
  lensProfileInset, lensProfileSourcePending, lensProfileWarp, lensRadialFactor, maskBrushOptics,
} from './optics.js';
import { previewRecipeFor, recipeKey } from './recipe.js';
import { renderHistoryControls, safeFetch } from './shared.js';
import { editorErrorMessage, state } from './state.js';
import {
  editorImageMatchesZoomRecipe, editorNativeRecipeDimensions, editorPreviewAppliesCrop, toggleBeforePreview,
} from './zoom.js';

// Brush strokes publish new immutable snapshots; recipes and history retain refs.
/** @type {{mode:string|null;rangeIndex:number|null;stroke:EditorMaskStroke|null;busy:boolean;sequence:number;pointer:EditorPoint|null;erase:boolean}} */ export var maskBrush = {mode: null, rangeIndex: null, stroke: null, busy: false, sequence: 0, pointer: null, erase: false};

/** @param {HTMLImageElement} img */ export function maskBrushFootprint(img) {
  var rect = img.getBoundingClientRect();
  var native = editorNativeRecipeDimensions({}, false);
  var dims = editorNativeRecipeDimensions(state.recipe, editorPreviewAppliesCrop());
  if (!native || !dims || !rect.width) return null;
  var size = Number(/** @type {HTMLInputElement} */ (document.getElementById('maskBrushSize')).value);
  var radius = Math.max(0.001, Math.min(0.25, size / 2 * dims.width / rect.width / Math.min(native.width, native.height)));
  return {rect: rect, native: native, radius: radius,
    screenSize: radius * 2 * Math.min(native.width, native.height) * rect.width / dims.width};
}

export function updateMaskBrushCursor() {
  var cursor = /** @type {HTMLElement} */ (document.getElementById('maskBrushCursor'));
  var pointer = maskBrush.pointer;
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  cursor.hidden = true;
  if (!maskBrush.mode || !pointer || maskBrush.busy || state.loading ||
      state.showBefore || state.spacePan || !img.naturalWidth ||
      document.querySelector('.modal-overlay.open')) return;
  var footprint = maskBrush.stroke || maskBrushFootprint(img);
  if (!footprint) return;
  var rect = footprint.rect;
  var wrap = /** @type {HTMLElement} */ (document.getElementById('editorCanvasWrap')).getBoundingClientRect();
  if (pointer.x < Math.max(rect.left, wrap.left) || pointer.x > Math.min(rect.right, wrap.right) ||
      pointer.y < Math.max(rect.top, wrap.top) || pointer.y > Math.min(rect.bottom, wrap.bottom)) return;
  var softness = maskBrush.stroke ? maskBrush.stroke.softness : Number(/** @type {HTMLInputElement} */ (document.getElementById('maskBrushSoftness')).value) / 100;
  var mode = maskBrush.stroke ? maskBrush.stroke.mode : (maskBrush.erase ? 'subtract' : maskBrush.mode);
  cursor.style.left = pointer.x + 'px'; cursor.style.top = pointer.y + 'px';
  cursor.style.width = cursor.style.height = footprint.screenSize + 'px';
  cursor.style.setProperty('--brush-soft-inset', (softness * 50) + '%');
  cursor.classList.toggle('subtract', mode === 'subtract');
  cursor.hidden = false;
}

export function updateMaskBrushControls() {
  ['Size', 'Softness', 'Strength'].forEach(function(name) {
    /** @type {HTMLElement} */ (document.getElementById('maskBrush' + name + 'Value')).textContent =
      /** @type {HTMLInputElement} */ (document.getElementById('maskBrush' + name)).value + (name === 'Size' ? '' : '%');
  });
  updateMaskBrushCursor();
}

/** @param {string} text */ export function maskBrushStatus(text) {
  const id = maskBrush.rangeIndex === null ? 'maskBrushStatus' : 'rangeBrushStatus';
  /** @type {HTMLElement} */ (document.getElementById(id)).textContent = text;
}

export function cancelMaskBrush() {
  var stroke = maskBrush.stroke;
  maskBrush.sequence++;
  if (maskBrush.rangeIndex !== null) maskBrushStatus('');
  maskBrush.rangeIndex = null;
  maskBrush.mode = null;
  maskBrush.stroke = null;
  maskBrush.busy = false;
  maskBrush.erase = false;
  maskBrush.pointer = null;
  var wrap = /** @type {HTMLElement} */ (document.getElementById('editorCanvasWrap'));
  if (stroke && wrap.hasPointerCapture(stroke.pointerId)) wrap.releasePointerCapture(stroke.pointerId);
  /** @type {HTMLCanvasElement} */ (document.getElementById('maskBrushCanvas')).style.display = 'none';
  syncMaskBrushButtons();
}

export function syncRangeBrush() {
  const range = state.recipe.local?.ranges?.[state.rangeIndex];
  const reset = /** @type {HTMLButtonElement} */ (document.getElementById('rangeBrushReset'));
  const brush = range?.brush;
  reset.hidden = !brush || brush.eye?.ref === brush.ref;
  reset.textContent = brush?.eye ? 'Reset to Eye' : 'Reset Brush';
  reset.disabled = maskBrush.busy;
  const help = /** @type {HTMLElement} */ (document.getElementById('rangeBrushHelp'));
  if (brush?.eye) {
    help.textContent = 'Soft selection around the detected eye. Refine it with Paint In or Erase.';
  } else {
    help.textContent = brush
      ? 'Brush applied to this range only. Reset Brush restores the full selection.'
      : 'Start with Paint In to keep only what you paint, or Erase to remove a spot from the selection.';
  }
}

function syncMaskBrushButtons() {
  const paintingRange = maskBrush.rangeIndex !== null;
  for (const target of ['mask', 'range']) {
    for (const mode of ['add', 'subtract']) {
      const id = target + (mode === 'add' ? 'BrushAdd' : 'BrushSubtract');
      const button = /** @type {HTMLButtonElement} */ (document.getElementById(id));
      const active = paintingRange === (target === 'range') && maskBrush.mode === mode;
      button.classList.toggle('active', active);
      button.setAttribute('aria-pressed', String(active));
      button.disabled = maskBrush.busy;
    }
  }
  const settings = /** @type {HTMLElement} */ (document.getElementById('brushSettings'));
  const host = document.getElementById(paintingRange ? 'rangeBrushTools' : 'subjectBrushTools');
  if (host && settings.parentElement !== host) host.appendChild(settings);
  const done = /** @type {HTMLButtonElement} */ (document.getElementById('rangeBrushDone'));
  done.hidden = !paintingRange;
  done.disabled = maskBrush.busy;
  syncRangeBrush();
  /** @type {HTMLElement} */ (document.getElementById('editorCanvasWrap')).classList.toggle('mask-brushing', !!maskBrush.mode);
  updateMaskBrushCursor();
  renderHistoryControls();
}

/** @param {string} mode @param {boolean=} range */
export async function setMaskBrushMode(mode, range = false) {
  if (maskBrush.busy || state.loading) return;
  cancelMaskBrush();
  if (!mode) { maskBrushStatus('Mask corrections stay with your edits. Save Changes to keep them.'); return; }
  if (range) {
    if (!state.recipe.local?.ranges?.[state.rangeIndex]) return;
    maskBrush.rangeIndex = state.rangeIndex;
  }
  cancelPointColorPicker();
  if (state.showBefore) toggleBeforePreview();
  var sequence = maskBrush.sequence;
  var loadSeq = state.loadSeq;
  maskBrush.busy = true;
  syncMaskBrushButtons();
  maskBrushStatus('Preparing subject mask…');
  try {
    await ensureLocalMask();
    if (sequence !== maskBrush.sequence || loadSeq !== state.loadSeq) return;
    maskBrush.mode = mode;
    showOverlay(range ? 'range' : 'mask');
    const target = range ? 'this range' : 'the subject';
    maskBrushStatus('Drag to ' + (mode === 'add' ? 'add to ' : 'subtract from ') + target + '. Space pans. Escape finishes.');
  } catch (_) {
    if (sequence === maskBrush.sequence) maskBrushStatus('Could not prepare the subject mask. Try again.');
  } finally {
    if (sequence === maskBrush.sequence) { maskBrush.busy = false; syncMaskBrushButtons(); }
  }
}

// Invert crop, straighten, flip, then clockwise quarter-turn rotation. These
// By default return EXIF-oriented source coordinates. Optical brush strokes
// stop before the lens map: the server transforms their entire coverage.
/** @param {number} x @param {number} y @param {EditorRecipe} recipe @param {boolean} applyCrop @param {{width:number;height:number}} native @param {boolean=} applyLens @returns {[number,number]} */ export function maskBrushSourcePoint(x, y, recipe, applyCrop, native, applyLens) {
  var rotation = Number(recipe.rotation || 0);
  var w = native.width, h = native.height;
  if (rotation === 90 || rotation === 270) { w = native.height; h = native.width; }
  if (applyCrop && recipe.crop) {
    x = recipe.crop.x + x * recipe.crop.w;
    y = recipe.crop.y + y * recipe.crop.h;
  }
  var angle = Number(recipe.straighten || 0) * Math.PI / 180;
  var px = (x - 0.5) * w, py = (y - 0.5) * h;
  x = (Math.cos(angle) * px + Math.sin(angle) * py) / w + 0.5;
  y = (-Math.sin(angle) * px + Math.cos(angle) * py) / h + 0.5;
  if ((recipe.flip || {}).horizontal) x = 1 - x;
  if ((recipe.flip || {}).vertical) y = 1 - y;
  if (rotation === 90) { var oldX = x; x = y; y = 1 - oldX; }
  else if (rotation === 180) { x = 1 - x; y = 1 - y; }
  else if (rotation === 270) { var oldY = y; y = x; x = 1 - oldY; }
  return applyLens === false ? [x, y] : maskBrushLensSourcePoint(x, y, recipe, native);
}

// Same inverse radial map/inset as optics.distort_image, after undoing the
// user's geometry. Brush snapshots remain in the uncorrected source frame.
/** @param {number} x @param {number} y @param {EditorRecipe} recipe @param {{width:number;height:number}} native @returns {[number,number]} */ function maskBrushLensSourcePoint(x, y, recipe, native) {
  var amount = (recipe.adjustments || {}).distortion || 0;
  var warp = lensProfileWarp(recipe);
  if (!amount && !warp) return [x, y];
  var k = -0.2 * amount / 100, inset = 1;
  if (k > 0) {
    for (var i = 0; i < 8; i++) inset -= (inset + k * inset ** 3 - 1) / (1 + 3 * k * inset ** 2);
  }
  if (warp) inset = lensProfileInset(amount, warp);
  var cx = (native.width - 1) / 2, cy = (native.height - 1) / 2;
  var px = x * native.width - 0.5 - cx, py = y * native.height - 0.5 - cy;
  var r2 = (px * px + py * py) / Math.max(cx * cx + cy * cy, 1);
  var factor = inset * (1 + k * inset * inset * r2);
  if (warp) factor = inset * lensRadialFactor(Math.sqrt(r2) * inset, amount, warp);
  return [(cx + px * factor + 0.5) / native.width, (cy + py * factor + 0.5) / native.height];
}

/** @param {PointerEvent} event */ function addMaskBrushPoint(event) {
  var stroke = maskBrush.stroke;
  if (!stroke || stroke.points.length >= 2048) return;
  var rect = stroke.rect;
  var x = (event.clientX - rect.left) / rect.width;
  var y = (event.clientY - rect.top) / rect.height;
  if (x < 0 || x > 1 || y < 0 || y > 1) return;
  var point = maskBrushSourcePoint(x, y, stroke.recipe, stroke.applyCrop, stroke.native, !stroke.optics);
  if (point.some(function(v) { return v < 0 || v > 1; })) return;
  var last = stroke.points[stroke.points.length - 1];
  if (last && Math.hypot((point[0] - last[0]) * stroke.native.width,
      (point[1] - last[1]) * stroke.native.height) < stroke.radius * Math.min(stroke.native.width, stroke.native.height) / 3) return;
  stroke.points.push(point);
  var canvas = /** @type {HTMLCanvasElement} */ (document.getElementById('maskBrushCanvas'));
  var ctx = canvas.getContext('2d'); if (!ctx) return;
  // The colored path is a stroke guide; the server renders the soft mask on
  // release. Opacity is applied to the whole canvas, never accumulated per dab.
  ctx.strokeStyle = ctx.fillStyle = stroke.mode === 'add' ? '#50d2a0' : '#ff6e64';
  ctx.lineWidth = stroke.screenSize;
  ctx.lineCap = 'round';
  var cx = x * canvas.width, cy = y * canvas.height;
  if (stroke.lastScreen) {
    ctx.beginPath(); ctx.moveTo(stroke.lastScreen[0], stroke.lastScreen[1]); ctx.lineTo(cx, cy); ctx.stroke();
  }
  ctx.beginPath(); ctx.arc(cx, cy, stroke.screenSize / 2, 0, 2 * Math.PI); ctx.fill();
  stroke.lastScreen = [cx, cy];
}

/** @param {PointerEvent} event */ async function finishMaskBrush(event) {
  var stroke = maskBrush.stroke;
  if (!stroke || stroke.pointerId !== event.pointerId) return;
  maskBrush.stroke = null;
  var wrap = /** @type {HTMLElement} */ (document.getElementById('editorCanvasWrap'));
  if (wrap.hasPointerCapture(event.pointerId)) wrap.releasePointerCapture(event.pointerId);
  if (event.type !== 'pointerup' || !stroke.points.length) {
    /** @type {HTMLCanvasElement} */ (document.getElementById('maskBrushCanvas')).style.display = 'none';
    syncMaskBrushButtons();
    return;
  }
  var sequence = ++maskBrush.sequence;
  var photoId = state.photoId;
  var loadSeq = state.loadSeq;
  var recipeAtStart = recipeKey(state.recipe);
  maskBrush.busy = true;
  syncMaskBrushButtons();
  maskBrushStatus('Applying mask correction…');
  try {
    // Feather-only edits and zeroing the last local adjustment deliberately
    // release an unreferenced snapshot. Brush mode can outlive that snapshot,
    // so reacquire it before publishing rather than sending a null mask.
    var mask = await ensureLocalMask();
    if (sequence !== maskBrush.sequence || loadSeq !== state.loadSeq) return;
    if (recipeAtStart !== recipeKey(state.recipe)) {
      maskBrushStatus('Edits changed while preparing the mask. Paint the stroke again.');
      return;
    }
    const range = maskBrush.rangeIndex === null ? null : state.recipe.local?.ranges?.[maskBrush.rangeIndex];
    if (maskBrush.rangeIndex !== null && !range) return;
    const source = range?.brush ? {...mask, ref: range.brush.ref} : mask;
    /** @type {{mask:EditorMask}} */ var data = await safeFetch('/api/photos/' + photoId + '/local-mask/correct', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({mask: source, mode: stroke.mode, new_range: !!range && !range.brush,
        profile_source: stroke.sourceKind,
        radius: stroke.radius, points: stroke.points,
        softness: stroke.softness, strength: stroke.strength, optics: stroke.optics}),
    }, {toast: false});
    if (sequence !== maskBrush.sequence || loadSeq !== state.loadSeq) return;
    if (recipeAtStart !== recipeKey(state.recipe)) {
      maskBrushStatus('Edits changed while applying the stroke. Paint it again.');
      return;
    }
    finishEditorHistoryGesture();
    if (range) {
      const current = state.recipe.local?.ranges?.[state.rangeIndex];
      if (!current || state.rangeIndex !== maskBrush.rangeIndex) return;
      current.brush = {...current.brush, ref: data.mask.ref};
    } else {
      state.localMask = data.mask;
      rebuildLocalSection();
    }
    markChanged(true);
    refreshMaskOverlay();
    maskBrushStatus(range ? 'Range updated. Undo reverses the last stroke.' :
      'Mask corrected. Undo restores the previous stroke. Save Changes to keep it.');
  } catch (error) {
    if (sequence === maskBrush.sequence) maskBrushStatus(editorErrorMessage(error) || 'Could not apply mask correction. Try again.');
  } finally {
    if (sequence === maskBrush.sequence) {
      maskBrush.busy = false;
      /** @type {HTMLCanvasElement} */ (document.getElementById('maskBrushCanvas')).style.display = 'none';
      syncMaskBrushButtons();
    }
  }
}

export function bindMaskBrush() {
  var wrap = /** @type {HTMLElement} */ (document.getElementById('editorCanvasWrap'));
  wrap.addEventListener('pointerdown', function(event) {
    if (!maskBrush.mode || state.spacePan || event.button !== 0) return;
    event.preventDefault(); event.stopImmediatePropagation();
    if (maskBrush.busy || state.loading || state.showBefore) return;
    var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
    var recipe = previewRecipeFor(state.recipe, true);
    if (!img.complete || !img.naturalWidth || !editorImageMatchesZoomRecipe(img) || lensProfileSourcePending(recipe)) {
      maskBrushStatus('Wait for the current photo preview, then paint.'); return;
    }
    var rect = img.getBoundingClientRect();
    if (event.clientX < rect.left || event.clientX > rect.right || event.clientY < rect.top || event.clientY > rect.bottom) return;
    var footprint = maskBrushFootprint(img);
    if (!footprint) return;
    var native = footprint.native;
    var applyCrop = editorPreviewAppliesCrop();
    var screenSize = footprint.screenSize;
    var radius = footprint.radius;
    var softness = Number(/** @type {HTMLInputElement} */ (document.getElementById('maskBrushSoftness')).value) / 100;
    var strength = Number(/** @type {HTMLInputElement} */ (document.getElementById('maskBrushStrength')).value) / 100;
    var canvas = /** @type {HTMLCanvasElement} */ (document.getElementById('maskBrushCanvas'));
    canvas.width = Math.ceil(rect.width); canvas.height = Math.ceil(rect.height);
    canvas.style.width = rect.width + 'px'; canvas.style.height = rect.height + 'px';
    canvas.style.display = '';
    canvas.style.opacity = String(0.65 * strength);
    maskBrush.erase = event.altKey;
    maskBrush.pointer = {x: event.clientX, y: event.clientY};
    maskBrush.stroke = {pointerId: event.pointerId, mode: event.altKey ? 'subtract' : maskBrush.mode,
      rect: rect, recipe: recipe, applyCrop: applyCrop, native: native,
      radius: radius, screenSize: screenSize, points: [], softness: softness, strength: strength,
      sourceKind: img.dataset.previewSourceKind, optics: maskBrushOptics(recipe)};
    wrap.setPointerCapture(event.pointerId);
    addMaskBrushPoint(event);
    syncMaskBrushButtons();
  }, true);
  wrap.addEventListener('pointermove', function(event) {
    maskBrush.pointer = {x: event.clientX, y: event.clientY};
    maskBrush.erase = event.altKey;
    updateMaskBrushCursor();
    if (!maskBrush.stroke || maskBrush.stroke.pointerId !== event.pointerId) return;
    event.preventDefault(); event.stopImmediatePropagation(); addMaskBrushPoint(event);
  }, true);
  wrap.addEventListener('pointerleave', function() {
    maskBrush.pointer = null; updateMaskBrushCursor();
  });
  wrap.addEventListener('scroll', updateMaskBrushCursor);
  window.addEventListener('resize', updateMaskBrushCursor);
  /** @type {('pointerup'|'pointercancel'|'lostpointercapture')[]} */ (['pointerup', 'pointercancel', 'lostpointercapture']).forEach(function(type) {
    wrap.addEventListener(type, finishMaskBrush, true);
  });
  document.addEventListener('keydown', function(event) {
    if (!maskBrush.mode) return;
    // Escape finishes painting even from a text field; an open dialog still
    // owns Escape. Ignore only the focus target when checking that boundary.
    if (event.key === 'Escape' && editorHistoryOwnsEvent({target: null})) {
      cancelMaskBrush(); event.preventDefault(); event.stopImmediatePropagation();
      return;
    }
    if (!editorHistoryOwnsEvent(event)) return;
    if (event.key === 'Alt') { maskBrush.erase = true; updateMaskBrushCursor(); }
    if (event.code === 'Space') /** @type {HTMLElement} */ (document.getElementById('maskBrushCursor')).hidden = true;
    if (event.metaKey || event.ctrlKey || event.altKey || maskBrush.stroke || maskBrush.busy) return;
    if (event.key === '[' || event.key === ']') {
      var size = /** @type {HTMLInputElement} */ (document.getElementById('maskBrushSize'));
      size.value = String(Math.max(Number(size.min), Math.min(Number(size.max), Number(size.value) + (event.key === '[' ? -4 : 4))));
      updateMaskBrushControls();
      event.preventDefault(); event.stopImmediatePropagation();
    }
  }, true);
  document.addEventListener('keyup', function(event) {
    if (event.key === 'Alt') { maskBrush.erase = false; updateMaskBrushCursor(); }
    if (event.code === 'Space') setTimeout(updateMaskBrushCursor, 0);
  }, true);
  window.addEventListener('blur', function() {
    maskBrush.erase = false; maskBrush.pointer = null;
    if (maskBrush.stroke) cancelMaskBrush();
    else updateMaskBrushCursor();
  });
}
