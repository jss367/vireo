// Histogram feedback, render sizes, and preview, histogram, and mask scheduling.
// ES module.

import { clampCrop, ensureCrop, isFullCrop } from './crop-geometry.js';
import { renderCropBox } from './crop.js';
import { refreshMaskOverlay } from './local-adjustments.js';
import { lensProfileSourcePending, loadPreviewSource, syncLensProfileControls } from './optics.js';
import { previewRecipe, previewRecipeFor } from './recipe.js';
import { safeFetch } from './shared.js';
import { state, updateFeedbackControls } from './state.js';
import {
  applyEditorZoom, editorClampCustomZoomToFit, editorFitZoomPercent, editorNativeRecipeDimensions,
  editorPreviewAppliesCrop, editorZoomRecipe, rememberRefinedFrame, updateEditorZoomControl,
} from './zoom.js';

export function clearHistogramFeedback() {
  var canvas = /** @type {HTMLCanvasElement} */ (document.getElementById('histogramCanvas'));
  var ctx = canvas ? canvas.getContext('2d') : null;
  if (ctx) {
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    ctx.fillStyle = '#0f1113';
    ctx.fillRect(0, 0, canvas.width, canvas.height);
  }
  ['shadow', 'highlight'].forEach(function(kind) {
    var value = /** @type {HTMLElement} */ (document.getElementById(kind + 'ClipValue'));
    var chip = /** @type {HTMLElement} */ (document.getElementById(kind + 'ClipChip'));
    if (value) value.textContent = '--';
    if (chip) chip.classList.remove('warning');
  });
}

export function updateHistogramFeedback() {
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  var canvas = /** @type {HTMLCanvasElement} */ (document.getElementById('histogramCanvas'));
  if (!img || !canvas || !img.complete || !img.naturalWidth || !img.naturalHeight) {
    clearHistogramFeedback();
    return;
  }
  var ctx = canvas.getContext('2d');
  if (!ctx) return;

  // Sample only the active crop so the histogram and clip readouts describe
  // the frame the user is keeping — the preview render is uncropped, and a
  // blown sky the user already cropped away must not keep warning about
  // highlight clipping.
  var crop = editorPreviewAppliesCrop()
    ? {x: 0, y: 0, w: 1, h: 1}
    : (state.showBefore
      ? clampCrop(Object.assign({x: 0, y: 0, w: 1, h: 1}, state.savedRecipe.crop || {}))
      : ensureCrop(state.recipe));
  var sx = 0, sy = 0;
  var sW = img.naturalWidth, sH = img.naturalHeight;
  if (!isFullCrop(crop)) {
    sx = Math.max(0, Math.round((Number(crop.x) || 0) * img.naturalWidth));
    sy = Math.max(0, Math.round((Number(crop.y) || 0) * img.naturalHeight));
    sW = Math.max(1, Math.round((Number(crop.w) || 1) * img.naturalWidth));
    sH = Math.max(1, Math.round((Number(crop.h) || 1) * img.naturalHeight));
  }
  var sample = document.createElement('canvas');
  var maxSample = 180;
  var scale = Math.min(1, maxSample / Math.max(sW, sH));
  sample.width = Math.max(1, Math.round(sW * scale));
  sample.height = Math.max(1, Math.round(sH * scale));
  var sampleCtx = sample.getContext('2d', { willReadFrequently: true });
  if (!sampleCtx) return;
  try {
    sampleCtx.drawImage(img, sx, sy, sW, sH, 0, 0, sample.width, sample.height);
    var data = sampleCtx.getImageData(0, 0, sample.width, sample.height).data;
  } catch (_) {
    clearHistogramFeedback();
    return;
  }

  /** @type {number[]} */ var bins = new Array(64).fill(0);
  var clippedLow = 0;
  var clippedHigh = 0;
  var total = Math.max(1, sample.width * sample.height);
  for (var i = 0; i < data.length; i += 4) {
    var r = data[i] || 0;
    var g = data[i + 1] || 0;
    var b = data[i + 2] || 0;
    var luma = 0.2126 * r + 0.7152 * g + 0.0722 * b;
    var bin = Math.min(63, Math.floor(luma / 4)); bins[bin] = (bins[bin] || 0) + 1;
    if (luma <= 3) clippedLow += 1;
    if (r >= 253 || g >= 253 || b >= 253) clippedHigh += 1;
  }

  var style = getComputedStyle(document.documentElement);
  var muted = style.getPropertyValue('--text-muted').trim() || '#7d8790';
  var accent = style.getPropertyValue('--accent').trim() || '#70c7ba';
  var warning = style.getPropertyValue('--warning').trim() || '#f0b84f';
  ctx.clearRect(0, 0, canvas.width, canvas.height);
  ctx.fillStyle = '#0f1113';
  ctx.fillRect(0, 0, canvas.width, canvas.height);
  ctx.strokeStyle = 'rgba(255,255,255,0.08)';
  ctx.lineWidth = 1;
  for (var gx = 0; gx <= 4; gx++) {
    var x = Math.round((canvas.width - 1) * gx / 4) + 0.5;
    ctx.beginPath();
    ctx.moveTo(x, 0);
    ctx.lineTo(x, canvas.height);
    ctx.stroke();
  }
  var maxBin = Math.max.apply(Math, bins);
  var barW = canvas.width / bins.length;
  for (var bi = 0; bi < bins.length; bi++) {
    var h = maxBin ? Math.round(((bins[bi] || 0) / maxBin) * (canvas.height - 8)) : 0;
    ctx.fillStyle = bi < 2 || bi > 61 ? warning : accent;
    ctx.globalAlpha = bi < 2 || bi > 61 ? 0.82 : 0.62;
    ctx.fillRect(Math.floor(bi * barW), canvas.height - h, Math.ceil(barW), h);
  }
  ctx.globalAlpha = 1;
  ctx.fillStyle = muted;
  ctx.font = '10px system-ui, -apple-system, sans-serif';
  ctx.fillText('0', 6, canvas.height - 6);
  ctx.fillText('255', canvas.width - 24, canvas.height - 6);

  /** @param {string} kind @param {number} count */ function setClip(kind, count) {
    var pct = count * 100 / total;
    var value = /** @type {HTMLElement} */ (document.getElementById(kind + 'ClipValue'));
    var chip = /** @type {HTMLElement} */ (document.getElementById(kind + 'ClipChip'));
    if (value) value.textContent = '~' + pct.toFixed(pct < 1 ? 2 : 1) + '% clipped';
    if (chip) chip.classList.toggle('warning', pct >= 1);
  }
  setClip('shadow', clippedLow);
  setClip('highlight', clippedHigh);
}

/** @param {number} percent */ function editorRenderSizeForPercent(percent) {
  var dims = editorNativeRecipeDimensions(
    editorZoomRecipe() || {}, editorPreviewAppliesCrop()
  );
  var native = dims ? Math.max(dims.width, dims.height) : 0;
  if (!native) return percent >= 100 ? 3840 : 1920;
  var requested = native * Math.min(100, percent) / 100;
  requested = Math.ceil(Math.max(1920, requested) / 256) * 256;
  // A normalized crop can produce a fractional native long edge (for
  // example 800 * 0.333 = 266.4), but the preview endpoint accepts only an
  // integer size. Round upward so 100% never requests fewer source pixels
  // than the cropped native frame needs.
  return Math.max(1, Math.ceil(Math.min(16384, native, requested)));
}

export function editorFitRenderSize() {
  return editorRenderSizeForPercent(editorFitZoomPercent());
}

export function previewRenderSize() {
  // Request enough source pixels for the displayed Fit or custom scale,
  // reaching the native source at 100% and reusing it above 100%. Sizes are
  // bucketed so moving one slider pixel does not create a new server render.
  var percent = state.zoomMode === 'fit'
    ? editorFitZoomPercent()
    : state.zoomPercent;
  return editorRenderSizeForPercent(percent);
}

/** @param {string} message */
function setPreviewStatus(message, rendering = false) {
  const status = /** @type {HTMLElement} */ (document.getElementById('previewStatus'));
  status.classList.toggle('rendering', rendering);
  status.textContent = message;
}

/** @param {EditorPreviewRequest} request */
function showPreviewProgress(request) {
  setPreviewStatus(request.interactive ? 'Rendering quick preview…' : 'Refining preview…', true);
}

/** @param {HTMLImageElement} img */ function previewStatusText(img) {
  // At and above 100% the render size is the whole point of the view — state
  // the delivered dimensions rather than implying "100%" on its own.
  var suffix = state.zoomMode !== 'fit' && state.zoomPercent >= 99.5 &&
    img && img.naturalWidth
    ? ' (' + img.naturalWidth + '×' + img.naturalHeight + ' render)'
    : '';
  return (state.showBefore
    ? 'Preview is showing the saved recipe'
    : 'Preview uses the current unsaved recipe') + suffix;
}

// Keep one render in flight and one replaceable request. Dragging never builds
// an unbounded server queue, and obsolete pixels never replace the visible photo.
// `timeoutMs` is the deadline of each dispatched image.
/** @type {{active:EditorPreviewRequest|null;pending:EditorPreviewRequest|null;timeoutMs:number}} */ export var editorPreviewQueue = {active: null, pending: null, timeoutMs: 60000};
// A fresh random id per page keeps two tabs on the same photo independent.
export var editorPreviewSession = Array.from(crypto.getRandomValues(new Uint8Array(16)), function(value) {
  return value.toString(16).padStart(2, '0');
}).join('');
var editorPreviewServerSequence = 0;
// Keep at most the other side of a section comparison. Switching back
// can reuse its decoded pixels and render receipt, even at 100% zoom.
/** @type {HTMLImageElement|null} */
let comparisonFrame = null;

function cancelServerPreview() {
  safeFetch('/api/edit-preview/cancel', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, keepalive: true,
    body: JSON.stringify({session: editorPreviewSession, sequence: ++editorPreviewServerSequence}),
  }, {toast: false}).catch(function() { /* the next render also fences older work */ });
}

/** @param {boolean} notifyServer */ function detachEditorPreview(notifyServer) {
  var active = editorPreviewQueue.active;
  if (!active) return;
  editorPreviewQueue.active = null;
  clearTimeout(active.timeout);
  active.listeners?.abort();
  active.image?.removeAttribute('src');
  if (notifyServer) cancelServerPreview();
}

// Leaving the page cancels the render the server is still working on.
export function bindPreviewPageHide() {
  window.addEventListener('pagehide', function() { cancelEditorPreview({abortActive: true}); });
}
var EDITOR_INTERACTIVE_SIZE = 1024;
var EDITOR_PREVIEW_INTERVAL = 60;
var EDITOR_REFINE_DELAY = 300;

function hidePreviewRetry() {
  /** @type {HTMLButtonElement} */ (document.getElementById('previewRetryBtn')).hidden = true;
}

export function retryEditorPreview() {
  if (state.loading || !state.photoId) return;
  if (lensProfileSourcePending(previewRecipe())) delete /** @type {HTMLImageElement} */ (document.getElementById('editorImg')).dataset.previewUrl;
  cancelEditorPreview({abortActive: true});
  updatePreview();
}

/** @param {{abortActive?:boolean}=} options */ export function cancelEditorPreview(options) {
  state.previewSeq++;
  clearTimeout(state.previewTimer ?? undefined);
  clearTimeout(state.previewRefineTimer ?? undefined);
  state.previewTimer = null;
  state.previewRefineTimer = null;
  editorPreviewQueue.pending = null;
  hidePreviewRetry();
  if (options && options.abortActive) {
    if (editorPreviewQueue.active) setPreviewStatus('');
    comparisonFrame = null;
    detachEditorPreview(true);
  }
}

/** @param {EditorPreviewRequest} request @param {HTMLImageElement} image */ function presentEditorPreview(request, image) {
  hidePreviewRetry();
  var old = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  if (old !== image) {
    // Move the decoded element into the document: assigning its URL to the old
    // element could fetch/render the same uncached recipe a second time.
    Array.from(old.attributes).forEach(function(attr) {
      if (attr.name !== 'src' && !attr.name.startsWith('data-preview-')) image.setAttribute(attr.name, attr.value);
    });
    old.replaceWith(image);
  }
  image.dataset.previewUrl = request.url;
  if (request.serverSequence !== undefined) image.dataset.previewServerSequence = String(request.serverSequence);
  var status = previewStatusText(image);
  if (request.interactive) status = 'Quick preview — detail will refine when editing pauses';
  setPreviewStatus(status);
  if (!request.interactive) rememberRefinedFrame();
  applyEditorZoom();
  updateEditorZoomControl();
  renderCropBox();
  updateHistogramFeedback();
  refreshMaskOverlay();
  syncLensProfileControls();
  loadPreviewSource(request, image);
  // Bounded, in-memory timing samples for the browser benchmark. No photo
  // identifiers, recipes, or pixels are retained in the measurements.
  state.previewTimings.push({
    interactive: request.interactive,
    requestedSize: request.size,
    elapsedMs: performance.now() - request.started,
  });
  if (state.previewTimings.length > 100) state.previewTimings.shift();
  if (!request.interactive && state.zoomMode === 'fit' &&
      previewRenderSize() !== request.size) schedulePreview();
}

function pumpEditorPreview() {
  if (editorPreviewQueue.active || !editorPreviewQueue.pending) return;
  var request = editorPreviewQueue.pending;
  editorPreviewQueue.pending = null;
  var image = new Image();
  request.image = image;
  // The load and error listeners leave with the request: aborting detaches both.
  var listeners = new AbortController();
  request.listeners = listeners;
  editorPreviewQueue.active = request;
  hidePreviewRetry();
  /** @param {boolean} ok @param {boolean=} timedOut */ function finish(ok, timedOut) {
    clearTimeout(request.timeout);
    listeners.abort();
    // An obsolete event must not clear the next photo's active request.
    if (editorPreviewQueue.active !== request) return;
    editorPreviewQueue.active = null;
    if (timedOut) { image.removeAttribute('src'); cancelServerPreview(); }
    if (request.seq === state.previewSeq && !state.loading) {
      if (ok) presentEditorPreview(request, image);
      else {
        setPreviewStatus(timedOut ? 'Preview timed out. Retry or keep editing.' :
          'Could not render preview. Retry or keep editing.');
        /** @type {HTMLButtonElement} */ (document.getElementById('previewRetryBtn')).hidden = false;
        clearHistogramFeedback();
      }
    }
    if (!ok && editorPreviewQueue.pending) {
      showPreviewProgress(editorPreviewQueue.pending);
    }
    pumpEditorPreview();
  }
  image.addEventListener('load', function() { finish(true); }, {signal: listeners.signal});
  image.addEventListener('error', function() { finish(false); }, {signal: listeners.signal});
  // Bound the lifetime of the actual request, even if newer input reuses it.
  // A timeout releases the slot for the latest queued edit, with no retry loop.
  request.timeout = setTimeout(function() { finish(false, true); }, editorPreviewQueue.timeoutMs);
  request.serverSequence = ++editorPreviewServerSequence;
  image.src = request.url + '&preview_session=' + editorPreviewSession +
    '&preview_seq=' + request.serverSequence;
}

/** @param {{scheduled?:boolean;interactive?:boolean;started?:number|null;comparison?:boolean}=} options */ export function updatePreview(options) {
  if (!state.photoId || state.loading) return;
  options = options || {};
  if (!options.scheduled) cancelEditorPreview();
  editorClampCustomZoomToFit();
  updateFeedbackControls();
  var applyCrop = editorPreviewAppliesCrop();
  var recipe = state.showBefore
    ? previewRecipeFor(state.savedRecipe, applyCrop)
    : previewRecipe();
  var targetSize = previewRenderSize();
  var size = options.interactive ? Math.min(EDITOR_INTERACTIVE_SIZE, targetSize) : targetSize;
  var url = '/photos/' + state.photoId + '/edit-preview?size=' + size +
    '&apply_crop=' + (applyCrop ? '1' : '0') +
    '&recipe=' + encodeURIComponent(JSON.stringify(recipe));
  var request = {
    url: url, size: size, seq: state.previewSeq,
    interactive: size < targetSize,
    started: options.started || performance.now(),
  };
  var img = /** @type {HTMLImageElement} */ (document.getElementById('editorImg'));
  if (!options.comparison) comparisonFrame = null;
  if (options.comparison && img.dataset.previewUrl !== url) {
    const other = comparisonFrame;
    comparisonFrame = img;
    if (other?.dataset.previewUrl === url) img = other;
  }
  if ((img.dataset.previewUrl || img.getAttribute('src')) === url && img.complete && img.naturalWidth) {
    // Reusing the displayed result also supersedes any slower in-flight tier.
    // Keep the timers: reusing a quick preview must still allow refinement.
    // The reused request carries the post-bump seq so a delayed source-status
    // receipt (loadPreviewSource) still matches state.previewSeq when it
    // lands; a newer edit after this point bumps the seq again and rejects it.
    state.previewSeq++;
    request.seq = state.previewSeq;
    editorPreviewQueue.pending = null;
    detachEditorPreview(true);
    presentEditorPreview(request, img);
    return;
  }
  showPreviewProgress(request);
  // Identical active requests can serve a newer revision without re-rendering.
  if (editorPreviewQueue.active && editorPreviewQueue.active.url === url) {
    Object.assign(editorPreviewQueue.active, request);
    editorPreviewQueue.pending = null;
  } else {
    editorPreviewQueue.pending = request;
    // Preserve a quick tier for the same input while refinement queues. A
    // genuinely newer edit replaces both the browser request and server work.
    if (editorPreviewQueue.active && editorPreviewQueue.active.seq !== request.seq) {
      detachEditorPreview(false);
    }
    pumpEditorPreview();
  }
}

export function schedulePreview() {
  hidePreviewRetry();
  state.previewSeq++; // invalidate at input time, before either timer fires
  state.previewInputAt = performance.now();
  editorPreviewQueue.pending = null;
  // Throttle the quick tier: a continuous drag still gets intermediate frames.
  if (!state.previewTimer) {
    state.previewTimer = setTimeout(function() {
      state.previewTimer = null;
      updatePreview({interactive: true, scheduled: true, started: state.previewInputAt});
    }, EDITOR_PREVIEW_INTERVAL);
  }
  clearTimeout(state.previewRefineTimer ?? undefined);
  state.previewRefineTimer = setTimeout(function() {
    state.previewRefineTimer = null;
    updatePreview({scheduled: true, started: state.previewInputAt});
  }, EDITOR_REFINE_DELAY);
}

export function scheduleHistogramRefresh() {
  // Debounced histogram/clip-readout resample for crop-only edits, which
  // don't re-render the preview: the readouts sample inside the crop, so a
  // crop drag changes what they should report even though the pixels on
  // screen are unchanged.
  if (state.histogramTimer) clearTimeout(state.histogramTimer);
  state.histogramTimer = setTimeout(function() {
    state.histogramTimer = null;
    updateHistogramFeedback();
  }, 140);
}

export function scheduleMaskOverlayRefresh() {
  // Debounced counterpart to schedulePreview() for crop-only edits that
  // don't schedule a preview: /edit-mask-preview reads the current crop
  // to compute the saved-render feather scale, so dragging/resetting/
  // changing crop aspect changes the halo the overlay is meant to show.
  // Without this the visible mask lags until an unrelated slider or zoom
  // forces a reload.
  if (state.maskOverlayTimer) clearTimeout(state.maskOverlayTimer);
  state.maskOverlayTimer = setTimeout(function() {
    state.maskOverlayTimer = null;
    refreshMaskOverlay();
  }, 140);
}
