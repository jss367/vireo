// Group Review thumbnail sizing, transforms, pan, and loupe interaction.
// ES module.

import { focusBurstFrame, inComparisonGrid } from './group-comparison.js';
import {
  _grmEnsureSelectedIds, grmRefreshSelectedLoupe, grmSelect, _grmVisibleItems, renderGroupModal,
} from './group-render.js';
import { GRM_RES_STOPS, grmApplyLoupeZoom, grmResolutionIdx } from './group-resolution.js';
import { grmState } from './group-session.js';
import { _lbRecipeHasGeometricEdit, safeFetch } from './shared.js';
import { requireReviewValue } from './state.js';

/* --- Loupe zoom/pan ---
 *
 * The resolution slider drives the zoom: each stop scales cards so one
 * source pixel maps to one display pixel (1:1) at that resolution.
 * Mouse wheel is a fine-tune multiplier on top.
 */

// Pair and single views fill the available space without changing grid density.
/** @type {{width: number, height: number} | null} */
let comparisonSize = null;

/** @param {{width: number, height: number} | null} size */
export function grmSetComparisonSize(size) {
  if (comparisonSize?.width === size?.width && comparisonSize?.height === size?.height) return false;
  comparisonSize = size;
  const strip = /** @type {HTMLElement} */ (document.getElementById('grmCandidates'));
  strip.style.setProperty('--grm-card-w', size ? size.width + 'px' : '');
  strip.style.setProperty('--grm-card-h', size ? size.height + 'px' : '');
  return true;
}

export var GRM_CARD_W = 180;
export var GRM_CARD_H = 120;
let autoGrid = true;
var GRM_THUMB_STORAGE_KEY = 'vireo.burstReviewThumbSize';

// The zoom, pan and drag state of the open Group Review. group-session.js
// resets it when a review opens or closes and group-resolution.js writes the
// loupe zoom, so it is one exported object.
/** @type {ReviewGroupView} */
export var grmView = {
  zoomMultiplier: 1,   // wheel fine-tune on top of the 1:1 base scale
  loupeZoomLevel: 1,
  loupeOneToOne: false,
  loupePendingOneToOne: false,
  loupeLocked: false,
  lastHoverX: null,    // last cursor x% on the loupe (null = no hover yet)
  lastHoverY: null,
  // Per-photo pan offsets, in pre-scale CSS pixels. Because the transform is
  // `scale(s) translate(tx, ty)`, the translate lives in the unscaled coordinate
  // space — so offsets stay correct as the shared zoom changes between frames.
  offsets: {},
  dragging: null,
  loupeAlignDragging: null,
  suppressNextClick: false,
  suppressLoupeClick: false,
  // "Center on eyes": every card with a detected eye pans so its eye sits at
  // the card's centre, and the hover is pinned at the centre so each card shows
  // its own eye zoomed. The pan is derived from the eye's 0-1 position at
  // transform time (not stored in `offsets`), so it survives resolution
  // changes; manual drags still add on top to correct a misplaced detection.
  eyeAlign: false,
};
/** @type {{items: ReviewPhoto[] | null; size: number; byId: Record<string,ReviewPhoto>}} */ var _grmEyePhotoIndex = { items: null, size: 0, byId: {} };

function _grmInitialThumbSize() {
  try {
    var stored = parseInt(window.localStorage.getItem(GRM_THUMB_STORAGE_KEY) || '', 10);
    if (stored) {
      autoGrid = false;
      return Math.max(100, Math.min(480, stored));
    }
  } catch(e) {}
  return 180;
}

/** @param {number | string} value @param {boolean} [persist] */
export function grmSetThumbSize(value, persist) {
  var size = Number(value);
  if (!size) size = 180;
  size = Math.max(100, Math.min(480, size));
  GRM_CARD_W = size;
  GRM_CARD_H = Math.round(size * 2 / 3);
  var overlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
  if (overlay) {
    overlay.style.setProperty('--grm-card-w', GRM_CARD_W + 'px');
    overlay.style.setProperty('--grm-card-h', GRM_CARD_H + 'px');
  }
  var slider = /** @type {HTMLInputElement} */ (document.getElementById('grmThumbSizeSlider'));
  if (slider) slider.value = String(GRM_CARD_W);
  var label = /** @type {HTMLElement} */ (document.getElementById('grmThumbSizeVal'));
  if (label) label.textContent = GRM_CARD_W + 'px';
  if (persist !== false) {
    autoGrid = false;
    try { window.localStorage.setItem(GRM_THUMB_STORAGE_KEY, String(GRM_CARD_W)); } catch(e) {}
  }
  document.getElementById('grmAutoSize')?.setAttribute('aria-pressed', String(autoGrid));
  grmApplyCardTransforms();
}

export function grmUseAutoSize() {
  autoGrid = true;
  try { window.localStorage.removeItem(GRM_THUMB_STORAGE_KEY); } catch(e) {}
  document.getElementById('grmAutoSize')?.setAttribute('aria-pressed', 'true');
}

/** @param {HTMLElement} scroll @param {number} count */
export function grmFitGrid(scroll, count) {
  if (!autoGrid || !count) return;
  // Find the largest 3:2 image that fits all rows. Reserve space for borders,
  // metadata, votes, gaps and outer padding. Very large sets scroll vertically.
  const width = scroll.clientWidth - 14;
  const height = scroll.clientHeight - 14;
  const maxColumns = Math.min(count, Math.max(1, Math.floor(width / 114)));
  let size = 100;
  for (let columns = 1; columns <= maxColumns; columns++) {
    const rows = Math.ceil(count / columns);
    const available = height / rows;
    const regular = (available - 66) * 1.5;
    // Compact cards drop the 20px metadata line to keep votes visible.
    const compact = Math.min(128, (available - 46) * 1.5);
    const tile = Math.min(width / columns - 14, Math.max(regular, compact));
    size = Math.max(size, Math.floor(tile));
  }
  size = Math.min(480, size);
  if (size !== GRM_CARD_W) grmSetThumbSize(size, false);
}

// Compute the served image's natural dimensions for the current resolution
// slider stop. The browser will lay the <img> out at exactly these CSS
// pixels, so the transform-scale layer is rasterized at full source size
// instead of upscaled from a tiny tile (the WKWebView quality bug).
//
// Returns expected dims; on image load `grmCardImgLoaded` reconciles against
// the actual `naturalWidth/Height` (which can differ for NEFs that fall back
// to an embedded JPEG of a different size).
/** @param {ReviewPhoto | null | undefined} photo */
export function grmNaturalDims(photo) {
  var stop = GRM_RES_STOPS[grmResolutionIdx];
  // Sensible defaults when photo dims are unknown — match the historical
  // 3:2 cover-fit so the card still looks right before metadata loads.
  var W = (photo && photo.width) ? photo.width : 1800;
  var H = (photo && photo.height) ? photo.height : 1200;
  if (requireReviewValue(stop).kind !== 'original') {
    var longest = Math.max(W, H);
    if (longest > requireReviewValue(stop).size) {
      var r = requireReviewValue(stop).size / longest;
      W = Math.round(W * r);
      H = Math.round(H * r);
    }
  }
  return { w: W, h: H };
}

// Cover-fit scale for one card: the smallest scale at which the image still
// covers the current thumbnail viewport.
/** @param {HTMLElement} card */
function grmCardCoverFit(card) {
  var W = parseFloat(card.dataset.natW || '') || GRM_CARD_W;
  var H = parseFloat(card.dataset.natH || '') || GRM_CARD_H;
  return Math.max((comparisonSize?.width ?? GRM_CARD_W) / W, (comparisonSize?.height ?? GRM_CARD_H) / H);
}

/** @param {HTMLElement} card */
function _grmCardDisplayedScale(card) {
  return _grmComputeCardTransform(card).scale;
}

// Effective max for `grmView.zoomMultiplier`. Since the <img> is laid out at
// natural source size, the multiplier IS the source-to-CSS pixel ratio:
// multiplier=1 → 1:1 source-to-CSS, multiplier=DPR → 1:1 source-to-DEVICE
// (true pixel-peep on a Retina display). Allow a little headroom past that.
function grmMaxZoomMultiplier() {
  var dpr = window.devicePixelRatio || 1;
  return Math.max(3, dpr * 2);
}

// Effective floor for `grmView.zoomMultiplier`: the smallest coverFit across all
// currently-visible burst cards. The hover formula floors per-card at each
// card's own coverFit, so once the multiplier reaches the minimum coverFit
// every card is already at cover-fit and further wheel-down would be a
// dead no-op. A high-resolution photo can have a very small coverFit,
// well below the legacy 0.33 floor.
function grmMinZoomMultiplier() {
  var cards = /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#grmOverlay .grm-card:not([hidden])'));
  var minCover = Infinity;
  for (var i = 0; i < cards.length; i++) {
    var cf = grmCardCoverFit(requireReviewValue(cards[i]));
    if (cf > 0 && cf < minCover) minCover = cf;
  }
  return isFinite(minCover) ? minCover : 0.33;
}

// Compute the transform for one card. Returns the CSS transform string and
// flags whether the user is in the zoomed (hover) state.
/** @param {HTMLElement} card */
function _grmComputeCardTransform(card) {
  var W = parseFloat(card.dataset.natW || '') || GRM_CARD_W;
  var H = parseFloat(card.dataset.natH || '') || GRM_CARD_H;
  const width = comparisonSize?.width ?? GRM_CARD_W;
  const height = comparisonSize?.height ?? GRM_CARD_H;
  // An unaligned center crop can look like a failed shot. Show the entire
  // frame when there is no reliable eye position for this photo.
  const fallback = grmView.eyeAlign && !_grmPhotoEye(_grmPhotoById(Number(card.dataset.photoId)));
  const hovering = grmView.lastHoverX != null && !fallback;
  const s = hovering ? Math.max(grmCardCoverFit(card), grmView.zoomMultiplier) : Math.min(width / W, height / H);
  var hx = hovering ? (requireReviewValue(grmView.lastHoverX) / 100) : 0.5;
  var hy = hovering ? (requireReviewValue(grmView.lastHoverY) / 100) : 0.5;
  var baseTx = hx * (width - W * s);
  var baseTy = hy * (height - H * s);
  var off = fallback ? { tx: 0, ty: 0 } : _grmCardOffset(card, W, H);
  // User pan offsets are stored in pre-scale (image-coordinate) CSS pixels,
  // so they translate by `off * s` in card-coordinate pixels after the scale.
  var tx = baseTx + off.tx * s;
  var ty = baseTy + off.ty * s;
  return {
    transform: 'translate(' + tx + 'px, ' + ty + 'px) scale(' + s + ')',
    scale: s,
    tx: tx,
    ty: ty,
    w: W,
    h: H,
    zoomed: hovering,
  };
}

// The photo's detected eye as 0-1 fractions of the displayed image, or null
// when there is none to align on. Eye keypoints are measured on the unedited
// (oriented) image, so a rotate/flip/crop recipe makes them meaningless here,
// the same rule that hides the loupe's eye marker.
/** @param {ReviewPhoto | null | undefined} photo */
function _grmPhotoEye(photo) {
  if (!photo || photo.eye_x == null || photo.eye_y == null) return null;
  if (_lbRecipeHasGeometricEdit(photo.edit_recipe)) return null;
  var x = Number(photo.eye_x);
  var y = Number(photo.eye_y);
  if (!isFinite(x) || !isFinite(y) || x < 0 || x > 1 || y < 0 || y > 1) return null;
  return { x: x, y: y };
}

/** @param {number | null} photoId */
function _grmPhotoById(photoId) {
  var items = grmState && grmState.items;
  if (!items) return null;
  if (_grmEyePhotoIndex.items !== items || _grmEyePhotoIndex.size !== items.length) {
    /** @type {Record<number,ReviewPhoto>} */ var byId = {};
    items.forEach(function(item) { byId[item.id] = item; });
    _grmEyePhotoIndex = { items: items, size: items.length, byId: byId };
  }
  return _grmEyePhotoIndex.byId[Number(photoId)] || null;
}

// Pan (pre-scale image pixels) that puts the card's eye at the hover anchor
// when the anchor is the card centre. Zero outside "Center on eyes" mode or
// for a photo with no usable eye.
/** @param {number | null} photoId @param {number} W @param {number} H */
function _grmEyeAlignOffset(photoId, W, H) {
  if (!grmView.eyeAlign) return { tx: 0, ty: 0 };
  var eye = _grmPhotoEye(_grmPhotoById(photoId));
  if (!eye) return { tx: 0, ty: 0 };
  return { tx: (0.5 - eye.x) * W, ty: (0.5 - eye.y) * H };
}

/** @param {HTMLElement} card @param {number} W @param {number} H */
function _grmCardOffset(card, W, H) {
  var manual = grmView.offsets[(card.dataset.photoId || '')] || { tx: 0, ty: 0 };
  var eye = _grmEyeAlignOffset(Number(card.dataset.photoId), W, H);
  return { tx: manual.tx + eye.tx, ty: manual.ty + eye.ty };
}

export function grmApplyCardTransforms() {
  /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#grmOverlay .grm-card')).forEach(function(card) {
    applyImageTransform(card);
  });
  grmUpdateSelectedEyeCrosshair();
  grmRefreshEyeAlignButton();
}

/** @param {HTMLElement} card */
function applyImageTransform(card) {
  var img = /** @type {HTMLImageElement} */ (card.querySelector('img'));
  if (!img) return;
  var t = _grmComputeCardTransform(card);
  img.style.transform = t.transform;
  var box = img.parentElement;
  if (box) {
    box.classList.toggle('zoomed', t.zoomed);
    box.classList.toggle('no-eye', grmView.eyeAlign && !t.zoomed);
  }
}

/** @param {HTMLElement} card */
function _grmApplyCardTransform(card) {
  applyImageTransform(card);
  if (grmState && String(card.dataset.photoId) === String(grmState.selected)) {
    grmUpdateSelectedEyeCrosshair();
  }
}

// Reconcile an `<img>`'s declared size against the dimensions the browser
// actually decoded. Some NEFs fall back to an embedded JPEG that differs
// from the stored width/height; the natural-size layout must use the truth
// or the rasterized layer will be the wrong resolution.
/** @param {HTMLImageElement} img */
export function grmCardImgLoaded(img) {
  if (!img || !img.naturalWidth || !img.naturalHeight) return;
  var card = /** @type {HTMLElement | null} */ (img.closest('.grm-card'));
  if (!card) return;
  var declaredW = parseFloat(card.dataset.natW || '') || 0;
  var declaredH = parseFloat(card.dataset.natH || '') || 0;
  if (img.naturalWidth !== declaredW || img.naturalHeight !== declaredH) {
    card.dataset.natW = String(img.naturalWidth);
    card.dataset.natH = String(img.naturalHeight);
    img.style.width = img.naturalWidth + 'px';
    img.style.height = img.naturalHeight + 'px';
    _grmApplyCardTransform(card);
  }
}

/** @param {number} x @param {number} y */
function grmPositionCrosshair(x, y) {
  var ch = /** @type {HTMLElement} */ (document.getElementById('grmCrosshairH'));
  var cv = /** @type {HTMLElement} */ (document.getElementById('grmCrosshairV'));
  if (ch) ch.style.top = y + '%';
  if (cv) cv.style.left = x + '%';
}

export function grmHideSelectedEyeCrosshair() {
  var marker = /** @type {HTMLElement} */ (document.getElementById('grmSelectedEyeCrosshair'));
  if (marker) marker.style.display = 'none';
  document.getElementById('grmCropRegion')?.setAttribute('hidden', '');
}

export function grmUpdateSelectedEyeCrosshair() {
  var marker = /** @type {HTMLElement} */ (document.getElementById('grmSelectedEyeCrosshair'));
  var box = /** @type {HTMLElement} */ (document.getElementById('grmLoupeImg'));
  var img = /** @type {HTMLImageElement} */ (document.getElementById('grmLoupePhoto'));
  if (!marker || !box || !img || !grmState || !grmState.selected) return;

  const eye = _grmPhotoEye(_grmPhotoById(grmState.selected));
  if (!eye || !img.complete || !img.naturalWidth || !img.naturalHeight) {
    grmHideSelectedEyeCrosshair();
    return;
  }

  // Project source coordinates through the inspector's contain fit and zoom.
  var boxW = box.clientWidth;
  var boxH = box.clientHeight;
  if (!boxW || !boxH) {
    grmHideSelectedEyeCrosshair();
    return;
  }
  var containScale = Math.min(
    boxW / img.naturalWidth,
    boxH / img.naturalHeight
  );
  var renderedW = img.naturalWidth * containScale;
  var renderedH = img.naturalHeight * containScale;
  var unzoomedX = (boxW - renderedW) / 2 + eye.x * renderedW;
  var unzoomedY = (boxH - renderedH) / 2 + eye.y * renderedH;
  var originX = ((grmView.lastHoverX == null ? 50 : grmView.lastHoverX) / 100) * boxW;
  var originY = ((grmView.lastHoverY == null ? 50 : grmView.lastHoverY) / 100) * boxH;
  const card = /** @type {HTMLElement | null} */ (document.querySelector(
    '#grmOverlay .grm-card[data-photo-id="' + grmState.selected + '"]'
  ));
  const crop = document.getElementById('grmCropRegion');
  const zoom = grmView.loupeZoomLevel;
  if (crop) {
    crop.hidden = !grmView.eyeAlign || !card;
    if (grmView.eyeAlign && card) {
      const region = grmVisibleRegionForCard(card);
      const x = (boxW - renderedW) / 2 + region.x / region.source_w * renderedW;
      const y = (boxH - renderedH) / 2 + region.y / region.source_h * renderedH;
      crop.style.left = originX + (x - originX) * zoom + 'px';
      crop.style.top = originY + (y - originY) * zoom + 'px';
      crop.style.width = region.w / region.source_w * renderedW * zoom + 'px';
      crop.style.height = region.h / region.source_h * renderedH * zoom + 'px';
    }
  }
  // During manual alignment the marker follows the pan. In eye mode the
  // rectangle shows the precise crop instead.
  const offset = grmView.offsets[grmState.selected] || { tx: 0, ty: 0 };
  const scale = card && !grmView.eyeAlign ? _grmCardDisplayedScale(card) : 0;
  marker.style.left = originX + (unzoomedX - originX) * zoom + offset.tx * scale + 'px';
  marker.style.top = originY + (unzoomedY - originY) * zoom + offset.ty * scale + 'px';
  marker.style.display = grmView.eyeAlign ? 'none' : 'block';
}

/** @param {MouseEvent} e */
export function grmLoupeToggleLock(e) {
  if (grmView.suppressLoupeClick) {
    grmView.suppressLoupeClick = false;
    return;
  }
  // Clicking the pinned loupe releases "Center on eyes" along with the pin,
  // then falls through to the ordinary unlock so the zoom follows the cursor.
  grmView.eyeAlign = false;
  grmView.loupeLocked = !grmView.loupeLocked;
  var ch = /** @type {HTMLElement} */ (document.getElementById('grmCrosshairH'));
  var cv = /** @type {HTMLElement} */ (document.getElementById('grmCrosshairV'));
  if (grmView.loupeLocked) {
    ch.style.background = 'rgba(255, 180, 50, 0.7)';
    cv.style.background = 'rgba(255, 180, 50, 0.7)';
  } else {
    ch.style.background = '';
    cv.style.background = '';
    grmLoupeMove(e);
  }
}

/** @type {number | null} */ var _grmHoverFrame = null;

export function grmCancelHoverFrame() {
  if (_grmHoverFrame !== null) cancelAnimationFrame(_grmHoverFrame);
  _grmHoverFrame = null;
}

/** @param {MouseEvent} e */
export function grmLoupeMove(e) {
  if (grmView.loupeAlignDragging) return;
  if (grmView.loupeLocked) return;

  var rect = /** @type {HTMLElement} */ (e.currentTarget).getBoundingClientRect();
  var x = ((e.clientX - rect.left) / rect.width) * 100;
  var y = ((e.clientY - rect.top) / rect.height) * 100;
  grmView.lastHoverX = x;
  grmView.lastHoverY = y;

  // Pointer events can outpace the display. Transform the whole comparison
  // strip once per frame, using the latest cursor position.
  if (_grmHoverFrame !== null) return;
  _grmHoverFrame = requestAnimationFrame(function() {
    _grmHoverFrame = null;
    grmPositionCrosshair(grmView.lastHoverX ?? 0, grmView.lastHoverY ?? 0);
    grmApplyLoupeZoom();
    grmApplyCardTransforms();
  });
}

function _grmSelectedOffsetTargets() {
  /** @type {number[]} */ var ids = [];
  if (grmState && grmState.selectedIds && grmState.selectedIds.size) {
    ids = Array.from(grmState.selectedIds);
  } else if (grmState && grmState.selected) {
    ids = [grmState.selected];
  }
  /** @type {Record<string,boolean>} */ var seen = {};
  return ids.map(function(pid) {
    var key = String(pid);
    if (seen[Number(key)]) return null;
    seen[Number(key)] = true;
    var targetCard = /** @type {HTMLElement | null} */ (document.querySelector('#grmOverlay .grm-card[data-photo-id="' + key + '"]'));
    if (!targetCard || targetCard.hidden || targetCard.querySelector('.no-eye')) return null;
    var cur = grmView.offsets[key] || grmView.offsets[pid] || { tx: 0, ty: 0 };
    return { card: targetCard, photoId: key, origTx: cur.tx, origTy: cur.ty };
  }).filter((target) => target !== null);
}

/** @param {MouseEvent} e */
export function grmLoupeMouseDown(e) {
  if (e.button !== 0) return;
  var targets = _grmSelectedOffsetTargets();
  if (!targets.length) return;
  grmView.loupeAlignDragging = {
    targets: targets,
    startX: e.clientX,
    startY: e.clientY,
    moved: false,
  };
  document.addEventListener('mousemove', grmLoupeMouseMove);
  document.addEventListener('mouseup', grmLoupeMouseUp);
  e.preventDefault();
}

/** @param {MouseEvent} e */
export function grmLoupeMouseMove(e) {
  if (!grmView.loupeAlignDragging) return;
  if ((e.buttons & 1) === 0) {
    grmLoupeMouseUp();
    return;
  }
  var dx = e.clientX - grmView.loupeAlignDragging.startX;
  var dy = e.clientY - grmView.loupeAlignDragging.startY;
  if (!grmView.loupeAlignDragging.moved && (Math.abs(dx) > 3 || Math.abs(dy) > 3)) {
    grmView.loupeAlignDragging.moved = true;
    var loupe = /** @type {HTMLElement} */ (document.getElementById('grmLoupeImg'));
    if (loupe) loupe.classList.add('align-dragging');
    grmView.loupeAlignDragging.targets.forEach(function(target) {
      target.card.classList.add('dragging');
    });
  }
  if (!grmView.loupeAlignDragging.moved) return;
  grmView.loupeAlignDragging.targets.forEach(function(target) {
    var scale = _grmCardDisplayedScale(target.card);
    var z = scale > 0.01 ? scale : 1;
    var newTx = target.origTx + dx / z;
    var newTy = target.origTy + dy / z;
    grmView.offsets[target.photoId] = { tx: newTx, ty: newTy };
    _grmApplyCardTransform(target.card);
    _grmUpdateIndicator(target.card);
  });
  e.preventDefault();
}

export function grmLoupeMouseUp() {
  if (!grmView.loupeAlignDragging) return;
  var moved = grmView.loupeAlignDragging.moved;
  grmView.loupeAlignDragging.targets.forEach(function(target) {
    target.card.classList.remove('dragging');
  });
  var loupe = /** @type {HTMLElement} */ (document.getElementById('grmLoupeImg'));
  if (loupe) loupe.classList.remove('align-dragging');
  document.removeEventListener('mousemove', grmLoupeMouseMove);
  document.removeEventListener('mouseup', grmLoupeMouseUp);
  grmView.loupeAlignDragging = null;
  if (moved) grmView.suppressLoupeClick = true;
  grmRefreshResetAllVisibility();
}

/** @param {WheelEvent} e */
export function grmLoupeZoom(e) {
  e.preventDefault();
  adjustZoom(e.deltaY < 0 ? 'in' : 'out');
}

/** @param {string} direction */
export function grmZoomFrames(direction) {
  if (!grmView.loupeLocked) pinCenter();
  adjustZoom(direction);
}

/** @param {string} direction */
function adjustZoom(direction) {
  const factor = direction === 'in' ? 1.25 : 0.8;
  grmView.zoomMultiplier = direction === 'reset' ? 1
    : Math.min(grmMaxZoomMultiplier(), Math.max(grmMinZoomMultiplier(), grmView.zoomMultiplier * factor));
  grmApplyLoupeZoom();
  grmApplyCardTransforms();
}

export function grmLoupeReset() {
  if (grmView.loupeLocked) return;
  if (grmView.dragging) return;
  if (grmView.loupeAlignDragging) return;
  grmCancelHoverFrame();
  grmView.lastHoverX = null;
  grmView.lastHoverY = null;
  // Re-apply transforms in their default (non-hovered, fitted, centered)
  // state. We can't just clear `style.transform` because the natural-size
  // <img> needs a scale-down transform at all times to fit the thumbnail box.
  grmApplyCardTransforms();
}

/* --- Per-photo pan (drag a thumbnail to nudge it within its panel) --- */

/** @param {MouseEvent} e @param {HTMLElement} card The card the press landed on. */
export function grmCardMouseDown(e, card) {
  if (e.button !== 0) return;
  var photoId = requireReviewValue(card).dataset.photoId || '';
  var selectedIds = _grmEnsureSelectedIds();
  // Find all pan targets in one pass even for a large burst. A frame
  // without an eye stays fitted until the user leaves eye alignment.
  const panSelection = selectedIds.has(Number(photoId));
  const candidates = e.altKey || panSelection
    ? Array.from(/** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#grmOverlay .grm-card:not([hidden])')))
    : [card];
  const targets = candidates.filter(el => {
    const id = Number(el.dataset.photoId);
    return (e.altKey || el === card || selectedIds.has(id)) && !el.querySelector('.no-eye');
  }).map(el => {
    const id = el.dataset.photoId || '';
    const offset = grmView.offsets[id] || { tx: 0, ty: 0 };
    return { card: el, photoId: id, origTx: offset.tx, origTy: offset.ty };
  });
  if (!targets.length) return;
  grmView.dragging = {
    card: card,
    photoId: photoId,
    targets: targets,
    startX: e.clientX,
    startY: e.clientY,
    moved: false,
  };
  document.addEventListener('mousemove', grmCardMouseMove);
  document.addEventListener('mouseup', grmCardMouseUp);
  e.preventDefault();
}

/** @param {MouseEvent} e */
function grmCardMouseMove(e) {
  if (!grmView.dragging) return;
  // If the primary button is no longer held (e.g. mouseup fired outside the
  // window and was missed), end the drag instead of continuing to mutate
  // offsets from passive cursor motion.
  if ((e.buttons & 1) === 0) {
    grmCardMouseUp(e);
    return;
  }
  var dx = e.clientX - grmView.dragging.startX;
  var dy = e.clientY - grmView.dragging.startY;
  if (!grmView.dragging.moved && (Math.abs(dx) > 3 || Math.abs(dy) > 3)) {
    grmView.dragging.moved = true;
    grmView.dragging.targets.forEach(function(target) { target.card.classList.add('dragging'); });
  }
  if (!grmView.dragging.moved) return;
  // Use each card's actual displayed scale so the same screen drag produces
  // the same visible pan on every selected photo, even across mixed sizes.
  grmView.dragging.targets.forEach(function(target) {
    var scale = _grmCardDisplayedScale(target.card);
    var z = scale > 0.01 ? scale : 1;
    var newTx = target.origTx + dx / z;
    var newTy = target.origTy + dy / z;
    grmView.offsets[target.photoId] = { tx: newTx, ty: newTy };
    _grmApplyCardTransform(target.card);
    _grmUpdateIndicator(target.card);
  });
}

/** @param {MouseEvent} e */
function grmCardMouseUp(e) {
  if (!grmView.dragging) return;
  var moved = grmView.dragging.moved;
  var card = grmView.dragging.card;
  grmView.dragging.targets.forEach(function(target) { target.card.classList.remove('dragging'); });
  document.removeEventListener('mousemove', grmCardMouseMove);
  document.removeEventListener('mouseup', grmCardMouseUp);
  grmView.dragging = null;
  // Only suppress the trailing click when the release is inside the dragged
  // card — that's the only case where a `click` fires on the card and needs
  // swallowing. Off-card releases produce no card click, so the flag would
  // otherwise eat the user's next real selection.
  if (moved && e && e.target && card.contains(/** @type {Node} */ (e.target))) {
    grmView.suppressNextClick = true;
  }
  grmRefreshResetAllVisibility();
}

/** @param {MouseEvent} e @param {number} photoId */
export function grmCardClick(e, photoId) {
  if (grmView.suppressNextClick) {
    grmView.suppressNextClick = false;
    return;
  }
  if (!inComparisonGrid()) return focusBurstFrame(photoId);
  var mode = e && (e.metaKey || e.ctrlKey) ? 'toggle' : (e && e.shiftKey ? 'range' : 'single');
  grmSelect(photoId, mode);
}

/** @param {MouseEvent} e @param {HTMLElement} card The card that was double-clicked. */
export function grmCardDblClick(e, card) {
  var photoId = requireReviewValue(card).dataset.photoId || '';
  if (!grmView.offsets[photoId]) return;
  delete grmView.offsets[photoId];
  _grmUpdateIndicator(card);
  _grmApplyCardTransform(card);
  grmRefreshResetAllVisibility();
  e.stopPropagation();
}

export function grmResetAllOffsets() {
  grmView.offsets = {};
  document.querySelectorAll('#grmOverlay .has-offset').forEach(card => card.classList.remove('has-offset'));
  grmRefreshResetAllVisibility();
  grmApplyCardTransforms();
}

function grmEyeAlignCounts() {
  var items = grmState && grmState.items ? _grmVisibleItems() : [];
  var withEye = items.filter(function(photo) { return !!_grmPhotoEye(photo); }).length;
  return { withEye: withEye, total: items.length };
}

export function grmToggleEyeAlign() {
  if (!grmState) return;
  if (grmView.eyeAlign) {
    grmFitFrames();
    return;
  }
  if (!grmEyeAlignCounts().withEye) return;
  grmView.eyeAlign = true;
  pinCenter();
  grmApplyLoupeZoom();
  grmApplyCardTransforms();
}

function pinCenter() {
  grmCancelHoverFrame();
  grmView.loupeLocked = true;
  grmView.lastHoverX = 50;
  grmView.lastHoverY = 50;
  grmPositionCrosshair(50, 50);
  _grmSetCrosshairLocked(true);
}

export function grmFitFrames() {
  grmCancelHoverFrame();
  grmView.zoomMultiplier = 1;
  grmView.eyeAlign = false;
  grmView.loupeLocked = false;
  grmView.lastHoverX = null;
  grmView.lastHoverY = null;
  _grmSetCrosshairLocked(false);
  grmApplyLoupeZoom();
  grmResetAllOffsets();
}

/** @param {boolean} locked */
export function _grmSetCrosshairLocked(locked) {
  var color = locked ? 'rgba(255, 180, 50, 0.7)' : '';
  var ch = /** @type {HTMLElement} */ (document.getElementById('grmCrosshairH'));
  var cv = /** @type {HTMLElement} */ (document.getElementById('grmCrosshairV'));
  if (ch) ch.style.background = color;
  if (cv) cv.style.background = color;
}

function grmRefreshEyeAlignButton() {
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('grmEyeAlignBtn'));
  if (!btn) return;
  const fit = grmView.lastHoverX == null;
  document.getElementById('grmFitFrames')?.setAttribute('aria-pressed', String(fit));
  const zoom = document.querySelector('#grmToolbar [data-zoom="reset"]');
  const label = fit ? 'Fit' : Math.round(grmView.zoomMultiplier * 100) + '%';
  if (zoom && zoom.textContent !== label) zoom.textContent = label;
  var counts = grmEyeAlignCounts();
  var missing = counts.total - counts.withEye;
  var text;
  var title;
  if (grmView.eyeAlign) {
    text = 'Centered on eyes \u00b7 ' + counts.withEye + ' of ' + counts.total;
    title = 'Each photo with a detected eye is zoomed on it. ' +
      (missing ? missing + ' without a usable eye position show the entire frame. ' : '') +
      'Click here or on the preview to release.';
  } else if (counts.withEye) {
    text = 'Center on eyes \u00b7 ' + counts.withEye + ' of ' + counts.total;
    title = 'Zoom every photo on its detected eye.' +
      (missing ? ' ' + missing + ' have no usable eye position (none detected, or a rotate/crop edit) and will show the entire frame.' : '');
  } else {
    text = 'Center on eyes \u00b7 no eyes detected';
    title = 'None of these photos has a detected eye position. Eye positions come from ' +
      'eye-focus detection in the pipeline (Settings), and are ignored on photos with a rotate/crop edit.';
  }
  if (btn.textContent !== text) btn.textContent = text;
  if (btn.title !== title) btn.title = title;
  btn.disabled = !grmView.eyeAlign && !counts.withEye;
  document.getElementById('grmLoupeImg')?.classList.toggle('eye-aligned', grmView.eyeAlign);
  btn.setAttribute('aria-pressed', grmView.eyeAlign ? 'true' : 'false');
}

/** @param {HTMLElement} card */
function grmVisibleRegionForCard(card) {
  var t = _grmComputeCardTransform(card);
  var scale = t.scale || 1;
  var W = t.w || (parseFloat(card.dataset.natW || '') || GRM_CARD_W);
  var H = t.h || (parseFloat(card.dataset.natH || '') || GRM_CARD_H);
  var left = -t.tx / scale;
  var top = -t.ty / scale;
  var right = left + ((comparisonSize?.width ?? GRM_CARD_W) / scale);
  var bottom = top + ((comparisonSize?.height ?? GRM_CARD_H) / scale);
  var x = Math.max(0, left);
  var y = Math.max(0, top);
  right = Math.min(W, right);
  bottom = Math.min(H, bottom);
  var w = right - x;
  var h = bottom - y;
  return {
    photo_id: Number(card.dataset.photoId),
    x: x,
    y: y,
    w: Math.max(1, w),
    h: Math.max(1, h),
    source_w: W,
    source_h: H,
  };
}

export async function grmCalculateBoxSharpness() {
  var cards = Array.from(/** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#grmOverlay .grm-card[data-photo-id]:not([hidden])')));
  if (!cards.length) return;
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('grmBoxSharpnessBtn'));
  if (btn) {
    btn.disabled = true;
    btn.textContent = 'Scoring...';
  }
  try {
    /** @type {{results?: {photo_id: number; sharpness?: number | null}[]}} */ var data = await safeFetch('/api/photos/sharpness/regions', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ regions: cards.map(grmVisibleRegionForCard) }),
    }, { toast: false });
    /** @type {Record<number,{photo_id: number; sharpness?: number | null}>} */ var byPhoto = {};
    (data.results || []).forEach(function(r) { byPhoto[r.photo_id] = r; });
    grmState.items.forEach(function(photo) {
      var r = byPhoto[photo.id];
      if (r) photo.box_sharpness = r.sharpness ?? null;
    });
    renderGroupModal();
    grmRefreshSelectedLoupe();
  } catch(e) {
    console.error('Box sharpness failed:', e);
  } finally {
    if (btn) {
      btn.disabled = false;
      btn.textContent = 'Score box sharpness';
    }
  }
}

/** @param {HTMLElement} card */
export function _grmUpdateIndicator(card) {
  var off = grmView.offsets[(card.dataset.photoId || '')];
  if (off && (off.tx !== 0 || off.ty !== 0)) {
    card.classList.add('has-offset');
  } else {
    card.classList.remove('has-offset');
  }
}

export function grmRefreshResetAllVisibility() {
  var hasAny = false;
  for (var k in grmView.offsets) {
    var o = grmView.offsets[k];
    if (o && (o.tx !== 0 || o.ty !== 0)) { hasAny = true; break; }
  }
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('grmResetAllOffsets'));
  if (btn) btn.classList.toggle('visible', hasAny);
}

export function restoreGroupReviewThumbSize() {
    GRM_CARD_W = _grmInitialThumbSize();
    GRM_CARD_H = Math.round(GRM_CARD_W * 2 / 3);
}

export function bindGroupReviewResize() {
    window.addEventListener('resize', grmUpdateSelectedEyeCrosshair);
}
