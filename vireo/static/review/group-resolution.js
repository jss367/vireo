// Group Review view state, thumbnail size, image resolution, and loupe zoom and 1:1.
// ES module.

import {
  _grmApplyAllCardTransforms, _grmApplyCardTransform, _grmCardCoverFit, _grmFinishSnap,
  grmUpdateSelectedEyeCrosshair,
} from './group-loupe.js';
import { grmState } from './group-session.js';
import { thumbnailUrl, vireoPreviewUrl } from './shared.js';

/**
 * The modal's zoom, pan-offset and drag state, written by the session, loupe
 * and card files as well as this one.
 * @type {ReviewGroupView}
 */
export var grmView = {
  // Multiplier above each card's cover-fit scale. 1 = cover-fit (no zoom);
  // values past 1 zoom in towards CSS 1:1 and beyond to device 1:1 on Retina.
  zoomLevel: 1, alignEyes: false, linkedZoom: 0,
  loupeLocked: false,
  // Per-photo pan offsets, in pre-scale CSS pixels (i.e. image-coordinate
  // pixels). Because we apply `translate(tx, ty) scale(s)` with offsets baked
  // into the translate as `off * s`, pans stay locked to the same pixel of
  // the underlying image as the shared zoom changes.
  offsets: {},
  dragging: null,
  loupeAlignDragging: null,
  suppressNextClick: false,
  suppressLoupeClick: false,
  // Latest cursor position over the loupe image (in %), used as the transform
  // origin when zoom is applied outside a mouse event (e.g. wheel after drag,
  // 1:1 snap, drag-induced re-apply). Initialized to centre so pre-hover zoom
  // actions still render sensibly.
  loupeLastX: 50,
  loupeLastY: 50,
  // Whether the loupe has received a real hover (vs. just the centre default).
  // Decides between cover-fit (no-hover) and zoom (hover) per card.
  loupeHovering: false,
  // True when grmSnapOneToOne is awaiting the selected card's natural dims
  // (the original image is still loading and may be EXIF-rotated relative to
  // stored item.width/height). grmCardImgLoaded finishes the snap once it
  // reconciles dims so the 1:1 zoom is computed against the axes the browser
  // actually paints.
  pendingSnap: false,
  loupeZoomLevel: 1,
  loupeOneToOne: false,
  loupePendingOneToOne: false,
};
// Card thumbnails default to 180px wide x 120px tall (3:2). The image inside
// is laid out at the served photo's natural pixel dimensions; transform-scale
// shrinks it to fit the current viewport.
export var GRM_CARD_W = 180;
export var GRM_CARD_H = 120;
var GRM_THUMB_STORAGE_KEY = 'vireo.burstReviewThumbSize';
var GRM_RES_STOPS = [
  { size: 400,  label: '400',      kind: 'thumb' },
  { size: 1920, label: '1920',     kind: 'preview' },
  { size: 3840, label: '4K',       kind: 'preview' },
  { size: 0,    label: 'Original', kind: 'original' }
];
export var grmResolutionIdx = 1;

function _grmInitialThumbSize() {
  try {
    var stored = parseInt(window.localStorage.getItem(GRM_THUMB_STORAGE_KEY) || '', 10);
    if (stored) return Math.max(100, Math.min(480, stored));
  } catch(e) { /* Storage can be disabled; the default applies. */ }
  return 180;
}

/** @param {number|string} value @param {boolean=} persist @param {number=} height */ export function grmSetThumbSize(value, persist, height) {
  var size = parseInt(String(value), 10);
  if (!size) size = 180;
  if (!height) size = Math.max(100, Math.min(480, size));
  GRM_CARD_W = size;
  GRM_CARD_H = height ?? Math.round(size * 2 / 3);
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
    try { window.localStorage.setItem(GRM_THUMB_STORAGE_KEY, String(GRM_CARD_W)); } catch(e) { /* Storage can be disabled; the choice still applies to this page. */ }
  }
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
}

GRM_CARD_W = _grmInitialThumbSize();
GRM_CARD_H = Math.round(GRM_CARD_W * 2 / 3);

/** @param {ReviewPrediction|number|string} photoOrId */ export function grmPhotoUrl(photoOrId) {
  var photo = photoOrId && typeof photoOrId === 'object' ? photoOrId : null;
  var photoId = typeof photoOrId === 'object' ? photoOrId.photo_id : photoOrId;
  var stop = GRM_RES_STOPS[grmResolutionIdx] || {size:1920,label:'1920',kind:'preview'};
  if (stop.kind === 'thumb') {
    if (!photo && grmState && grmState.items) {
      photo = grmState.items.find(function(it) {
        return String(it.photo_id) === String(photoId);
      }) || null;
    }
    return thumbnailUrl(photo || photoId);
  }
  if (stop.kind === 'original') return '/photos/' + photoId + '/original';
  return vireoPreviewUrl(photoId, stop.size);
}

/** @param {number|string} photoId */ export function grmLoupePhotoUrl(photoId) {
  return grmPhotoUrl(photoId);
}

/** @param {ReviewPrediction|undefined} item */ function grmEditedSourceDims(item) {
  var W = (item && item.width) ? Number(item.width) : 1800;
  var H = (item && item.height) ? Number(item.height) : 1200;
  var recipe = (item && item.edit_recipe) || {};
  var rotation = Number(recipe.rotation || 0);
  if (rotation === 90 || rotation === 270) {
    var tmp = W;
    W = H;
    H = tmp;
  }
  if (recipe.crop && typeof recipe.crop === 'object') {
    var cropW = Number(recipe.crop.w);
    var cropH = Number(recipe.crop.h);
    if (Number.isFinite(cropW) && cropW > 0) W = Math.max(1, Math.round(W * cropW));
    if (Number.isFinite(cropH) && cropH > 0) H = Math.max(1, Math.round(H * cropH));
  }
  return { w: W, h: H };
}

/** @param {ReviewPrediction|undefined} item */ export function grmNaturalDims(item) {
  var stop = GRM_RES_STOPS[grmResolutionIdx] || {size:1920,label:'1920',kind:'preview'};
  var dims = grmEditedSourceDims(item);
  var W = dims.w;
  var H = dims.h;
  if (stop.kind === 'original') {
    return { w: W, h: H };
  }
  var maxSide = stop.size || 400;
  var longest = Math.max(W, H);
  if (longest > maxSide) {
    var r = maxSide / longest;
    W = Math.round(W * r);
    H = Math.round(H * r);
  }
  return { w: W, h: H };
}

export function grmUpdateResLabel() {
  var el = /** @type {HTMLElement} */ (document.getElementById('grmResLabel'));
  if (!el) return;
  var stop = GRM_RES_STOPS[grmResolutionIdx] || {size:1920,label:'1920',kind:'preview'};
  var item = grmState && grmState.selected
    ? grmState.items.find(function(it) { return it.photo_id === grmState.selected; })
    : (grmState && grmState.items[0]);
  var label = stop.label;
  if (item && item.width && item.height) {
    var dims = grmNaturalDims(item);
    label = dims.w + '×' + dims.h;
  }
  el.textContent = label + ' · ' + stop.kind;
}

/** @param {number|string} idx */ export function grmSetResolution(idx) {
  grmResolutionIdx = parseInt(String(idx), 10) || 0;
  grmState.upgraded = (GRM_RES_STOPS[grmResolutionIdx] || {}).kind === 'original';
  var wasOneToOne = grmView.loupeOneToOne || grmView.loupePendingOneToOne;
  grmView.loupePendingOneToOne = false;
  grmView.loupeOneToOne = false;
  if (wasOneToOne) {
    // Resolution change invalidates the prior 1:1 calculation; mirror the
    // toggle-off path so the zoom label stops showing "1:1".
    _grmSetLoupeZoomLevel(1);
  }
  var slider = /** @type {HTMLInputElement} */ (document.getElementById('grmResSlider'));
  if (slider) slider.value = String(grmResolutionIdx);
  document.querySelectorAll(/** @type {'div'} */ ('.grm-card')).forEach(function(card) {
    var pid = parseInt(card.dataset.photoId || '', 10);
    var img = card.querySelector(/** @type {'img'} */ ('img'));
    if (!pid || !img) return;
    var item = grmState.items.find(function(it) { return it.photo_id === pid; });
    var nat = grmNaturalDims(item);
    card.dataset.natW = String(nat.w);
    card.dataset.natH = String(nat.h);
    img.style.width = nat.w + 'px';
    img.style.height = nat.h + 'px';
    img.src = grmPhotoUrl(item || pid);
  });
  if (grmState && grmState.selected) {
    var loupe = /** @type {HTMLImageElement} */ (document.getElementById('grmLoupePhoto'));
    if (loupe) loupe.src = grmLoupePhotoUrl(grmState.selected);
  }
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
  grmUpdateResLabel();
}

/** @param {number|string} value */ export function grmSetLoupeZoom(value) {
  var pct = parseInt(String(value), 10);
  if (!pct) pct = 100;
  pct = Math.max(100, Math.min(_grmLoupeSliderMax(), pct));
  grmView.loupePendingOneToOne = false;
  grmView.loupeOneToOne = false;
  grmView.loupeZoomLevel = pct / 100;
  var slider = /** @type {HTMLInputElement} */ (document.getElementById('grmLoupeZoomSlider'));
  if (slider) slider.value = String(pct);
  var label = /** @type {HTMLElement} */ (document.getElementById('grmLoupeZoomVal'));
  if (label) label.textContent = grmView.loupeZoomLevel.toFixed(grmView.loupeZoomLevel >= 2 ? 1 : 2).replace(/\.0$/, '') + '×';
  grmApplyLoupeZoom();
}

export function grmApplyLoupeZoom() {
  var img = /** @type {HTMLImageElement} */ (document.getElementById('grmLoupePhoto'));
  if (!img) return;
  img.style.transformOrigin = grmView.loupeLastX + '% ' + grmView.loupeLastY + '%';
  img.style.transform = 'scale(' + grmView.loupeZoomLevel + ')';
  grmUpdateSelectedEyeCrosshair();
}

export function _grmAfterLoupeSourceChange() {
  if (grmView.loupeOneToOne || grmView.loupePendingOneToOne) {
    grmView.loupeOneToOne = false;
    grmView.loupePendingOneToOne = true;
    _grmFinishLoupeOneToOne();
  } else {
    grmApplyLoupeZoom();
  }
}

function _grmLoupeSliderMax() {
  var slider = /** @type {HTMLInputElement} */ (document.getElementById('grmLoupeZoomSlider'));
  var fromDom = slider ? parseInt(slider.max, 10) : 500;
  return Math.max(500, fromDom || 500);
}

/** @param {HTMLImageElement} img */ function _grmLoupeFitScale(img) {
  var box = /** @type {HTMLElement} */ (document.getElementById('grmLoupeImg'));
  if (!box || !img || !img.naturalWidth || !img.naturalHeight) return null;
  var rect = box.getBoundingClientRect();
  if (!rect.width || !rect.height) return null;
  return Math.min(rect.width / img.naturalWidth, rect.height / img.naturalHeight);
}

/** @param {HTMLImageElement} img */ function _grmLoupeNativeZoom(img) {
  var fitScale = _grmLoupeFitScale(img);
  if (!fitScale) return null;
  return Math.max(1, 1 / (fitScale * (window.devicePixelRatio || 1)));
}

/** @param {number} zoom @param {string=} labelText */ function _grmSetLoupeZoomLevel(zoom, labelText) {
  grmView.loupeZoomLevel = Math.max(1, zoom || 1);
  var pct = Math.round(grmView.loupeZoomLevel * 100);
  var slider = /** @type {HTMLInputElement} */ (document.getElementById('grmLoupeZoomSlider'));
  if (slider) {
    slider.max = String(Math.max(500, pct));
    slider.value = String(String(pct));
  }
  var label = /** @type {HTMLElement} */ (document.getElementById('grmLoupeZoomVal'));
  if (label) {
    label.textContent = labelText || grmView.loupeZoomLevel.toFixed(grmView.loupeZoomLevel >= 2 ? 1 : 2).replace(/\.0$/, '') + '×';
  }
  grmApplyLoupeZoom();
}

export function grmLoupeImgLoaded() {
  grmUpdateSelectedEyeCrosshair();
  if (grmView.loupePendingOneToOne) {
    _grmFinishLoupeOneToOne();
  }
}

export function grmToggleLoupeOneToOne() {
  if (grmView.loupeOneToOne || grmView.loupePendingOneToOne) {
    grmView.loupePendingOneToOne = false;
    grmView.loupeOneToOne = false;
    _grmSetLoupeZoomLevel(1);
    return;
  }
  grmView.loupePendingOneToOne = true;
  _grmUpgradeStripToOriginal();
  _grmFinishLoupeOneToOne();
}

function _grmFinishLoupeOneToOne() {
  var img = /** @type {HTMLImageElement} */ (document.getElementById('grmLoupePhoto'));
  if (!img || !img.complete || !img.naturalWidth || !img.naturalHeight) return;
  var zoom = _grmLoupeNativeZoom(img);
  if (zoom == null) return;
  grmView.loupePendingOneToOne = false;
  grmView.loupeOneToOne = true;
  _grmSetLoupeZoomLevel(zoom, '1:1');
}

export function _grmUpgradeStripToOriginal() {
  // Swap every strip card from the 400px thumbnail to the full-resolution
  // original so zoom actually reveals sensor detail. Idempotent per modal open.
  // Also relayout each <img> at the original's natural pixel size so the
  // browser rasterizes the layer at full resolution instead of bilinearly
  // upsampling the 400px thumbnail bitmap (the WKWebView quality bug).
  if ((GRM_RES_STOPS[grmResolutionIdx] || {}).kind === 'original') return;
  grmResolutionIdx = GRM_RES_STOPS.length - 1;
  grmState.upgraded = true;
  var slider = /** @type {HTMLInputElement} */ (document.getElementById('grmResSlider'));
  if (slider) slider.value = String(grmResolutionIdx);
  document.querySelectorAll(/** @type {'div'} */ ('.grm-card')).forEach(function(card) {
    var pid = card.getAttribute('data-photo-id');
    var img = card.querySelector(/** @type {'img'} */ ('img'));
    if (!pid || !img) return;
    var item = grmState.items.find(function(it) { return String(it.photo_id) === String(pid); });
    var nat = grmNaturalDims(item);
    card.dataset.natW = String(nat.w);
    card.dataset.natH = String(nat.h);
    img.style.width = nat.w + 'px';
    img.style.height = nat.h + 'px';
    img.src = grmPhotoUrl(item || pid);
  });
  if (grmState && grmState.selected) {
    var loupe = /** @type {HTMLImageElement} */ (document.getElementById('grmLoupePhoto'));
    if (loupe) loupe.src = grmLoupePhotoUrl(grmState.selected);
  }
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
  grmUpdateResLabel();
}

/** @param {HTMLImageElement} img */ export function grmCardImgLoaded(img) {
  // Reconcile declared natural dims against what the browser actually decoded
  // (NEFs may fall back to an embedded JPEG of a different size; EXIF-rotated
  // JPEGs render with swapped axes vs. our stored pre-orientation dims).
  if (!img || !img.naturalWidth || !img.naturalHeight) return;
  var card = img.closest(/** @type {'div'} */ ('.grm-card'));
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
  // If the user pressed `1` before this card's natural dims were known,
  // finish the snap now that we have the axes the browser actually paints.
  // Without this, EXIF-rotated photos snap to a multiplier computed from
  // pre-orientation (swapped) dims and land at the wrong zoom level.
  if (grmView.pendingSnap && grmState && grmState.selected != null
      && String(card.dataset.photoId) === String(grmState.selected)) {
    grmView.pendingSnap = false;
    _grmFinishSnap();
  }
}

// Multiplier that, applied on top of cover-fit, yields a displayed scale of
// 1.0 (i.e. one source pixel = one CSS pixel) for the selected card. With
// the natural-size img layout, displayed scale = coverFit * multiplier, so
// CSS 1:1 is reached at multiplier = 1 / coverFit.
export function _grmOneToOneMultiplier() {
  if (!grmState || !grmState.selected) return null;
  var card = document.querySelector(/** @type {'div'} */ ('.grm-card[data-photo-id="' + grmState.selected + '"]'));
  if (!card) return null;
  var coverFit = _grmCardCoverFit(card);
  if (!coverFit) return null;
  return 1 / coverFit;
}

export function _grmMaxZoom() {
  // Allow zooming past CSS 1:1 by × DPR so the user can reach one source
  // pixel per device pixel on Retina displays — the actual pixel-peep target.
  // Falls back to 12 when dims are unknown so we never zoom less than before.
  var oneToOne = _grmOneToOneMultiplier();
  var dpr = window.devicePixelRatio || 1;
  if (oneToOne == null) return 12;
  return Math.max(12, Math.ceil(oneToOne * dpr));
}
