// The Group Review loupe: lock, eye crosshair, hover zoom, align drags, card transforms, and strip 1:1.
// ES module.

import { _grmUpdateIndicator, grmRefreshResetAllVisibility } from './group-cards.js';
import {
  GRM_CARD_H, GRM_CARD_W, _grmMaxZoom, _grmOneToOneMultiplier, _grmUpgradeStripToOriginal,
  grmApplyLoupeZoom, grmView,
} from './group-resolution.js';
import { grmState } from './group-session.js';
import { _lbRecipeHasGeometricEdit } from './shared.js';

/** @param {MouseEvent} e */ export function grmLoupeToggleLock(e) {
  if (grmView.suppressLoupeClick) {
    grmView.suppressLoupeClick = false;
    return;
  }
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

export function grmHideSelectedEyeCrosshair() {
  var marker = /** @type {HTMLElement} */ (document.getElementById('grmSelectedEyeCrosshair'));
  if (marker) marker.style.display = 'none';
}

export function grmUpdateSelectedEyeCrosshair() {
  var marker = /** @type {HTMLElement} */ (document.getElementById('grmSelectedEyeCrosshair'));
  var box = /** @type {HTMLElement} */ (document.getElementById('grmLoupeImg'));
  var img = /** @type {HTMLImageElement} */ (document.getElementById('grmLoupePhoto'));
  if (!marker || !box || !img || !grmState || !grmState.selected) return;

  var item = grmState.items.find(function(entry) {
    return entry.photo_id === grmState.selected;
  });
  if (item && _lbRecipeHasGeometricEdit(item.edit_recipe)) {
    grmHideSelectedEyeCrosshair();
    return;
  }
  var eyeX = Number(item?.eye_x);
  var eyeY = Number(item?.eye_y);
  if (!item || item.eye_x == null || item.eye_y == null ||
      !isFinite(eyeX) || !isFinite(eyeY) ||
      eyeX < 0 || eyeX > 1 || eyeY < 0 || eyeY > 1 ||
      !img.complete || !img.naturalWidth || !img.naturalHeight) {
    grmHideSelectedEyeCrosshair();
    return;
  }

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
  var unzoomedX = (boxW - renderedW) / 2 + eyeX * renderedW;
  var unzoomedY = (boxH - renderedH) / 2 + eyeY * renderedH;
  var originX = (grmView.loupeLastX / 100) * boxW;
  var originY = (grmView.loupeLastY / 100) * boxH;
  var card = document.querySelector(
    /** @type {'div'} */ ('.grm-card[data-photo-id="' + grmState.selected + '"]')
  );
  var offset = grmView.offsets[String(grmState.selected)] ||
    grmView.offsets[grmState.selected] || { tx: 0, ty: 0 };
  var cardScale = card ? _grmCardDisplayedScale(card) : 0;
  marker.style.left = (
    originX + (unzoomedX - originX) * grmView.loupeZoomLevel + offset.tx * cardScale
  ) + 'px';
  marker.style.top = (
    originY + (unzoomedY - originY) * grmView.loupeZoomLevel + offset.ty * cardScale
  ) + 'px';
  marker.style.display = 'block';
}


/** @param {MouseEvent} e */ export function grmLoupeMove(e) {
  if (grmView.loupeAlignDragging) return;
  if (grmView.loupeLocked) return;

  var rect = /** @type {HTMLElement} */ (e.currentTarget).getBoundingClientRect();
  var x = ((e.clientX - rect.left) / rect.width) * 100;
  var y = ((e.clientY - rect.top) / rect.height) * 100;
  grmView.loupeLastX = x;
  grmView.loupeLastY = y;
  grmView.loupeHovering = true;

  // Update crosshairs
  /** @type {HTMLElement} */ (document.getElementById('grmCrosshairH')).style.top = y + '%';
  /** @type {HTMLElement} */ (document.getElementById('grmCrosshairV')).style.left = x + '%';
  grmApplyLoupeZoom();

  // No upgrade here: plain hover shouldn't trigger a burst of full-res fetches
  // for every strip card. Upgrade only when the user expresses zoom intent via
  // the wheel or the 1:1 snap key.
  _grmApplyAllCardTransforms(x, y);
}

/** @param {HTMLElement} card */ export function _grmCardDisplayedScale(card) {
  var coverFit = _grmCardCoverFit(card);
  var hovering = grmView.loupeHovering || grmView.loupeLocked;
  return hovering ? Math.max(coverFit, coverFit * grmView.zoomLevel) : coverFit;
}

function _grmSelectedOffsetTargets() {
  /** @type {(number|string)[]} */ var ids = [];
  if (grmState && grmState.selectedIds && grmState.selectedIds.size) {
    ids = Array.from(grmState.selectedIds);
  } else if (grmState && grmState.selected) {
    ids = [grmState.selected];
  }
  /** @type {Record<string,boolean>} */ var seen = {};
  return ids.map(function(pid) {
    var key = String(pid);
    if (seen[key]) return null;
    seen[key] = true;
    var targetCard = document.querySelector(/** @type {'div'} */ ('.grm-card[data-photo-id="' + key + '"]'));
    if (!targetCard) return null;
    var cur = grmView.offsets[key] || grmView.offsets[pid] || { tx: 0, ty: 0 };
    return { card: targetCard, photoId: key, origTx: cur.tx, origTy: cur.ty };
  }).filter(function(target) { return target !== null; });
}

/** @param {MouseEvent} e */ export function grmLoupeMouseDown(e) {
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

/** @param {MouseEvent} e */ export function grmLoupeMouseMove(e) {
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
    var z = scale > 0.001 ? scale : 1;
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

/** @param {HTMLElement} card */ export function _grmCardCoverFit(card) {
  var W = parseFloat(card.dataset.natW || '') || GRM_CARD_W;
  var H = parseFloat(card.dataset.natH || '') || GRM_CARD_H;
  return Math.max(GRM_CARD_W / W, GRM_CARD_H / H);
}

/** @param {HTMLElement} card @param {number} hoverX @param {number} hoverY @param {boolean} hovering */ export function _grmComputeCardTransform(card, hoverX, hoverY, hovering) {
  var W = parseFloat(card.dataset.natW || '') || GRM_CARD_W;
  var H = parseFloat(card.dataset.natH || '') || GRM_CARD_H;
  var coverFit = Math.max(GRM_CARD_W / W, GRM_CARD_H / H);
  var s = coverFit;
  if (hovering) {
    s = Math.max(coverFit, coverFit * grmView.zoomLevel);
  }
  var hx = hovering ? (hoverX / 100) : 0.5;
  var hy = hovering ? (hoverY / 100) : 0.5;
  var baseTx = hx * (GRM_CARD_W - W * s);
  var baseTy = hy * (GRM_CARD_H - H * s);
  var off = grmView.offsets[card.dataset.photoId || ''] || { tx: 0, ty: 0 };
  // Pan offsets are in pre-scale (image-coordinate) CSS pixels; convert to
  // card-coordinate pixels by multiplying by the displayed scale.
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

/** @param {number} x @param {number} y */ export function _grmApplyAllCardTransforms(x, y) {
  var hovering = grmView.loupeHovering || grmView.loupeLocked;
  document.querySelectorAll(/** @type {'div'} */ ('.grm-card')).forEach(function(card) {
    var img = card.querySelector(/** @type {'img'} */ ('img'));
    if (!img) return;
    var t = _grmComputeCardTransform(card, x, y, hovering);
    img.style.transform = t.transform;
    if (hovering) card.classList.add('zoomed');
    else card.classList.remove('zoomed');
  });
  grmUpdateSelectedEyeCrosshair();
}

/** @param {HTMLElement} card */ export function _grmApplyCardTransform(card) {
  var img = card.querySelector(/** @type {'img'} */ ('img'));
  if (!img) return;
  var hovering = card.classList.contains('zoomed');
  var t = _grmComputeCardTransform(card, grmView.loupeLastX, grmView.loupeLastY, hovering);
  img.style.transform = t.transform;
  if (grmState && String(card.dataset.photoId) === String(grmState.selected)) {
    grmUpdateSelectedEyeCrosshair();
  }
}

/** @param {WheelEvent} e */ export function grmLoupeZoom(e) {
  e.preventDefault();
  // Wheel input is an explicit override of any pending 1:1 snap.
  grmView.pendingSnap = false;
  var max = _grmMaxZoom();
  // Multiplicative zoom: each tick scales by 1.25, so reaching 30x (a
  // typical CSS 1:1 multiplier for a 5400px image) takes ~16 ticks.
  if (e.deltaY < 0) {
    grmView.zoomLevel = Math.min(max, grmView.zoomLevel * 1.25);
  } else {
    grmView.zoomLevel = Math.max(1, grmView.zoomLevel / 1.25);
  }
  _grmUpgradeStripToOriginal();
  grmView.loupeHovering = true;
  // Update origin from the wheel event even when locked so zoom follows cursor.
  var rect = /** @type {HTMLElement} */ (e.currentTarget).getBoundingClientRect();
  grmView.loupeLastX = ((e.clientX - rect.left) / rect.width) * 100;
  grmView.loupeLastY = ((e.clientY - rect.top) / rect.height) * 100;
  /** @type {HTMLElement} */ (document.getElementById('grmCrosshairH')).style.top = grmView.loupeLastY + '%';
  /** @type {HTMLElement} */ (document.getElementById('grmCrosshairV')).style.left = grmView.loupeLastX + '%';
  grmApplyLoupeZoom();
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
}

export function grmSnapOneToOne() {
  // Lightroom-style 1:1: zoom factor that makes one source pixel == one CSS pixel.
  // Upgrade to original-resolution dims first so the multiplier is computed
  // against full natW/natH, not the 400px thumbnail layout.
  _grmUpgradeStripToOriginal();
  // For EXIF-rotated photos, item.width/height are pre-orientation while the
  // browser paints with swapped axes. Defer the multiplier until the original
  // <img> has loaded and grmCardImgLoaded has reconciled data-nat-w/h with
  // naturalWidth/naturalHeight, so the snap lands at true 1:1.
  var card = grmState.selected
    ? document.querySelector(/** @type {'div'} */ ('.grm-card[data-photo-id="' + grmState.selected + '"]'))
    : null;
  var img = card ? card.querySelector(/** @type {'img'} */ ('img')) : null;
  if (card && img && img.complete && img.naturalWidth && img.naturalHeight) {
    var dw = parseFloat(card.dataset.natW || '') || 0;
    var dh = parseFloat(card.dataset.natH || '') || 0;
    if (img.naturalWidth === dw && img.naturalHeight === dh) {
      grmView.pendingSnap = false;
      _grmFinishSnap();
      return;
    }
  }
  grmView.pendingSnap = true;
}

export function _grmFinishSnap() {
  var mult = _grmOneToOneMultiplier();
  if (mult == null) return;
  grmView.zoomLevel = Math.max(1, mult);
  grmView.loupeHovering = true;
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
}

export function grmLoupeReset() {
  if (grmView.loupeLocked) return;
  if (grmView.dragging) return;
  if (grmView.loupeAlignDragging) return;
  // Re-apply transforms in their default (cover-fit, centred) state. We
  // can't just clear `style.transform` because the natural-size <img> needs
  // a scale-down transform at all times to fit the thumbnail viewport.
  grmView.loupeHovering = false;
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
}
