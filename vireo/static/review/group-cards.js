// Group Review card pointer handling: pan drags, selection clicks, offset resets, and box sharpness.
// ES module.

import { _grmApplyCardTransform, _grmCardDisplayedScale, _grmComputeCardTransform } from './group-loupe.js';
import {
  _grmEnsureSelectedIds, grmRefreshSelectedLoupe, grmSelect, renderGroupModal,
} from './group-render.js';
import { GRM_CARD_H, GRM_CARD_W, grmView } from './group-resolution.js';
import { grmState } from './group-session.js';
import { focusBurstFrame, inComparisonGrid, safeFetch } from './shared.js';

/** @param {MouseEvent} e @param {HTMLDivElement} card */ export function grmCardMouseDown(e, card) {
  if (e.button !== 0) return;
  var photoId = card.dataset.photoId || '';
  var selectedIds = _grmEnsureSelectedIds();
  var targetIds = selectedIds.has(parseInt(photoId, 10)) || selectedIds.has(photoId)
    ? Array.from(selectedIds)
    : [photoId];
  var targets = targetIds.map(function(pid) {
    var targetCard = document.querySelector(/** @type {'div'} */ ('.grm-card[data-photo-id="' + pid + '"]'));
    if (!targetCard) return null;
    var cur = grmView.offsets[pid] || { tx: 0, ty: 0 };
    return { card: targetCard, photoId: String(pid), origTx: cur.tx, origTy: cur.ty };
  }).filter(function(target) { return target !== null; });
  if (!targets.length) {
    var cur = grmView.offsets[photoId] || { tx: 0, ty: 0 };
    targets = [{ card: card, photoId: String(photoId), origTx: cur.tx, origTy: cur.ty }];
  }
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

/** @param {MouseEvent} e */ function grmCardMouseMove(e) {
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
  // Convert screen-pixel drag delta to each image's pre-scale coordinate
  // space. That keeps the visible pan delta identical across selected cards
  // even when their displayed scales differ.
  grmView.dragging.targets.forEach(function(target) {
    var s = _grmCardDisplayedScale(target.card);
    var z = s > 0.001 ? s : 1;
    var newTx = target.origTx + dx / z;
    var newTy = target.origTy + dy / z;
    grmView.offsets[target.photoId] = { tx: newTx, ty: newTy };
    _grmApplyCardTransform(target.card);
    _grmUpdateIndicator(target.card);
  });
}

/** @param {MouseEvent} e */ function grmCardMouseUp(e) {
  if (!grmView.dragging) return;
  var moved = grmView.dragging.moved;
  var card = grmView.dragging.card;
  grmView.dragging.targets.forEach(function(target) { target.card.classList.remove('dragging'); });
  document.removeEventListener('mousemove', grmCardMouseMove);
  document.removeEventListener('mouseup', grmCardMouseUp);
  grmView.dragging = null;
  // Only suppress the trailing click when the release is inside the dragged
  // card — that's the only case where a `click` will fire on the card and
  // need to be swallowed. Off-card releases produce no card click, so
  // setting the flag would eat the user's next real selection.
  if (moved && e && e.target && e.target instanceof Node && card.contains(e.target)) {
    grmView.suppressNextClick = true;
  }
  grmRefreshResetAllVisibility();
}

/** @param {MouseEvent} e @param {number} photoId */ export function grmCardClick(e, photoId) {
  if (grmView.suppressNextClick) {
    grmView.suppressNextClick = false;
    return;
  }
  var mode = e && (e.metaKey || e.ctrlKey) ? 'toggle' : (e && e.shiftKey ? 'range' : 'single');
  if (!inComparisonGrid() || mode === 'single') focusBurstFrame(photoId);
  else grmSelect(photoId, mode);
}

/** @param {MouseEvent} e @param {HTMLDivElement} card */ export function grmCardDblClick(e, card) {
  var photoId = card.dataset.photoId || '';
  if (!grmView.offsets[photoId]) return;
  delete grmView.offsets[photoId];
  _grmUpdateIndicator(card);
  _grmApplyCardTransform(card);
  grmRefreshResetAllVisibility();
  e.stopPropagation();
}

export function grmResetAllOffsets() {
  grmView.offsets = {};
  document.querySelectorAll(/** @type {'div'} */ ('.grm-card')).forEach(function(card) {
    _grmUpdateIndicator(card);
    _grmApplyCardTransform(card);
  });
  grmRefreshResetAllVisibility();
}

/** @param {HTMLElement} card */ function grmVisibleRegionForCard(card) {
  var t = _grmComputeCardTransform(card, grmView.loupeLastX, grmView.loupeLastY, grmView.loupeHovering || grmView.loupeLocked);
  var scale = t.scale || 1;
  var W = t.w || (parseFloat(card.dataset.natW || '') || GRM_CARD_W);
  var H = t.h || (parseFloat(card.dataset.natH || '') || GRM_CARD_H);
  var left = -t.tx / scale;
  var top = -t.ty / scale;
  var right = left + (GRM_CARD_W / scale);
  var bottom = top + (GRM_CARD_H / scale);
  var x = Math.max(0, left);
  var y = Math.max(0, top);
  right = Math.min(W, right);
  bottom = Math.min(H, bottom);
  var w = right - x;
  var h = bottom - y;
  return {
    photo_id: parseInt(card.dataset.photoId || '', 10),
    x: x,
    y: y,
    w: Math.max(1, w),
    h: Math.max(1, h),
    source_w: W,
    source_h: H,
  };
}

export async function grmCalculateBoxSharpness() {
  var cards = Array.from(document.querySelectorAll(/** @type {'div'} */ ('#grmOverlay .grm-card[data-photo-id]')));
  if (!cards.length) return;
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('grmBoxSharpnessBtn'));
  if (btn) {
    btn.disabled = true;
    btn.textContent = 'Scoring...';
  }
  try {
    var payload = { regions: cards.map(grmVisibleRegionForCard) };
    /** @type {{results?:{photo_id:number;sharpness?:number|null}[]}} */ var data = await safeFetch('/api/photos/sharpness/regions', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    }, { toast: false });
    /** @type {Record<number,{photo_id:number;sharpness?:number|null}>} */ var byPhoto = {};
    (data.results || []).forEach(function(r) { byPhoto[r.photo_id] = r; });
    grmState.items.forEach(function(item) {
      var r = byPhoto[item.photo_id];
      item.box_sharpness = (r && r.sharpness != null) ? r.sharpness : null;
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

/** @param {HTMLElement} card */ export function _grmUpdateIndicator(card) {
  var off = grmView.offsets[card.dataset.photoId || ''];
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
