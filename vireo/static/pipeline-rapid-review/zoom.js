// 1:1 zoom on the stage: layout, toggle, and pointer drag panning.
// ES module.

import { currentPhoto } from './decisions.js';
import { renderCurrent } from './render.js';
import { rapid } from './state.js';

export function resetRapidZoom() {
  rapid.zoomed = false;
  rapid.zoomPhotoId = null;
  rapid.zoomAnchor = null;
  rapid.zoomDrag = null;
  rapid.suppressZoomClick = false;
  var stage = /** @type {HTMLElement} */ (document.getElementById('photoStage'));
  var img = /** @type {HTMLImageElement} */ (document.getElementById('currentPhoto'));
  if (stage) {
    stage.classList.remove('zoomed', 'dragging');
    stage.scrollLeft = 0;
    stage.scrollTop = 0;
  }
  if (img) {
    img.style.width = '';
    img.style.height = '';
  }
}

export function applyRapidZoomLayout() {
  var p = currentPhoto();
  var stage = /** @type {HTMLElement} */ (document.getElementById('photoStage'));
  var img = /** @type {HTMLImageElement} */ (document.getElementById('currentPhoto'));
  var shouldZoom = !!(p && rapid.zoomed && rapid.zoomPhotoId === p.id);
  stage.classList.toggle('zoomed', shouldZoom);
  if (!shouldZoom) {
    img.style.width = '';
    img.style.height = '';
    stage.scrollLeft = 0;
    stage.scrollTop = 0;
    return;
  }
  if (img.complete && img.naturalWidth && img.naturalHeight) {
    img.style.width = img.naturalWidth + 'px';
    img.style.height = img.naturalHeight + 'px';
    if (rapid.zoomAnchor) {
      var anchor = rapid.zoomAnchor;
      rapid.zoomAnchor = null;
      requestAnimationFrame(function() {
        stage.scrollLeft = Math.max(0, anchor.x * img.offsetWidth - stage.clientWidth / 2);
        stage.scrollTop = Math.max(0, anchor.y * img.offsetHeight - stage.clientHeight / 2);
      });
    }
  }
}

export function rapidImageLoaded() {
  applyRapidZoomLayout();
}

/** @param {MouseEvent} [e] */
export function toggleRapidZoom(e) {
  if (e) e.stopPropagation();
  if (rapid.suppressZoomClick) {
    rapid.suppressZoomClick = false;
    return;
  }
  var p = currentPhoto();
  if (!p) return;
  if (rapid.zoomed && rapid.zoomPhotoId === p.id) {
    resetRapidZoom();
    renderCurrent();
    return;
  }
  var img = /** @type {HTMLImageElement} */ (document.getElementById('currentPhoto'));
  var rect = img.getBoundingClientRect();
  var anchorX = 0.5;
  var anchorY = 0.5;
  if (e && typeof e.clientX === 'number' && typeof e.clientY === 'number') {
    anchorX = rect.width ? Math.max(0, Math.min(1, (e.clientX - rect.left) / rect.width)) : 0.5;
    anchorY = rect.height ? Math.max(0, Math.min(1, (e.clientY - rect.top) / rect.height)) : 0.5;
  }
  rapid.zoomed = true;
  rapid.zoomPhotoId = p.id;
  rapid.zoomAnchor = {
    x: anchorX,
    y: anchorY,
  };
  renderCurrent();
}

/** @param {PointerEvent} e */
export function rapidZoomPointerDown(e) {
  var p = currentPhoto();
  if (!p || !rapid.zoomed || rapid.zoomPhotoId !== p.id || e.button !== 0) return;
  var stage = /** @type {HTMLElement} */ (document.getElementById('photoStage'));
  rapid.zoomDrag = {
    pointerId: e.pointerId,
    startX: e.clientX,
    startY: e.clientY,
    scrollLeft: stage.scrollLeft,
    scrollTop: stage.scrollTop,
    moved: false,
  };
  stage.classList.add('dragging');
  /** @type {HTMLElement} */ (e.currentTarget).setPointerCapture(e.pointerId);
}

/** @param {PointerEvent} e */
export function rapidZoomPointerMove(e) {
  if (!rapid.zoomDrag) return;
  var stage = /** @type {HTMLElement} */ (document.getElementById('photoStage'));
  var dx = e.clientX - rapid.zoomDrag.startX;
  var dy = e.clientY - rapid.zoomDrag.startY;
  if (!rapid.zoomDrag.moved && (Math.abs(dx) > 3 || Math.abs(dy) > 3)) {
    rapid.zoomDrag.moved = true;
  }
  if (rapid.zoomDrag.moved) {
    stage.scrollLeft = rapid.zoomDrag.scrollLeft - dx;
    stage.scrollTop = rapid.zoomDrag.scrollTop - dy;
  }
}

/** @param {PointerEvent} e */
export function rapidZoomPointerUp(e) {
  if (!rapid.zoomDrag) return;
  var moved = rapid.zoomDrag.moved;
  rapid.zoomDrag = null;
  /** @type {HTMLElement} */ (document.getElementById('photoStage')).classList.remove('dragging');
  if (moved) rapid.suppressZoomClick = true;
  try {
    /** @type {HTMLElement} */ (e.currentTarget).releasePointerCapture(e.pointerId);
  } catch (_) { /* The browser may have released the pointer already. */ }
}
