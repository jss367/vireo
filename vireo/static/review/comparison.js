// Adapt prediction IDs to the photo IDs used by the shared burst comparison view.
import { grmMoveCandidate, grmMovePick, grmMoveReject } from './group-changes.js';
import { _grmApplyAllCardTransforms } from './group-loupe.js';
import { _grmVisibleItems, grmSelect } from './group-render.js';
import { GRM_CARD_H, GRM_CARD_W, grmSetThumbSize, grmView } from './group-resolution.js';
import { grmState } from './group-session.js';
import {
  _lbRecipeHasGeometricEdit, bindBurstComparison, escapeAttr, gridWidth, resetBurstComparison,
  showBurstInspector, thumbnailUrl, usableEye,
} from './shared.js';

/** @param {ReviewPrediction} item */
function frame(item) {
  return {id: item.photo_id, filename: item.filename, edit_recipe: item.edit_recipe, render_key: item.render_key};
}
function available() {
  return _grmVisibleItems().map(frame);
}

let manual = 0;
/** @type {Map<number, {x:number,y:number}>} */
const eyes = new Map();

/** @param {number} id */
export function predictionEye(id) {
  return eyes.get(id) || null;
}

function updateTools() {
  document.getElementById('grmFitFrames')?.setAttribute('aria-pressed', String(!grmView.linkedZoom));
  document.getElementById('grmEyeAlignBtn')?.setAttribute('aria-pressed', String(grmView.alignEyes));
  document.getElementById('grmAutoSize')?.setAttribute('aria-pressed', String(!manual));
  const label = document.querySelector('#grmToolbar [data-zoom="reset"]');
  if (label) label.textContent = grmView.linkedZoom ? Math.round(grmView.linkedZoom * 100) + '%' : 'Fit';
}

function transform() {
  updateTools();
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
}

export function resetIdentifyComparison() {
  resetBurstComparison();
  eyes.clear();
  for (const photo of grmState.items) {
    const eye = usableEye(photo, () => _lbRecipeHasGeometricEdit(photo.edit_recipe));
    if (eye) eyes.set(photo.photo_id, eye);
  }
  const button = /** @type {HTMLButtonElement} */ (document.getElementById('grmEyeAlignBtn'));
  button.disabled = !eyes.size;
  button.textContent = eyes.size ? 'Eyes · ' + eyes.size + '/' + grmState.items.length : 'No eyes detected';
  grmView.alignEyes = !!eyes.size;
  grmView.linkedZoom = eyes.size ? 1 : 0;
  updateTools();
}

function fit() {
  grmView.alignEyes = false;
  grmView.linkedZoom = 0;
  grmView.loupeHovering = grmView.loupeLocked = false;
  grmView.offsets = {};
  transform();
}

export function toggleIdentifyEyes() {
  if (grmView.alignEyes) return fit();
  if (!eyes.size) return;
  grmView.alignEyes = true;
  grmView.linkedZoom ||= 1;
  grmView.offsets = {};
  transform();
}

export function bindIdentifyComparison() {
  try { manual = Number(window.localStorage.getItem('vireo.burstReviewThumbSize')) || 0; } catch { /* Storage can be disabled; the default applies. */ }
  bindBurstComparison({
    available, all: () => grmState.items.map(frame),
    selected: () => Number(grmState.selected) || null,
    isSelected: id => grmState.selectedIds.has(id),
    picks: () => grmState.picks, rejects: () => grmState.rejects,
    busy: () => !grmState.items.length || !!grmState.applying,
    select: id => grmSelect(id, 'focus'),
    decide(id, action) {
      grmSelect(id, 'focus');
      if (action === 'keep') grmMovePick();
      else if (action === 'reject') grmMoveReject();
      else grmMoveCandidate();
    },
    thumbnail: photo => thumbnailUrl(/** @type {ReviewPrediction} */ ({...photo, photo_id: photo.id})),
    counts() {
      const unmarked = available().length - grmState.picks.size - grmState.rejects.size;
      return grmState.picks.size + ' kept · ' + grmState.rejects.size + ' rejected · ' + unmarked + ' unmarked';
    },
    escape: escapeAttr, transform,
    setSize(size) {
      if (!size || (GRM_CARD_W === size.width && GRM_CARD_H === size.height)) return false;
      grmSetThumbSize(size.width, false, size.height);
      return true;
    },
    fitGrid(scroll, count) {
      if (!count || !scroll.clientWidth) return;
      const width = manual || gridWidth(scroll, count);
      if (width !== GRM_CARD_W || GRM_CARD_H !== Math.round(width * 2 / 3)) grmSetThumbSize(width, false);
    },
    autoSize() {
      manual = 0;
      try { window.localStorage.removeItem('vireo.burstReviewThumbSize'); } catch { /* Storage can be disabled; the choice still applies to this page. */ }
      updateTools();
    },
    tileSize(width) { manual = width; grmSetThumbSize(width); updateTools(); },
    fit, eyes: toggleIdentifyEyes,
    zoom(direction) {
      const zoom = grmView.linkedZoom || 1;
      grmView.linkedZoom = direction === 'reset' ? 1 : Math.max(.1, Math.min(4, zoom * (direction === 'in' ? 1.25 : .8)));
      transform();
    },
  });
  const compact = window.matchMedia('(max-width: 750px)');
  if (compact.matches) showBurstInspector(false);
  compact.addEventListener('change', () => showBurstInspector(!compact.matches));
}
