// Shared preview tiles for pages that use bounded images and a separate inspector.
// Page adapters own the ordered list, selection, votes and persistence.
import {
  bindBurstComparison, focusBurstFrame, resetBurstComparison, showBurstInspector,
  stageFrameDecision, syncBurstComparison,
} from './comparison.js';
import { decisionButtons, frameTransform, gridWidth, usableEye } from './frames.js';

/** @typedef {{id:number, filename?:string, eye_x?:number|null, eye_y?:number|null, edit_recipe?:unknown, subject_tenengrad?:number|null}} PreviewPhoto */
/**
 * @typedef {object} PreviewHost
 * @property {() => PreviewPhoto[]} items
 * @property {() => number|null} selected
 * @property {() => Set<number>} picks
 * @property {() => Set<number>} rejects
 * @property {() => boolean} busy
 * @property {(id:number) => void} select
 * @property {(id:number, action:string) => void} decide
 * @property {(photo:PreviewPhoto) => string} thumbnail
 * @property {(id:number) => string} preview
 * @property {(text:string) => string} escape
 * @property {(recipe:unknown) => boolean} hasGeometry
 * @property {(photo:PreviewPhoto) => string} [score]
 * @property {() => string} [counts]
 * @property {() => boolean} [zoomed]
 * @property {boolean} [keepLayout]
 * @property {boolean} [alwaysInspect]
 * @property {boolean} [readOnly]
 */
/** @type {PreviewHost} */
let page;
/** @type {Map<number,PreviewPhoto>} */
let byId = new Map();

/** @param {string} id */
function element(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

let preferEyes = true;
let eyes = false;
let zoom = 0;
let manualWidth = 0;
let tileWidth = 180;
/** @type {{width:number, height:number} | null} */
let large = null;
/** @type {Map<number,{tx:number,ty:number}>} */
const offsets = new Map();
/** @type {PreviewPhoto[] | null} */
let rendered = null;

/** @param {PreviewPhoto} photo */
function eye(photo) {
  return usableEye(photo, page.hasGeometry);
}

/** @param {PreviewPhoto} photo @param {number} index */
function tile(photo, index) {
  const number = index + 1;
  const name = photo.filename || 'Photo ' + photo.id;
  const sharpness = page.score?.(photo) || '';
  return '<div class="grm-card" data-number="' + number + '" data-photo-id="' + photo.id + '">' +
    '<div class="grm-card-img-box"><img loading="lazy" draggable="false" alt="' + page.escape(name) +
    '" src="' + page.escape(page.preview(photo.id)) + '"><span class="grm-card-data"></span>' +
    '<span class="grm-fallback">No usable eye · full frame</span></div>' +
    '<div class="grm-card-info"><span class="grm-card-species">' + page.escape(name) +
    '</span><span class="grm-card-scores">' + page.escape(sharpness) + '</span></div>' + (page.readOnly ? '' : decisionButtons(number)) + '</div>';
}

export function renderBurstPreviews() {
  const changed = rendered !== page.items();
  if (changed) {
    rendered = page.items();
    byId = new Map(rendered.map(photo => [photo.id, photo]));
    resetBurstComparison(!!page.keepLayout);
    offsets.clear();
    const detected = page.items().filter(eye).length;
    eyes = preferEyes && detected > 0 && page.items().length > 1;
    zoom = eyes ? 1 : 0;
    const button = /** @type {HTMLButtonElement} */ (element('grmEyeAlignBtn'));
    button.disabled = !detected;
    button.textContent = detected ? 'Eyes · ' + detected + '/' + page.items().length : 'No eyes detected';
    element('grmCandidates').innerHTML = page.items().map(tile).join('');
  }
  syncBurstComparison();
  if (changed) transformAll();
  else updateInspectorCrop();
}

function dimensions() {
  return large || { width: tileWidth, height: Math.round(tileWidth * 2 / 3) };
}

/** @param {HTMLImageElement} img */
function transformImage(img) {
  const box = img.parentElement;
  const card = box?.parentElement;
  if (!card || !box || !img.naturalWidth) return;
  const id = Number(card.dataset.photoId);
  const photo = byId.get(id);
  if (!photo) return;
  const {width, height} = dimensions();
  const t = frameTransform(img.naturalWidth, img.naturalHeight, width, height, eye(photo),
    offsets.get(id), zoom ? {x: 0.5, y: 0.5, zoom} : null, eyes);
  img.style.transform = t.transform;
  box.classList.toggle('no-eye', eyes && !t.zoomed);
  card.classList.toggle('has-offset', offsets.has(id));
  return t;
}

function transformAll() {
  const {width, height} = dimensions();
  const strip = element('grmCandidates');
  strip.style.setProperty('--grm-card-w', width + 'px');
  strip.style.setProperty('--grm-card-h', height + 'px');
  strip.querySelectorAll('img').forEach(transformImage);
  element('grmFitFrames').setAttribute('aria-pressed', String(!zoom));
  element('grmEyeAlignBtn').setAttribute('aria-pressed', String(eyes));
  element('grmAutoSize').setAttribute('aria-pressed', String(!manualWidth));
  element('grmThumbSizeVal').textContent = tileWidth + 'px';
  /** @type {HTMLInputElement} */ (element('grmThumbSizeSlider')).value = String(tileWidth);
  const label = element('grmToolbar').querySelector('[data-zoom="reset"]');
  if (label) label.textContent = zoom ? Math.round(zoom * 100) + '%' : 'Fit';
  element('resetPan').hidden = !offsets.size;
  updateInspectorCrop();
}

export function updateInspectorCrop() {
  const crop = document.getElementById('grmCropRegion');
  if (!crop) return;
  const preview = /** @type {HTMLImageElement} */ (element('currentPhoto'));
  const img = element('grmCandidates').querySelector('.current img');
  crop.hidden = true;
  if (!zoom || page.zoomed?.() || !preview.complete || !preview.naturalWidth || !(img instanceof HTMLImageElement)) return;
  const t = transformImage(img);
  if (!t?.zoomed) return;
  const {width, height} = dimensions();
  const x = Math.max(0, -t.tx);
  const y = Math.max(0, -t.ty);
  const right = Math.min(t.w * t.scale, width - t.tx);
  const bottom = Math.min(t.h * t.scale, height - t.ty);
  if (right <= x || bottom <= y) return;
  const scale = Math.min(preview.clientWidth / t.w, preview.clientHeight / t.h) / t.scale;
  crop.style.left = preview.offsetLeft + (preview.clientWidth - t.w * t.scale * scale) / 2 + x * scale + 'px';
  crop.style.top = preview.offsetTop + (preview.clientHeight - t.h * t.scale * scale) / 2 + y * scale + 'px';
  crop.style.width = (right - x) * scale + 'px';
  crop.style.height = (bottom - y) * scale + 'px';
  crop.hidden = false;
}

export function resetPan() {
  offsets.clear();
  transformAll();
}

function fit() {
  preferEyes = false;
  eyes = false;
  zoom = 0;
  resetPan();
}

export function toggleEyes() {
  if (eyes) return fit();
  if (!page.items().some(eye)) return;
  preferEyes = true;
  eyes = true;
  zoom = zoom || 1;
  resetPan();
}

function bindFrameActions() {
  const strip = element('grmCandidates');
  let dragged = false;
  strip.addEventListener('load', e => {
    if (!(e.target instanceof HTMLImageElement)) return;
    transformImage(e.target);
    if (e.target.closest('.current')) updateInspectorCrop();
  }, true);
  strip.addEventListener('click', e => {
    if ((dragged && e.detail) || page.busy() || !(e.target instanceof Element)) return;
    const card = e.target.closest('.grm-card');
    if (!card) return;
    const id = Number(card.getAttribute('data-photo-id'));
    const action = e.target.closest('button')?.dataset.vote;
    if (action) stageFrameDecision(id, action);
    else focusBurstFrame(id);
  });
  strip.addEventListener('pointerdown', e => {
    dragged = false;
    if (!zoom || e.button !== 0 || !(e.target instanceof Element) || !e.target.closest('.grm-card-img-box')) return;
    const card = e.target.closest('.grm-card');
    if (!card) return;
    const images = e.altKey ? Array.from(strip.querySelectorAll('.grm-card:not([hidden]) img')) : Array.from(card.querySelectorAll('img'));
    const targets = images.map(img => {
      if (!(img instanceof HTMLImageElement)) return null;
      const id = Number(img.closest('.grm-card')?.getAttribute('data-photo-id'));
      const t = transformImage(img);
      if (!t?.zoomed) return null;
      return {id, scale: t.scale, start: offsets.get(id) || {tx: 0, ty: 0}, img};
    });
    const items = page.items();
    /** @param {PointerEvent} move */
    function pan(move) {
      if (items !== page.items() || e.pointerId !== move.pointerId) return;
      const dx = move.clientX - e.clientX, dy = move.clientY - e.clientY;
      if (!dragged && Math.hypot(dx, dy) < 4) return;
      dragged = true;
      for (const target of targets) {
        if (!target) continue;
        offsets.set(target.id, {tx: target.start.tx + dx / target.scale, ty: target.start.ty + dy / target.scale});
        transformImage(target.img);
      }
      element('resetPan').hidden = !offsets.size;
      updateInspectorCrop();
    }
    function end() {
      document.removeEventListener('pointermove', pan);
      document.removeEventListener('pointerup', end);
      document.removeEventListener('pointercancel', end);
    }
    document.addEventListener('pointermove', pan);
    document.addEventListener('pointerup', end);
    document.addEventListener('pointercancel', end);
  });
}

/** @param {PreviewHost} adapter */
export function bindBurstPreviews(adapter) {
  page = adapter;
  bindBurstComparison({
    ...page,
    available: page.items,
    all: page.items,
    isSelected: id => page.selected() === id,
    transform: transformAll,
    setSize(size) {
      if (size?.width === large?.width && size?.height === large?.height) return false;
      large = size;
      return true;
    },
    fitGrid(scroll, count) {
      if (manualWidth || !count) return;
      const width = gridWidth(scroll, count);
      if (width !== tileWidth) {
        tileWidth = width;
        transformAll();
      }
    },
    autoSize() { manualWidth = 0; transformAll(); },
    tileSize(width) { manualWidth = tileWidth = width; transformAll(); },
    fit, eyes: toggleEyes,
    zoom(direction) {
      zoom = direction === 'reset' ? 1 : Math.min(4, Math.max(0.1, (zoom || 1) * (direction === 'in' ? 1.25 : 0.8)));
      transformAll();
    },
  });
  bindFrameActions();
  if (page.alwaysInspect) return;
  const compact = window.matchMedia('(max-width: 750px)');
  if (compact.matches) showBurstInspector(false);
  compact.addEventListener('change', () => showBurstInspector(!compact.matches));
  const stage = document.getElementById('photoStage');
  if (stage) new ResizeObserver(updateInspectorCrop).observe(stage);
}
