// Rapid Review presents the same frames as Process Review. Only this page's
// decision history can change flags, even while viewing a subset of the burst.
import { currentPhoto, decideFrame, selectPhoto } from './decisions.js';
import { photoPreviewUrl } from './photo-urls.js';
import {
  bindBurstComparison, decisionButtons, escapeAttr, escapeHtml, focusBurstFrame, frameTransform,
  gridWidth, hasGeometricEdit, resetBurstComparison, showBurstInspector, stageFrameDecision,
  syncBurstComparison, thumbnailUrl, usableEye,
} from './shared.js';
import { rapid } from './state.js';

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
/** @type {RapidPhoto[] | null} */
let rendered = null;

/** @param {RapidPhoto} photo */
function eye(photo) {
  return usableEye(photo, hasGeometricEdit);
}

/** @param {RapidPhoto} photo @param {number} index */
function tile(photo, index) {
  const number = index + 1;
  const name = photo.filename || 'Photo ' + photo.id;
  const sharpness = photo.subject_tenengrad == null ? '' : 'S: ' + Math.round(photo.subject_tenengrad);
  return '<div class="grm-card" data-number="' + number + '" data-photo-id="' + photo.id + '">' +
    '<div class="grm-card-img-box"><img loading="lazy" draggable="false" alt="' + escapeAttr(name) +
    '" src="' + photoPreviewUrl(photo.id) + '"><span class="grm-card-data"></span>' +
    '<span class="grm-fallback">No usable eye · full frame</span></div>' +
    '<div class="grm-card-info"><span class="grm-card-species">' + escapeHtml(name) +
    '</span><span class="grm-card-scores">' + sharpness + '</span></div>' + decisionButtons(number) + '</div>';
}

export function renderComparison() {
  const changed = rendered !== rapid.items;
  if (changed) {
    rendered = rapid.items;
    resetBurstComparison(true);
    offsets.clear();
    const detected = rapid.items.filter(eye).length;
    eyes = preferEyes && detected > 0 && rapid.items.length > 1;
    zoom = eyes ? 1 : 0;
    const button = /** @type {HTMLButtonElement} */ (element('grmEyeAlignBtn'));
    button.disabled = !detected;
    button.textContent = detected ? 'Eyes · ' + detected + '/' + rapid.items.length : 'No eyes detected';
    element('grmCandidates').innerHTML = rapid.items.map(tile).join('');
  }
  syncBurstComparison();
  element('grmCandidates').querySelectorAll('.grm-card').forEach(node => {
    node.setAttribute('data-reviewed', String(rapid.reviewed.has(Number(node.getAttribute('data-photo-id')))));
  });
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
  const photo = rapid.photoMap[id];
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
  const crop = element('grmCropRegion');
  const preview = /** @type {HTMLImageElement} */ (element('currentPhoto'));
  const img = element('grmCandidates').querySelector('.current img');
  crop.hidden = true;
  if (!zoom || rapid.zoomed || !preview.complete || !preview.naturalWidth || !(img instanceof HTMLImageElement)) return;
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
  if (!rapid.items.some(eye)) return;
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
    if ((dragged && e.detail) || !rapid.seeded || rapid.applying || !(e.target instanceof Element)) return;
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
    const items = rapid.items;
    /** @param {PointerEvent} move */
    function pan(move) {
      if (items !== rapid.items || e.pointerId !== move.pointerId) return;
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

export function bindRapidComparison() {
  bindBurstComparison({
    available: () => rapid.items,
    all: () => rapid.items,
    selected: () => currentPhoto()?.id ?? null,
    isSelected: id => currentPhoto()?.id === id,
    picks: () => rapid.picks,
    rejects: () => rapid.rejects,
    counts() {
      const remaining = rapid.items.length - rapid.reviewed.size;
      const later = rapid.reviewed.size - rapid.picks.size - rapid.rejects.size;
      const status = rapid.picks.size + ' kept · ' + rapid.rejects.size + ' rejected · ' + remaining + ' unmarked';
      return later ? status + ' · ' + later + ' for review' : status;
    },
    busy: () => rapid.applying || !rapid.seeded,
    select: selectPhoto,
    decide: decideFrame,
    thumbnail: thumbnailUrl,
    escape: escapeAttr,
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
  const compact = window.matchMedia('(max-width: 750px)');
  if (compact.matches) showBurstInspector(false);
  compact.addEventListener('change', () => showBurstInspector(!compact.matches));
  new ResizeObserver(updateInspectorCrop).observe(element('photoStage'));
}
