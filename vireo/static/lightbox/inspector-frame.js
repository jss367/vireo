/* One verified original supplies all crops, including saved regions whose
 * detection no longer exists. Never infer a match from the nearest box. */
import { loadSubjectFrame } from './subject-box.js';
import { _lbSourceOverlaysAvailable } from './overlays.js';
import { vireoLightboxViewport } from './state.js';

/** @param {number} photoId */
export async function inspectorFrame(photoId) {
  const {blob, frameId} = await loadSubjectFrame(photoId);
  if (!frameId) throw new Error('Could not verify the original photo.');
  const image = new Image();
  image.src = URL.createObjectURL(blob);
  try {
    await image.decode();
    return {image, frameId};
  } finally {
    URL.revokeObjectURL(image.src);
  }
}

/** @param {HTMLImageElement} image @param {NavBox} box */
export function subjectCrop(image, box) {
  const canvas = document.createElement('canvas');
  const w = image.naturalWidth, h = image.naturalHeight;
  const width = w * box.w, height = h * box.h;
  const scale = Math.min(1, 640 / Math.max(width, height));
  canvas.width = Math.max(1, Math.round(width * scale));
  canvas.height = Math.max(1, Math.round(height * scale));
  canvas.getContext('2d')?.drawImage(image, w * box.x, h * box.y, width, height, 0, 0, canvas.width, canvas.height);
  return canvas;
}

/** @param {InspectorSubject} subject @param {number} index @param {boolean} selected
 * @param {string} label @param {() => void} select */
export function subjectPin(subject, index, selected, label, select) {
  const pin = document.createElement('button');
  const {x, y, w, h} = subject.box;
  pin.type = 'button';
  pin.textContent = String(index + 1);
  pin.setAttribute('aria-label', label);
  pin.setAttribute('aria-pressed', String(selected));
  pin.title = label;
  pin.style.left = (x + w / 2) * 100 + '%';
  const below = y < .14 && y + h < .87;
  pin.style.top = (below ? y + h : y) * 100 + '%';
  pin.classList.toggle('below', below);
  pin.classList.toggle('inside', !below && y < .14);
  pin.addEventListener('click', event => {
    event.stopPropagation();
    select();
  });
  return pin;
}

/** @param {NavBox} box */
export function zoomSubject(box) {
  if (!_lbSourceOverlaysAvailable()) return;
  const viewport = vireoLightboxViewport;
  viewport.cancelRestore();
  viewport.recomputeNativeZoom();
  viewport.applyView({
    zoom: Math.max(1.2, .85 / Math.max(box.w, box.h)), oneToOne: false,
    centerX: box.x + box.w / 2, centerY: box.y + box.h / 2, pending1To1: false,
  });
}
