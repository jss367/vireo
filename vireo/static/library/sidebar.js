import {el} from './controls.js';
import {keepPosition} from './scroll.js';

const library = el('library');
const handle = el('libraryDivider');
const storage = 'vireo.library.sidebarWidth';
const min = 210;
const max = () => Math.min(560, Math.floor(library.clientWidth * 0.48));
const width = () => handle.offsetLeft - library.offsetLeft;
let preferred = Number(localStorage.getItem(storage));

function layout() {
  if (handle.offsetParent === null) return;
  if (preferred) library.style.setProperty('--lv-sidebar', Math.min(max(), Math.max(min, preferred)) + 'px');
  else library.style.removeProperty('--lv-sidebar');
  handle.setAttribute('aria-valuemax',String(max()));
  handle.setAttribute('aria-valuenow',String(width()));
}

/** @param {number} next */
function resize(next) {
  preferred = Math.min(max(),Math.max(min,next));
  keepPosition(layout);
}
function persist() { localStorage.setItem(storage, String(preferred)); }

let start = 0;
handle.addEventListener('pointerdown', event => {
  if (event.button || !event.isPrimary) return;
  handle.setPointerCapture(event.pointerId);
  start = width() - event.clientX;
});
handle.addEventListener('pointermove', event => {
  if (handle.hasPointerCapture(event.pointerId)) resize(start + event.clientX);
});
handle.addEventListener('lostpointercapture',persist);
handle.addEventListener('dblclick', () => {
  preferred = 0;
  keepPosition(layout);
  localStorage.removeItem(storage);
});
handle.addEventListener('keydown', event => {
  const step = event.shiftKey ? 50 : 10;
  if (event.key === 'ArrowLeft') resize(width()-step);
  else if (event.key === 'ArrowRight') resize(width()+step);
  else if (event.key === 'Home') resize(min);
  else if (event.key === 'End') resize(max());
  else return;
  event.preventDefault();
  persist();
});
new ResizeObserver(layout).observe(library);
layout();
