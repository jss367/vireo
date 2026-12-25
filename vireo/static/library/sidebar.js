import {el} from './controls.js';
import {keepPosition} from './scroll.js';

const library = el('library');
const inspector = el('libraryInspector');
const sidebar = el('librarySidebar');

/** @param {HTMLElement} handle @param {HTMLElement} pane @param {string} storage
 *  @param {string} property @param {number} direction @param {()=>number} max */
function divider(handle, pane, storage, property, direction, max) {
  const min = Number(handle.getAttribute('aria-valuemin'));
  const width = () => pane.offsetWidth;
  let preferred = Number(localStorage.getItem(storage));

  function layout() {
    if (handle.offsetParent === null) return;
    if (preferred) library.style.setProperty(property, Math.min(max(), Math.max(min, preferred)) + 'px');
    else library.style.removeProperty(property);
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
    start = width() - direction * event.clientX;
  });
  handle.addEventListener('pointermove', event => {
    if (handle.hasPointerCapture(event.pointerId)) resize(start + direction * event.clientX);
  });
  handle.addEventListener('lostpointercapture',persist);
  handle.addEventListener('dblclick', () => {
    preferred = 0;
    keepPosition(layout);
    localStorage.removeItem(storage);
  });
  handle.addEventListener('keydown', event => {
    const step = event.shiftKey ? 50 : 10;
    if (event.key === 'ArrowLeft') resize(width()-step * direction);
    else if (event.key === 'ArrowRight') resize(width()+step * direction);
    else if (event.key === 'Home') resize(min);
    else if (event.key === 'End') resize(max());
    else return;
    event.preventDefault();
    persist();
  });

  layout();
  return layout;
}

const left = divider(el('libraryDivider'), sidebar, 'vireo.library.sidebarWidth', '--lv-sidebar', 1,
  () => Math.min(560, Math.floor(library.clientWidth * 0.48),
    el('inspectorDivider').offsetParent ? library.clientWidth - 640 : Infinity));
const right = divider(el('inspectorDivider'), inspector, 'vireo.library.inspectorWidth', '--lv-inspector', -1,
  () => Math.max(270, Math.min(540, library.clientWidth - sidebar.offsetWidth - 420)));

export function layoutPanels() {
  left();
  right();
}
const observer = new ResizeObserver(layoutPanels);
observer.observe(library);
observer.observe(sidebar);
