import {bindDivider} from './shared.js';
import {el} from './controls.js';
import {keepPosition} from './scroll.js';

const library = el('library');
const inspector = el('libraryInspector');
const sidebar = el('librarySidebar');

/** @param {string} property @param {string} value */
function setWidth(property, value) {
  keepPosition(() => library.style.setProperty(property, value));
}

const left = bindDivider(el('libraryDivider'), sidebar, {
  storage: 'vireo.library.sidebarWidth',
  max: () => Math.min(560, Math.floor(library.clientWidth * 0.48),
    el('inspectorDivider').offsetParent ? library.clientWidth - 640 : Infinity),
  apply: value => setWidth('--lv-sidebar', value),
});
const right = bindDivider(el('inspectorDivider'), inspector, {
  storage: 'vireo.library.inspectorWidth',
  direction: -1,
  max: () => Math.max(270, Math.min(540, library.clientWidth - sidebar.offsetWidth - 420)),
  apply: value => setWidth('--lv-inspector', value),
});

export function layoutPanels() {
  left();
  right();
}
const observer = new ResizeObserver(layoutPanels);
observer.observe(library);
observer.observe(sidebar);
