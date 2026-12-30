import {bindDivider} from './shared.js';
import {el} from './controls.js';
import {bindPanelShortcut} from './keyboard.js';
import {keepPosition} from './scroll.js';

const library = el('library');
const sidebar = el('librarySidebar');
const inspector = el('libraryInspector');
const leftToggle = el('toggleSidebar');
const rightToggle = el('toggleInspector');
const leftDivider = el('libraryDivider');
const rightDivider = el('inspectorDivider');
const sideBySide = matchMedia('(min-width: 761px)');
const wide = matchMedia('(min-width: 1050px)');
const sidebarKey = 'vireo.library.sidebarOpen';
const inspectorKey = 'vireo.library.inspectorOpen';

/** @param {string} property @param {string} value */
function setWidth(property, value) {
  keepPosition(() => library.style.setProperty(property, value));
}

const left = bindDivider(leftDivider, sidebar, {
  storage: 'vireo.library.sidebarWidth',
  max: () => Math.min(560, Math.floor(library.clientWidth * 0.48),
    rightDivider.offsetParent ? library.clientWidth - 640 : Infinity),
  apply: value => setWidth('--lv-sidebar', value),
  collapse: () => leftToggle.click(),
});
const right = bindDivider(rightDivider, inspector, {
  storage: 'vireo.library.inspectorWidth',
  direction: -1,
  max: () => Math.max(270, Math.min(540, library.clientWidth - sidebar.offsetWidth - 420)),
  apply: value => setWidth('--lv-inspector', value),
  collapse: () => rightToggle.click(),
});

function layoutPanels() {
  left();
  right();
}
const observer = new ResizeObserver(layoutPanels);
observer.observe(library);
observer.observe(sidebar);

/** @param {()=>void} refreshInspector */
export function bindPanels(refreshInspector) {
  // Map has its own photo list. Opening its sidebar must not change the
  // layout of the grid when the user goes back to Browse.
  let map = false;
  const mapKey = 'vireo.library.mapSidebarOpen';
  let leftOpen = true;
  let otherLeftOpen = false;
  let rightOpen = false;
  let restore = {left:true, right:false};

  function preferences() {
    const mapOpen = sideBySide.matches && localStorage.getItem(mapKey) === 'true';
    const browseOpen = !sideBySide.matches || localStorage.getItem(sidebarKey) !== 'false';
    leftOpen = map ? mapOpen : browseOpen;
    otherLeftOpen = map ? browseOpen : mapOpen;
    rightOpen = wide.matches && localStorage.getItem(inspectorKey) !== 'false';
    restore = {left:true, right:wide.matches};
  }
  preferences();

  function syncSidebar() {
    sidebar.hidden = leftDivider.hidden = !leftOpen;
    leftToggle.hidden = false;
    leftToggle.setAttribute('aria-expanded',String(leftOpen));
    layoutPanels();
  }

  /** @param {string} tool */
  function sync(tool) {
    const browse = tool === 'browse';
    if (map !== (tool === 'map')) {
      // Tab and narrow-window toggles are temporary. Preserve them until
      // the breakpoint changes instead of rereading the stored preference.
      map = tool === 'map';
      [leftOpen,otherLeftOpen] = [otherLeftOpen,leftOpen];
    }
    rightToggle.hidden = !browse;
    inspector.hidden = rightDivider.hidden = !browse || !rightOpen;
    rightToggle.setAttribute('aria-expanded',String(!inspector.hidden));
    syncSidebar();
  }

  leftToggle.addEventListener('click',() => {
    leftOpen = !leftOpen;
    if (sideBySide.matches) localStorage.setItem(map ? mapKey : sidebarKey,String(leftOpen));
    // Leave the Inspector's in-progress form and requests alone.
    keepPosition(syncSidebar);
    if (leftOpen && !sideBySide.matches) library.scrollTop = 0;
    if (!leftOpen) leftToggle.focus({preventScroll:true});
  });
  rightToggle.addEventListener('click',() => {
    rightOpen = !rightOpen;
    if (wide.matches) localStorage.setItem(inspectorKey,String(rightOpen));
    keepPosition(refreshInspector);
    if (!rightOpen) rightToggle.focus({preventScroll:true});
  });
  el('closeInspector').addEventListener('click',() => rightToggle.click());

  bindPanelShortcut(() => {
    if (rightToggle.hidden) return false;
    if (leftOpen || rightOpen) {
      restore = {left:leftOpen, right:rightOpen};
      leftOpen = rightOpen = false;
    } else {
      leftOpen = restore.left;
      rightOpen = restore.right;
    }
    keepPosition(refreshInspector);
    return true;
  });
  function resize() {
    preferences();
    keepPosition(refreshInspector);
  }
  sideBySide.addEventListener('change',resize);
  wide.addEventListener('change',resize);
  return sync;
}
