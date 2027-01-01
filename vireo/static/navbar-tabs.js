import { createPageSearch } from './navbar-page-search.js';
import { vireoSyncNumberedNavigation } from './navbar-command-palette-open.js';
import { _applyNavHotkeyHints, appendNavigationKeys } from './navbar-tab-reorder-hotkeys.js';

/* ---------- Unified tab strip + ephemeral slot + overflow ---------- */
// Browse always opens the Library, including from a tab that has not opened
// it yet. Leaving the editor focuses the current photo within the returning
// view. A photo_id link would open a different view even when the photo
// still matches.
/** @type {NavbarApi['vireoResolveNavigationHref']} */ export function vireoResolveNavigationHref(path) {
  if (path === '/browse') {
    const match = window.location.pathname.match(/^\/edit\/(\d+)\/?$/);
    return '/library?tool=browse' + (match ? '&focus=' + encodeURIComponent(match[1] || '') : '');
  }
  const tool = document.documentElement.dataset.libraryMode && window.libraryToolForPath(path);
  return tool ? '/library?tool=' + tool : path;
}

/** @param {string} path */
function switchLibraryTool(path) {
  const open = Vireo.pageHook('openLibraryTool');
  const tool = open && window.libraryToolForPath(path);
  if (!open || !tool) return false;
  open(tool);
  return true;
}

/** Route in-app navigation through the current page's unsaved-work prompt.
 * @param {string} path */
export function navigateToPage(path) {
  if (switchLibraryTool(path)) return;
  const href = vireoResolveNavigationHref(path);
  const navigate = Vireo.pageHook('navigateFromPage');
  if (navigate) return navigate(() => window.location.assign(href));
  window.location.href = href;
}

// Hardcoded fallbacks so the strip has something to render even when
// /api/catalog/tabs fails (network error, 5xx, invalid JSON). Without
// these, a transient fetch failure on first load leaves the navbar
// empty and breaks tab-based keyboard flows (cmd+1..9, Ctrl+Tab,
// drag/close). Templates are Jinja-free by policy, so we mirror the
// canonical lists here — keep in sync with:
//   - vireo/app.py:ALL_PAGES        (page registry)
//   - vireo/db.py:DEFAULT_TABS      (default pinned-tabs list)
export var NAV_DEFAULT_TABS = [
  'import', 'browse', 'pipeline', 'pipeline_review',
  'review', 'jobs',
  'highlights', 'website', 'storage', 'settings'
];
export var NAV_ALL_PAGES = [
  {id: 'import',          label: 'Import',          href: '/import',
   keywords: 'import add photos card copy ingest new'},
  {id: 'pipeline',        label: 'Process',         href: '/pipeline',
   keywords: 'process classify detect group stages'},
  {id: 'jobs',            label: 'Jobs',            href: '/jobs'},
  {id: 'pipeline_review', label: 'Review by encounter', href: '/pipeline/review',
   keywords: 'process review by encounter bursts'},
  {id: 'pipeline_rapid_review', label: 'Review queues', href: '/pipeline/rapid-review',
   keywords: 'rapid review bursts unreviewed picks later'},
  {id: 'review', label: 'Identify', href: '/review',
   keywords: 'review predictions species classify'},
  {id: 'cull', label: 'Cull', href: '/cull',
   keywords: 'cull review by species compare favorites keepers'},
  {id: 'misses', label: 'Possible misses', href: '/misses',
   keywords: 'misses detection review queue'},
  {id: 'highlights',      label: 'Highlights',   href: '/highlights',
   keywords: 'life list species checklist explorer portfolio'},
  {id: 'website',         label: 'Website',         href: '/website',
   keywords: 'publish export site photos'},
  {id: 'inaturalist',    label: 'iNaturalist',    href: '/inaturalist'},
  {id: 'browse',          label: 'Browse',          href: '/browse'},
  {id: 'edit',            label: 'Edit',            href: '/edit'},
  {id: 'map',             label: 'Map',             href: '/map'},
  {id: 'location_review', label: 'Review Photo Locations', href: '/locations/review',
   keywords: 'location review map coordinates collections gps places'},
  {id: 'dashboard',       label: 'Dashboard',       href: '/dashboard'},
  {id: 'storage',         label: 'Storage',         href: '/storage'},
  {id: 'audit',           label: 'Audit',           href: '/audit'},
  {id: 'card_cleanup',    label: 'Card cleanup',    href: '/card-cleanup',
   keywords: 'card cleanup free space delete verified memory card format sd'},
  {id: 'move',            label: 'Organize',        href: '/move',
   keywords: 'move photos folders archive organize originals date location rules'},
  {id: 'id_conflicts',    label: 'ID Conflicts',    href: '/id-conflicts',
   keywords: 'compare conflict prediction model disagreement species keyword classify review'},
  {id: 'settings',        label: 'Settings',        href: '/settings'},
  {id: 'library_tools',   label: 'Folders and history', href: '/library-tools',
   keywords: 'library tools folders local copies imported history work locally'},
  {id: 'lightroom',       label: 'Lightroom',       href: '/lightroom'},
  {id: 'shortcuts',       label: 'Shortcuts',       href: '/shortcuts'},
  {id: 'keywords',        label: 'Keywords',        href: '/keywords'},
  {id: 'duplicates',      label: 'Duplicates',      href: '/duplicates'},
  {id: 'system_health',   label: 'System Health',   href: '/system-health',
   keywords: 'troubleshooting diagnostics support checks help'},
  {id: 'logs',            label: 'Logs',            href: '/logs'}
];

const STRIP   = () => /** @type {HTMLElement} */ (document.getElementById('navTabStrip'));
const OVERBTN = () => /** @type {HTMLButtonElement} */ (document.getElementById('navOverflowBtn'));
const OVERMENU = () => /** @type {HTMLElement} */ (document.getElementById('navOverflowMenu'));

// Seed from hardcoded fallbacks; the fetch below replaces them with
// the library's actual tabs on success, but if the fetch fails the
// defaults remain so the strip is never empty.
let TABS = NAV_DEFAULT_TABS.slice();
let ALL_PAGES = NAV_ALL_PAGES.slice();
/** @type {Record<string,NavPage>} */ let pageById = {};
ALL_PAGES.forEach(p => { pageById[p.id] = p; });

/** @param {string} url @param {Record<string,unknown>} body */
function postJSON(url, body) {
  return fetch(url, {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body || {}),
  }).then(r => r.json());
}

export function currentPageId() {
  const p = window.location.pathname;
  if (p === '/library') {
    const tool = new URLSearchParams(window.location.search).get('tool') || 'browse';
    if (tool === 'life-list' || tool === 'highlights') return 'highlights';
    return ALL_PAGES.find(page => window.libraryToolForPath(page.href) === tool)?.id || 'browse';
  }
  if (p === '/life-list') return 'highlights';
  if (p.startsWith('/pipeline/rapid-review')) return 'pipeline_rapid_review';
  if (p.startsWith('/pipeline/review')) return 'pipeline_review';
  if (p.startsWith('/locations/review')) return 'location_review';
  if (p === '/' || p.startsWith('/browse')) return 'browse';
  const seg = (p.split('/')[1] || '').replace(/-/g, '_');
  return seg;
}

// A pinned view keeps its own tab. Otherwise its section owns the strip,
// while Pages and the secondary navigation still identify the actual view.
function currentNavId() {
  const id = currentPageId();
  if (TABS.includes(id) || window.location.pathname === '/library') return id;
  if (id === 'id_conflicts' && TABS.includes('review')) return 'review';
  if (['pipeline_rapid_review', 'cull', 'misses', 'best_batch'].includes(id)
      && TABS.includes('pipeline_review')) return 'pipeline_review';
  return id;
}

function syncReviewNavigation() {
  const nav = document.querySelector('.review-navigation');
  if (!nav) return;
  const id = currentPageId();
  const active = id === 'misses' ? 'pipeline_rapid_review' : id;
  for (const link of nav.querySelectorAll('a')) {
    if (link.getAttribute('href') === pageById[active]?.href) {
      link.setAttribute('aria-current', active === id ? 'page' : 'location');
    }
  }
  const pin = nav.querySelector('button');
  if (!pin) return;
  pin.hidden = currentNavId() === id || !pageById[id];
  pin.title = 'Pin ' + (pageById[id]?.label || '') + ' as a separate tab';
  pin.onclick = () => pinTab(id);
}

/** @param {NavPage} page @param {{ephemeral?: boolean} | undefined} [opts] */
function buildTabAnchor(page, opts) {
  const a = document.createElement('a');
  a.href = vireoResolveNavigationHref(page.href);
  // The editor swaps photos with history.replaceState(), without rebuilding
  // the tab strip. Resolve again at activation time so Prev/Next and search
  // navigation cannot leave Browse pointing at the previous photo.
  a.addEventListener('click', event => {
    a.href = vireoResolveNavigationHref(page.href);
    if (event.defaultPrevented || event.button || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    if (switchLibraryTool(page.href)) event.preventDefault();
  });
  a.draggable = false;
  a.className = 'nav-tab';
  if (opts && opts.ephemeral) a.classList.add('is-ephemeral');
  a.dataset.navId = page.id;
  a.dataset.testid = 'nav-' + page.id;
  a.appendChild(document.createTextNode(page.label));
  if (page.id === 'jobs') {
    const badge = document.createElement('span');
    badge.className = 'nav-job-badge';
    badge.id = 'navJobBadge';
    a.appendChild(badge);
  }
  if (opts && opts.ephemeral) {
    const pin = document.createElement('span');
    pin.className = 'nav-tab-pin';
    pin.title = 'Pin tab';
    pin.dataset.testid = 'nav-tab-pin-' + page.id;
    pin.textContent = '📌';
    pin.addEventListener('click', (ev) => {
      ev.preventDefault();
      ev.stopPropagation();
      pinTab(page.id);
    });
    a.appendChild(pin);
  }
  const close = document.createElement('span');
  close.className = 'nav-tab-close';
  close.title = 'Close tab';
  close.innerHTML = '&times;';
  close.addEventListener('click', (ev) => {
    ev.preventDefault();
    ev.stopPropagation();
    if (opts && opts.ephemeral) clearEphemeral(); else unpinTab(page.id);
  });
  a.appendChild(close);
  return a;
}

function applyActiveClass() {
  const cur = currentNavId();
  /** @type {NodeListOf<HTMLAnchorElement>} */ (STRIP().querySelectorAll('a.nav-tab')).forEach(a => {
    const active = a.dataset.navId === cur;
    a.classList.toggle('active', active);
    if (active) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  });
}

/** @type {string | null} */ let scrollKey = null;

function saveStripScroll() {
  const strip = STRIP();
  if (scrollKey && strip?.childElementCount) sessionStorage.setItem(scrollKey, String(strip.scrollLeft));
}

// Keep clipped tabs in the scroll layout so wheel and keyboard navigation
// can reveal them. Observe the anchors because their widths can also change
// after rendering (hotkey hints, job count, or a font finishing loading).
/** @type {ResizeObserver | undefined} */
let tabSizeObserver;
// The strip's widths when fitTabs() last ran.
let fittedLayout = '';
// The strip's scroll position when fitTabs() last ran. A different position
// means the user scrolled the strip, or the browser moved it for them.
let fittedScroll = 0;
// The space on each side of the active tab then, carried through the user's
// scrolls. A negative side is cut off.
/** @type {{left: number, right: number} | null} */
let fittedMargins = null;
// Whether a layout change brings the active tab back into view. A freshly
// drawn strip starts with it on, and scrolling that tab out of view turns
// it off until a scroll shows the tab again.
let followActive = true;

function updateTabVisibility() {
  const strip = STRIP();
  const bounds = strip.getBoundingClientRect();
  for (const tab of Array.from(strip.children)) {
    const rect = tab.getBoundingClientRect();
    // One pixel of slack accommodates rounding at the scroll limit.
    tab.classList.toggle('is-clipped', rect.left < bounds.left - 1 || rect.right > bounds.right + 1);
  }
}

// A mouse wheel only scrolls vertically, so over an overflowing strip it
// moves the tabs sideways instead. A sideways gesture keeps its own scroll.
// At the boundary in the wheel direction the strip cannot move, so the
// wheel falls through to the page instead of being swallowed in place.
// Firefox and some devices report deltaY in lines or pages, not pixels
// (WheelEvent.deltaMode 1 or 2), so a 1-3 raw delta would advance the
// strip by 1-3 pixels while preventDefault() swallowed the native scroll.
/** @param {WheelEvent} event */
function scrollStripWithWheel(event) {
  const strip = STRIP();
  if (event.ctrlKey || Math.abs(event.deltaY) <= Math.abs(event.deltaX)) return;
  if (strip.scrollWidth <= strip.clientWidth) return;
  const hidden = strip.scrollWidth - strip.clientWidth;
  if (event.deltaY > 0 && hidden - strip.scrollLeft <= 1) return;
  if (event.deltaY < 0 && strip.scrollLeft <= 1) return;
  event.preventDefault();
  const step = event.deltaMode === 1 ? event.deltaY * 16
             : event.deltaMode === 2 ? event.deltaY * strip.clientWidth
             : event.deltaY;
  strip.scrollLeft += step;
}

function activeMargins() {
  const strip = STRIP();
  const active = strip.querySelector('a.active')?.getBoundingClientRect();
  if (!active) return null;
  const bounds = strip.getBoundingClientRect();
  return {left: active.left - bounds.left, right: bounds.right - active.right};
}

// A page opens with the strip where the last page left it, which can put the
// current page's tab out of view. The view picker, shortcut hints and Jobs
// badge can also resize the strip after the first paint. Bring the active
// tab into view when the strip is drawn and keep it there across layout
// changes, unless the user has since scrolled it out of view.
function fitTabs() {
  const strip = STRIP();
  noteScroll();
  const margins = followActive ? activeMargins() : null;
  if (margins && margins.left < 0) strip.scrollLeft -= Math.ceil(-margins.left);
  else if (margins && margins.right < 0) strip.scrollLeft += Math.ceil(-margins.right);
  fittedLayout = stripLayout();
  fittedScroll = strip.scrollLeft;
  fittedMargins = activeMargins();
  // At the scroll limit a fractional strip width can leave the active tab
  // less than a pixel over the edge. That rounding isn't part of the next
  // user scroll, even if the strip also shrinks in the same frame.
  if (followActive && fittedMargins) {
    if (fittedMargins.left < 0 && fittedMargins.left >= -1) fittedMargins.left = 0;
    if (fittedMargins.right < 0 && fittedMargins.right >= -1) fittedMargins.right = 0;
  }
  updateTabVisibility();
}

function stripLayout() {
  const {clientWidth, scrollWidth} = STRIP();
  return clientWidth + '/' + scrollWidth;
}

// A scroll that fitTabs() did not make decides whether the active tab is
// still followed. While it is, the scroll is judged by its own distance from
// the last fit: a layout change can land in the same frame, and the tab it
// pushes out of view was not scrolled away by the user. A strip that widens
// lowers its scroll limit, and the browser pulls a strip resting at its end
// back with it; that move is judged by where the tab now is.
function noteScroll() {
  const strip = STRIP();
  const moved = strip.scrollLeft - fittedScroll;
  if (!moved) return;
  fittedScroll = strip.scrollLeft;
  const clamped = moved < 0 && strip.scrollLeft >= strip.scrollWidth - strip.clientWidth - 1;
  const margins = followActive && fittedMargins && !clamped
    ? {left: fittedMargins.left - moved, right: fittedMargins.right + moved}
    : activeMargins();
  if (!margins) return;
  fittedMargins = margins;
  // The same pixel of slack as updateTabVisibility().
  followActive = margins.left >= -1 && margins.right >= -1;
}

// Scroll events arrive before resize observations in a frame. When the strip
// or its tabs changed width in that frame, fit again before hiding tabs.
function onStripScroll() {
  noteScroll();
  if (stripLayout() === fittedLayout) updateTabVisibility();
  else fitTabs();
}

function watchStripOverflow() {
  const strip = STRIP();
  if (!tabSizeObserver) {
    tabSizeObserver = new ResizeObserver(fitTabs);
    strip.addEventListener('scroll', onStripScroll, {passive: true});
    strip.addEventListener('wheel', scrollStripWithWheel, {passive: false});
    strip.addEventListener('focusin', event => {
      const tab = event.target;
      if (!(tab instanceof HTMLAnchorElement)) return;
      // Restoring focus from Pages can land on a hidden tab while the
      // strip is still adjusting to the shortcut labels.
      const clipped = tab.classList.contains('is-clipped');
      if (clipped || tab.matches(':focus-visible')) {
        tab.scrollIntoView({block: 'nearest', inline: clipped ? 'center' : 'nearest'});
        updateTabVisibility();
      }
    });
  }
  const observer = tabSizeObserver;
  observer.disconnect();
  observer.observe(strip);
  strip.querySelectorAll('.nav-tab').forEach(tab => observer.observe(tab));
  fitTabs();
}

/** @param {string | null} nextScrollKey */
function renderStrip(nextScrollKey = scrollKey) {
  const strip = STRIP();
  if (!strip) return;
  let scrollLeft = strip.scrollLeft;
  if (nextScrollKey !== scrollKey) {
    saveStripScroll();
    scrollKey = nextScrollKey;
    scrollLeft = scrollKey ? Number(sessionStorage.getItem(scrollKey)) || 0 : 0;
  }
  syncReviewNavigation();
  strip.textContent = '';
  TABS.forEach(id => {
    const page = pageById[id];
    if (page) strip.appendChild(buildTabAnchor(page, {ephemeral: false}));
  });
  // Ephemeral tab: only if currently on an unpinned page
  const cur = currentNavId();
  if (cur && !TABS.includes(cur) && pageById[cur]) {
    strip.appendChild(buildTabAnchor(pageById[cur], {ephemeral: true}));
  }
  strip.scrollLeft = scrollLeft;
  followActive = true;
  fittedScroll = strip.scrollLeft;
  applyActiveClass();
  watchStripOverflow();
  if (OVERMENU() && !OVERMENU().hidden) rebuildPagesMenu();
  if (vireoSyncNumberedNavigation) vireoSyncNumberedNavigation();
  // Refresh keyboard hints after the tabs are
  // built async, so the initial DOM-ready call doesn't see them.
  if (typeof _applyNavHotkeyHints === 'function') {
    _applyNavHotkeyHints();
  }
}

const pageSearch = /** @type {HTMLInputElement} */ (document.getElementById('navPageSearch'));
const pageResults = document.getElementById('navPageResults');
/** @type {ReturnType<typeof createPageSearch>} */ let searchPages;

function rebuildPagesMenu() {
  searchPages = createPageSearch(ALL_PAGES);
  renderPageResults();
}

function renderPageResults() {
  if (!pageResults) return;
  pageResults.replaceChildren();
  pageResults.scrollTop = 0;
  const query = pageSearch.value.trim();
  const pages = query ? searchPages(query)
    : ALL_PAGES.slice().sort((a, b) => a.label.localeCompare(b.label, 'en'));
  if (!pages.length) {
    const empty = document.createElement('div');
    empty.setAttribute('role', 'status');
    empty.textContent = 'No pages found';
    pageResults.appendChild(empty);
    return;
  }
  const cur = currentPageId();
  const grouped = !query && document.documentElement.dataset.libraryMode;
  // Website uses the sidebar in its own document so saved publishing
  // destinations can restore a source without changing the tab's view.
  // Highlights reads the tab's view on its own page.
  /** @param {NavPage} page */
  const usesView = page => ['/website', '/highlights'].includes(page.href) || !!window.libraryToolForPath(page.href);
  if (grouped) pages.sort((a, b) => Number(usesView(b)) - Number(usesView(a)));
  let section = '';
  pages.forEach(page => {
    const label = usesView(page) ? 'Current photo view' : 'Other pages';
    if (grouped && section !== label) {
      section = label;
      const heading = document.createElement('div');
      heading.className = 'nav-page-heading';
      heading.textContent = label;
      pageResults.append(heading);
    }
    const item = document.createElement('button');
    item.type = 'button';
    item.className = 'nav-overflow-item';
    if (page.id === cur) item.setAttribute('aria-current', 'page');
    item.textContent = page.label;
    appendNavigationKeys(item, page.id);
    if (TABS.includes(page.id)) {
      const pin = document.createElement('span');
      pin.className = 'nav-page-pin';
      pin.title = 'Pinned tab';
      pin.setAttribute('aria-hidden', 'true');
      pin.textContent = '📌';
      item.setAttribute('aria-description', ['Pinned tab', item.getAttribute('aria-description')].filter(Boolean).join(' · '));
      item.appendChild(pin);
    }
    item.addEventListener('click', () => {
      closePagesMenu();
      OVERBTN().focus();
      navigateToPage(page.href);
    });
    pageResults.appendChild(item);
  });
}

pageSearch?.addEventListener('input', renderPageResults);
OVERMENU()?.addEventListener('keydown', event => {
  if (!pageResults || event.isComposing) return;
  const rows = Array.from(pageResults.querySelectorAll('button'));
  if (event.key === 'Enter' && event.target === pageSearch) {
    event.preventDefault();
    rows[0]?.click();
  } else if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
    event.preventDefault();
    const controls = [pageSearch, ...rows];
    const index = controls.findIndex(control => control === event.target);
    const step = event.key === 'ArrowDown' ? 1 : -1;
    controls[(index + step + controls.length) % controls.length]?.focus();
  }
});

/** @type {NavbarApi['toggleOverflowMenu']} */ export function toggleOverflowMenu(ev) {
  if (ev) ev.stopPropagation();
  const menu = OVERMENU();
  const btn = OVERBTN();
  if (!menu || !btn) return;
  menu.hidden = !menu.hidden;
  btn.setAttribute('aria-expanded', String(!menu.hidden));
  if (!menu.hidden) {
    pageSearch.value = '';
    rebuildPagesMenu();
    pageSearch.focus();
  }
}

document.addEventListener('click', event => {
  if (!(/** @type {Element} */ (event.target)).closest('.nav-pages')) closePagesMenu();
});

document.addEventListener('keydown', event => {
  if (event.key === 'Escape' && OVERMENU() && !OVERMENU().hidden) {
    event.preventDefault();
    event.stopPropagation();
    closePagesMenu();
    OVERBTN().focus();
  }
}, true);

function closePagesMenu() {
  const menu = OVERMENU();
  if (menu && !menu.hidden) {
    menu.hidden = true;
    OVERBTN().setAttribute('aria-expanded', 'false');
  }
}

/** @param {string} navId */
function adjacentTabId(navId) {
  const idx = TABS.indexOf(navId);
  if (idx === -1) return null;
  if (idx + 1 < TABS.length) return TABS[idx + 1];
  if (idx - 1 >= 0) return TABS[idx - 1];
  return null;
}

/** @param {string} navId */
function unpinTab(navId) {
  const isOnTab = currentNavId() === navId;
  const nextId = isOnTab ? adjacentTabId(navId) : null;
  postJSON('/api/catalog/tabs/unpin', {nav_id: navId}).then(() => {
    if (isOnTab) {
      navigateToPage(
        (nextId && pageById[nextId]?.href) || '/browse'
      );
    }
    // Tools on /library switch in place without a page load, so the strip
    // must reload the pinned tabs itself.
    return fetchAndRender();
  });
}

function clearEphemeral() {
  // The temporary tab follows the last pinned tab in the scrollable strip.
  const adjId = TABS[TABS.length - 1];
  const next = adjId ? pageById[adjId] : null;
  navigateToPage(
    next ? next.href : '/browse'
  );
}

/** @type {NavbarApi['pinTab']} */ function pinTab(navId) {
  return postJSON('/api/catalog/tabs/pin', {nav_id: navId})
    .then(() => fetchAndRender());
}

function fetchAndRender() {
  return fetch('/api/catalog/tabs')
    .then(r => r.json())
    .then((/** @type {NavTabState} */ state) => {
      TABS = (state && state.tabs) || [];
      ALL_PAGES = (state && state.all_pages) || [];
      pageById = {};
      ALL_PAGES.forEach(p => { pageById[p.id] = p; });
      renderStrip(state?.workspace_id == null ? null : 'vireo_nav_scroll_' + state.workspace_id);
      return state;
    })
    .catch(err => {
      // Preserve previously-seeded state (server-rendered defaults on
      // first load, or the last successful fetch afterward) so the
      // strip still renders. Without this, a transient failure makes
      // the navbar disappear and breaks cmd+1..9 / Ctrl+Tab.
      console.warn('[nav] /api/catalog/tabs failed; keeping current state', err);
      renderStrip();
    });
}

window.addEventListener('pagehide', saveStripScroll);
window.addEventListener('vireo:library-tool', () => renderStrip());

// Expose for the palette + drag-reorder code in the next scripts
/** @type {NavTabs} */
export var _navTabs = {
  fetchAndRender,
  getTabs: () => TABS.slice(),
  getAllPages: () => ALL_PAGES.slice(),
  setTabs: (newOrder) => {
    return postJSON('/api/catalog/tabs/reorder', {tabs: newOrder})
      .then(() => fetchAndRender());
  },
};

export function vireoRefreshNavigationHrefs() {
  const browse = pageById.browse;
  if (!browse) return;
  /** @type {NodeListOf<HTMLAnchorElement>} */ (document.querySelectorAll('.nav-tab[data-nav-id="browse"]')).forEach(a => {
    a.href = vireoResolveNavigationHref(browse.href);
  });
}

// The tab strip only needs the navbar DOM above, not the full page. Start it
// immediately so pages with slow blocking scripts (notably /map's Leaflet
// CDN scripts) still show an ephemeral tab that can be pinned.
if (STRIP()) {
  fetchAndRender();
} else if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', fetchAndRender);
} else {
  fetchAndRender();
}
