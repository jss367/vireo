import { handleNativeMenuCommand, nativeMenuActivePhotoIds, showToast } from './navbar-shared-helpers.js';
import { createPageSearch } from './navbar-page-search.js';
import { closeCommandPalette, revealCommandPalette } from './navbar-command-palette-open.js';
import {
  NAV_ALL_PAGES, NAV_DEFAULT_TABS, _navTabs, navigateToPage,
} from './navbar-tabs.js';

// Enrich the workspace's pages locally. Tasks can open dialogs and should
// never appear as pinnable tabs or displace a page in the unfiltered list.
/** @type {Record<string, {description: string, aliases: string[]}>} */
const pageTasks = {
  pipeline: {description: 'Analyze photos and group encounters', aliases: ['classify', 'classification', 'pipeline']},
  workspace: {description: 'Manage workspace folders', aliases: ['folders', 'folder']},
  location_review: {description: 'Assign places by coordinates or capture time', aliases: ['geotag', 'geotagging', 'GPS', 'GPX']},
  review: {description: 'Confirm or correct suggested species', aliases: ['review species', 'species predictions', 'correct species']},
  pipeline_review: {description: 'Organize encounters and bursts', aliases: ['encounters', 'bursts', 'classic review']},
  pipeline_rapid_review: {description: 'Stage picks and rejects one burst at a time', aliases: ['quick review', 'burst picks']},
  cull: {description: 'Choose keepers from similar photos', aliases: ['keepers', 'culling', 'review keepers']},
  id_conflicts: {description: 'Compare species predictions with keywords', aliases: ['compare species predictions', 'compare species', 'review disagreements']},
};

const videoTask = {id: 'videos', label: 'Manage videos', href: '/browse?panel=videos', aliases: ['video', 'videos', 'clips']};

/** @type {NavPage[]} */
const tasks = [
  videoTask,
  {id: 'backups', label: 'Catalog backups', href: '/settings#catalogBackupsSection', aliases: ['backup', 'backups', 'restore catalog']},
  {id: 'sync', label: 'Review pending changes', href: '/browse?panel=sync', aliases: ['sync', 'sync metadata', 'metadata sync'],
    description: 'Preview changes before syncing metadata'},
  {id: 'export', label: 'Export photos', href: '/browse', aliases: ['export', 'export selected photos']},
  {id: 'compare', label: 'Compare in pairs', href: '/browse', aliases: ['compare', 'compare selected photos', 'compare frames', 'side by side']},
  {id: 'rank', label: 'Rank these photos', href: '/browse', aliases: ['best batch', 'rank this batch', 'rank related frames', 'rank', 'rank selection', 'review ranked photos']},
  {id: 'burst', label: 'Review as a burst', href: '/browse', aliases: ['review burst', 'burst review']},
];

/** @param {NavPage[]} pages */
function palettePages(pages) {
  return pages.map(page => ({...page, ...pageTasks[page.id]}));
}

// Read the count once before showing the overlay, which blocks photo commands.
// Never retain photo IDs across invocations or use this count to execute one.
let browseCount = 0;

/** @param {NavPage} page */
function taskDescription(page) {
  if (!['export', 'compare', 'rank', 'burst'].includes(page.id)) return page.description;
  const minimum = page.id === 'compare' || page.id === 'burst' ? 2 : 1;
  if (page.id === 'export' && /^\/edit\//.test(location.pathname)) return 'Export the current edit';
  if (browseCount < minimum) {
    if (page.id === 'rank') return 'Best Batch · Select photos in Browse to rank similar frames';
    return minimum === 2 ? 'Select at least two photos in Browse' : 'Select photos in Browse';
  }
  const scope = browseCount === 1 ? '1 photo' : browseCount.toLocaleString() + ' photos';
  if (page.id === 'rank') return browseCount === 1 ? 'Best Batch · Find photos related to the selected photo' : 'Best Batch · ' + scope;
  if (page.id === 'compare') return 'Step through the selection · ' + scope;
  return scope;
}

// Seed from the same hardcoded globals the navbar strip uses so the
// palette is usable even when /api/workspace/tabs fails on initial
// load. refreshFromTabsState() replaces these with the workspace's
// actual state on success.
let allPages = palettePages(NAV_ALL_PAGES || []);
let pinnedSet = new Set(NAV_DEFAULT_TABS || []);
let searchPages = createPageSearch(allPages.concat(tasks));
/** @type {NavPage[]} */ let results = [];
let selectedIndex = 0;

function refreshFromTabsState() {
  return fetch('/api/workspace/tabs').then(r => r.json()).then((/** @type {NavTabState} */ state) => {
    if (Array.isArray(state.all_pages) && state.all_pages.length) {
      allPages = palettePages(state.all_pages);
    }
    if (Array.isArray(state.tabs)) {
      pinnedSet = new Set(state.tabs);
    }
    searchPages = createPageSearch(allPages.concat(tasks));
  });
}

function currentNavId() {
  const p = window.location.pathname;
  if (p.startsWith('/pipeline/rapid-review')) return 'pipeline_rapid_review';
  if (p.startsWith('/pipeline/review')) return 'pipeline_review';
  if (p.startsWith('/locations/review')) return 'location_review';
  if (p === '/' || p.startsWith('/browse')) return 'browse';
  return (p.split('/')[1] || '').replace(/-/g, '_');
}

function defaultSorted() {
  // Pinned in pinned-order (use _navTabs if available), then unpinned
  // alphabetically by label.
  const pinnedOrder = (_navTabs ? _navTabs.getTabs() : []);
  const pinnedById = new Map(allPages.map(p => [p.id, p]));
  /** @type {NavPage[]} */ const out = [];
  pinnedOrder.forEach(id => {
    if (pinnedById.has(id)) out.push(/** @type {NavPage} */ (pinnedById.get(id)));
  });
  const unpinned = allPages
    .filter(p => !pinnedSet.has(p.id))
    .sort((a, b) => a.label.localeCompare(b.label));
  return out.concat(unpinned);
}

/** @param {string} query */
function render(query) {
  const list = /** @type {HTMLElement} */ (document.getElementById('cmdPaletteResults'));
  if (!list) return;
  list.textContent = '';
  if (!query) {
    results = defaultSorted();
  } else {
    results = searchPages(query, VireoTextSearch.readOptions('cmdPalette'));
  }
  if (selectedIndex >= results.length) selectedIndex = 0;
  const cur = currentNavId();
  results.forEach((p, idx) => {
    const row = document.createElement('div');
    row.className = 'cmd-palette-result' + (idx === selectedIndex ? ' selected' : '');
    if (p.id === cur) row.classList.add('is-current');
    row.dataset.navId = p.id;
    row.appendChild(document.createTextNode(p.id === 'rank' && browseCount === 1 ? 'Rank related frames' : p.label));
    const description = taskDescription(p);
    if (description) {
      const detail = document.createElement('span');
      detail.className = 'cmd-palette-detail';
      detail.textContent = description;
      row.appendChild(detail);
    }
    if (pinnedSet.has(p.id)) {
      const pin = document.createElement('span');
      pin.className = 'cmd-palette-result-pinned';
      pin.textContent = '📌';
      row.appendChild(pin);
    }
    row.addEventListener('click', () => navigateTo(p));
    list.appendChild(row);
  });
  list.querySelector('.selected')?.scrollIntoView({block: 'nearest'});
}

export function manageVideos() {
  navigateTo(videoTask);
}

/** @param {NavPage} page */
function navigateTo(page) {
  closeCommandPalette();
  // Resolve targets only after closing the palette. The same overlay guards
  // used by desktop commands protect a selection behind a preview or dialog.
  if (page.id === 'export' && (Vireo.pageHook('openPhotoExportModal') || /^\/edit\//.test(location.pathname))) {
    return handleNativeMenuCommand('export_selected');
  }
  const compare = Vireo.pageHook('openBrowseCompare');
  if (compare && ['compare', 'rank', 'burst'].includes(page.id)) {
    const ids = nativeMenuActivePhotoIds();
    if (ids.length < (page.id === 'rank' ? 1 : 2)) {
      showToast(page.id === 'rank' ? 'Select photos in Browse to rank.' : 'Select at least two photos in Browse.', 'warning');
      return;
    }
    if (page.id === 'compare') return compare();
    if (page.id === 'rank') return Vireo.pageHook('openBestBatchForIds')?.(ids);
    return Vireo.pageHook('openSelectedInBurstReview')?.();
  }
  const button = page.id === 'sync' ? document.getElementById('syncBannerReviewButton')
    : page.id === 'videos' ? document.getElementById('openVideos') : null;
  if (button) return button.click();
  navigateToPage(page.href);
}

// Wire input handlers
document.addEventListener('DOMContentLoaded', () => {
  const input = /** @type {HTMLInputElement} */ (document.getElementById('cmdPaletteInput'));
  if (!input) return;
  input.addEventListener('input', () => {
    selectedIndex = 0;
    render(input.value);
  });
  input.addEventListener('keydown', (e) => {
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (results.length === 0) return;
      selectedIndex = (selectedIndex + 1) % results.length;
      render(input.value);
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      if (results.length === 0) return;
      selectedIndex = (selectedIndex - 1 + results.length) % results.length;
      render(input.value);
    } else if (e.key === 'Enter') {
      e.preventDefault();
      const target = results[selectedIndex];
      if (target) navigateTo(target);
    }
  });
});

// Re-fetch state when palette opens (in case tabs changed). If the
// refresh fails (network blip, JSON parse error), still open the
// palette with whatever state we already have — a stale-but-open
// palette beats a no-op shortcut.
export function openCommandPalette() {
  // Short-circuit before the tab-state refresh when a managed dialog is
  // active: revealCommandPalette's own hasActive() guard already refuses to reveal
  // the inert overlay, so skip the useless /api/workspace/tabs round
  // trip and parallel the F1/openHelpModal no-op from help.js.
  if (window.VireoDialog && window.VireoDialog.hasActive && window.VireoDialog.hasActive()) return;
  selectedIndex = 0;
  const open = () => {
    browseCount = Vireo.pageHook('openBrowseCompare') ? nativeMenuActivePhotoIds().length : 0;
    revealCommandPalette();
  };
  refreshFromTabsState().then(open, open);
}
export var renderCommandPalette = render;

refreshFromTabsState();
