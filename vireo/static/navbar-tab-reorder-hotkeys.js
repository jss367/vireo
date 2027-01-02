import {collision, commandRows, photoKey, SCOPE_LABELS, SHORTCUT_DEFAULTS, SHORTCUT_LABELS} from './shortcuts/labels.js';
import { navbarState } from './navbar-state.js';
import { legacyNavigation, vireoNumberedNavigationPages, vireoSetNumberedNavigationMode } from './navbar-command-palette-open.js';
import { NAV_ALL_PAGES, _navTabs, currentPageId, navigateToPage } from './navbar-tabs.js';
import { formatShortcut } from './lightbox/keyboard.js';

/* ---------- Pointer drag-reorder over the unified strip ---------- */
/** @type {number | null} */ var _sheetEscToken = null;
/** @type {Element | null} */ var _sheetReturnFocus = null;
/** @type {(() => void) | null} */ export var _applyNavHotkeyHints = null;

function strip() { return /** @type {HTMLElement} */ (document.getElementById('navTabStrip')); }
function tabAnchors() {
  const s = strip();
  return s ? Array.from(/** @type {NodeListOf<HTMLAnchorElement>} */ (s.querySelectorAll('.nav-tab:not(.is-ephemeral)'))) : [];
}

/** @type {HTMLAnchorElement | null} */ let draggedEl = null;
/** @type {HTMLAnchorElement | null} */ let pressedEl = null;
/** @type {number | null} */ let pointerId = null;
let startX = 0;
let startY = 0;
/** @type {HTMLElement | null} */ let indicator = null;
let suppressClick = false;
const DRAG_THRESHOLD = 4;

function createIndicator() {
  const el = document.createElement('span');
  el.className = 'nav-drop-indicator';
  return el;
}
function removeIndicator() {
  if (indicator && indicator.parentNode) indicator.parentNode.removeChild(indicator);
  indicator = null;
}
function visibleDropAnchors() {
  return tabAnchors().filter(a => a !== draggedEl && a.style.display !== 'none');
}
/** @param {number} clientX */
function dropReference(clientX) {
  const anchors = visibleDropAnchors();
  if (!anchors.length) return null;
  for (const anchor of anchors) {
    const rect = anchor.getBoundingClientRect();
    if (clientX < rect.left + rect.width / 2) return anchor;
  }
  return anchors[anchors.length - 1]?.nextSibling || null;
}
/** @param {number} clientX */
function showDropIndicator(clientX) {
  const s = strip();
  if (!s) return;
  removeIndicator();
  indicator = createIndicator();
  s.insertBefore(indicator, dropReference(clientX));
}
function persistCurrentOrder() {
  const newOrder = tabAnchors().map(a => a.dataset.navId).filter((id) => typeof id === 'string');
  if (_navTabs) _navTabs.setTabs(newOrder);
}
/** @param {number} clientX @param {number} clientY */
function pointInsideStrip(clientX, clientY) {
  const s = strip();
  if (!s) return false;
  const rect = s.getBoundingClientRect();
  return clientX >= rect.left && clientX <= rect.right &&
    clientY >= rect.top && clientY <= rect.bottom;
}
/** @param {number} clientX */
function commitReorder(clientX) {
  const s = strip();
  if (!s || !draggedEl) return;
  removeIndicator();
  s.insertBefore(draggedEl, dropReference(clientX));
  persistCurrentOrder();
}
function finishDrag() {
  if (draggedEl) draggedEl.classList.remove('dragging');
  removeIndicator();
  draggedEl = null;
  pressedEl = null;
  pointerId = null;
}

function init() {
  const s = strip();
  if (!s) return;
  // Native HTML drag-and-drop is unreliable in macOS WKWebView: depending
  // on the release position it can omit `drop`, `dragover`, or report a
  // spurious `dragleave`. Pointer capture gives us one dependable stream
  // through release, including when the pointer leaves the navbar.
  s.addEventListener('pointerdown', function(e) {
    if (e.button !== 0 || !e.isPrimary) return;
    if (/** @type {HTMLElement} */ (e.target).closest('.nav-tab-close, .nav-tab-pin')) return;
    const link = /** @type {HTMLAnchorElement | null} */ (/** @type {HTMLElement} */ (e.target).closest('.nav-tab:not(.is-ephemeral)'));
    if (!link || !s.contains(link)) return;
    pressedEl = link;
    pointerId = e.pointerId;
    startX = e.clientX;
    startY = e.clientY;
    if (link.setPointerCapture) link.setPointerCapture(e.pointerId);
  });

  document.addEventListener('pointermove', function(e) {
    if (!pressedEl || e.pointerId !== pointerId) return;
    if (!draggedEl && Math.hypot(e.clientX - startX, e.clientY - startY) < DRAG_THRESHOLD) return;
    if (!draggedEl) {
      draggedEl = pressedEl;
      draggedEl.classList.add('dragging');
    }
    e.preventDefault();
    if (pointInsideStrip(e.clientX, e.clientY)) showDropIndicator(e.clientX);
    else removeIndicator();
  });

  document.addEventListener('pointerup', function(e) {
    if (!pressedEl || e.pointerId !== pointerId) return;
    if (!draggedEl) {
      finishDrag();
      return;
    }
    e.preventDefault();
    e.stopPropagation();
    suppressClick = true;
    if (pointInsideStrip(e.clientX, e.clientY)) commitReorder(e.clientX);
    finishDrag();
    setTimeout(function() { suppressClick = false; }, 0);
  });

  document.addEventListener('pointercancel', finishDrag);
  // Capture on window, so the drag's click is consumed before any document
  // capture listener (e.g. Rapid Review's departure guard) sees it.
  window.addEventListener('click', function(e) {
    if (!suppressClick || !(e.target instanceof Node) || !s.contains(e.target)) return;
    e.preventDefault();
    e.stopPropagation();
  }, true);
}

// Module scripts always run before DOMContentLoaded.
document.addEventListener('DOMContentLoaded', init);

/* ---------- Navigation Hotkeys ---------- */
// Only destinations supported by the shortcut editor get configurable keys.
// Resolve their URLs from the same registry used by the tab strip.
const NAV_DEFAULTS = Object.fromEntries(
  Object.entries(SHORTCUT_DEFAULTS.navigation || {}).map(([id, key]) => [id, key ?? ''])
);
// The strip also imports this module. Read its registry after both have loaded.
function shortcutPages() {
  return NAV_ALL_PAGES.filter(page => Object.hasOwn(NAV_DEFAULTS, page.id));
}

/** @param {string} id */
export function navigationKeys(id) {
  const index = vireoNumberedNavigationPages().findIndex(page => page?.id === id);
  const keys = index >= 0 ? ['ctrl+' + (index + 1)] : [];
  const custom = navbarState.shortcuts?.navigation?.[id];
  if (custom) keys.push(custom);
  if (window.__TAURI_INTERNALS__) {
    /** @type {Record<string,string>} */
    const aliases = {import:'ctrl+i', settings:'ctrl+,', jobs:'ctrl+shift+j', dashboard:'ctrl+shift+d',
      library_tools:'ctrl+shift+w', logs:'ctrl+shift+l', export:'ctrl+e'};
    if (aliases[id] && (legacyNavigation || !aliases[id].startsWith('ctrl+shift+'))) keys.push(aliases[id]);
  }
  return [...new Set(keys)].map(formatShortcut).join(' / ');
}

/** @param {HTMLElement} item @param {string} id */
export function appendNavigationKeys(item, id) {
  const keys = navigationKeys(id);
  if (!keys) return;
  const hint = document.createElement('kbd');
  hint.className = 'nav-command-keys';
  hint.textContent = keys;
  hint.setAttribute('aria-hidden', 'true');
  item.appendChild(hint);
  item.setAttribute('aria-description', keys);
}

function applyHotkeyHints() {
  for (const link of document.querySelectorAll('#navTabStrip .nav-tab[data-nav-id]')) {
    const id = link.getAttribute('data-nav-id') || '';
    const label = NAV_ALL_PAGES.find(page => page.id === id)?.label || '';
    const keys = navigationKeys(id);
    link.setAttribute('title', keys ? label + ' (' + keys + ')' : label);
    link.setAttribute('aria-description', keys);
  }
  for (const cap of document.querySelectorAll('[data-photo-key], [data-command-key]')) {
    const key = cap.getAttribute('data-command-key') || photoKey(navbarState.shortcuts?.browse, cap.getAttribute('data-photo-key') || '');
    cap.textContent = formatShortcut(key);
  }
  const command = document.querySelector('.nav-cmd-hint');
  if (command) command.setAttribute('title', 'Open command palette (' + formatShortcut('ctrl+k') + ')');
  const numbers = document.getElementById('shortcutNumbers');
  if (numbers) numbers.textContent = vireoNumberedNavigationPages().map((page, index) =>
    page ? formatShortcut('ctrl+' + (index + 1)) + ' ' + page.label : '').filter(Boolean).join(' · ');
}

document.addEventListener('vireo:navigation-keys', applyHotkeyHints);

// CSS selector for any open overlay/modal. The legacy dispatcher used this
// to bail out before navigating; the new Keymap dispatcher has no such
// built-in suppression, so each registered nav action checks it itself
// (Option B from the migration review). Without this, pressing a configured
// navigation chord while the lightbox is open would close it AND navigate.
export var OVERLAY_SELECTOR = '.lightbox-overlay.active, .pipeline-overlay.active, .similar-overlay.active, .modal-overlay.open, .grm-overlay.open, .inspect-overlay.open, .shortcuts-overlay.open, .help-overlay.active, .report-overlay.active, dialog[open], .vireo-ctx-menu, #commandPalette:not([hidden]), #queuePrompt:not([hidden])';

/** @type {Map<string, KeymapShortcut>} */
const navBindings = new Map();
/** @param {Record<string,string>} navShortcuts */
function setupNavKeydown(navShortcuts) {
  if (!window.Keymap || !window.Keymap.register) return;

  const NAV_ROUTES = Object.fromEntries(shortcutPages().map(page => [page.id, page.href]));
  Object.keys(NAV_ROUTES).forEach(function (action) {
    var key = navShortcuts[action];
    const existing = navBindings.get(action);
    if (existing) { existing.key = key || ''; return; }
    if (!key) return;
    var route = NAV_ROUTES[action];
    if (!route) return;
    /** @type {KeymapShortcut} */ const binding = {
      key: key,
      name: action,
      description: SHORTCUT_LABELS.navigation?.[action] || action,
      category: 'Navigation',
      action: function () {
        // Suppress while any overlay/modal is open — preserves the legacy
        // dispatcher's overlay-aware behavior (see OVERLAY_SELECTOR comment).
        // Return false so the dispatcher does NOT preventDefault and another
        // candidate (or the browser) can still handle the key.
        if (document.querySelector(OVERLAY_SELECTOR)) return false;
        // Page-shadows-global precedence for legacy _vireoShortcuts bindings:
        // browse/review page handlers still listen on document directly (they
        // migrate into the registry in PR 4). If the current page has bound
        // this key to one of its own actions, yield so the page's bubble-phase
        // listener can handle it. Without this, a user who remaps e.g. browse
        // 'flag' to 'b' would navigate away instead of flagging.
        if (_pageCtx && navbarState.shortcuts && navbarState.shortcuts[_pageCtx]) {
          var pageShortcuts = navbarState.shortcuts[_pageCtx];
          for (var a in pageShortcuts) {
            if (pageShortcuts[a] === binding.key) return false;
          }
        }
        // Don't navigate if we're already on this page.
        if (window.location.pathname === route) return false;
        navigateToPage(route || '/browse');
      }
    };
    navBindings.set(action, binding);
    window.Keymap.register('global', binding);
  });
}

// Determine page scope and tell the Keymap dispatcher synchronously, before
// any /api/config fetch resolves. Otherwise page-scoped shortcuts registered
// by other scripts would race the fetch and dispatch on the wrong scope.
var _path = location.pathname;
/** @type {string | null} */ var _pageCtx = null;
if (_path === '/browse' || _path === '/library') _pageCtx = 'browse';
else if (_path === '/review') _pageCtx = 'review';
else if (_path.startsWith('/pipeline/rapid-review')) _pageCtx = 'pipeline_rapid_review';
if (_pageCtx && window.Keymap && window.Keymap.setScope) {
  window.Keymap.setScope(_pageCtx);
}

// Apply the config once every script has run, the page's included (a page
// script may set the shortcuts first). Module scripts always run before
// DOMContentLoaded, so this waits for it.
/** @type {Promise<void>} */ var scriptsLoaded = new Promise(function(resolve) {
  document.addEventListener('DOMContentLoaded', () => resolve(), { once: true });
});

// Fetch config and apply
fetch('/api/config')
  .then(function(r) { return r.ok ? r.json() : null; })
  .then(function(cfg) { return scriptsLoaded.then(function() { return cfg; }); })
  .then(function(/** @type {{numbered_navigation_mode: string; desktop_navigation_aliases?: boolean; keyboard_shortcuts?: Record<string,Record<string,string>>} | null} */ cfg) {
    if (!cfg) return;
    vireoSetNumberedNavigationMode(cfg.numbered_navigation_mode, cfg.desktop_navigation_aliases);
    if (!savedInEditor) applyBindings(cfg.keyboard_shortcuts || {});
  })
  .catch(function() { /* The default shortcuts stay in place. */ });

let savedInEditor = false;
document.addEventListener('vireo:shortcuts-saved', event => {
  savedInEditor = true;
  const shortcuts = /** @type {CustomEvent<Record<string,Record<string,string>>>} */ (event).detail;
  navbarState.shortcuts = shortcuts;
  applyBindings(shortcuts);
});

/** @param {Record<string,Record<string,string>>} shortcuts */
function applyBindings(shortcuts) {
  /** @type {Record<string,string>} */ var navShortcuts = {};
  // Merge defaults with user overrides
  for (var key in NAV_DEFAULTS) navShortcuts[key] = NAV_DEFAULTS[key] || '';
  if (shortcuts.navigation) {
    for (key in shortcuts.navigation) navShortcuts[key] = shortcuts.navigation[key] || '';
  }
  for (key in navShortcuts) {
    const binding = navShortcuts[key] || '';
    navShortcuts[key] = collision('navigation', key, binding, shortcuts) ? '' : binding;
  }
  // Store for other scripts to access
  navbarState.shortcuts = {...shortcuts, navigation: navShortcuts};

  // Expose so renderStrip() (in another IIFE) can re-apply hints
  // after dynamic tab anchors are inserted.
  _applyNavHotkeyHints = applyHotkeyHints;
  applyHotkeyHints();
  setupNavKeydown(navShortcuts);
}

// Resolve the active surface when help opens, before the sheet takes focus.
function currentSurface() {
  if (document.querySelector('.lightbox-overlay.active')) return 'lightbox';
  if (document.querySelector('#cullInspection[open]')) return 'cull';
  if (document.querySelector('.grm-overlay.open')) return 'burst';
  if (document.querySelector('.inspect-overlay.open')) return 'inspector';
  if (document.querySelector('#browseCompareOverlay.active')) return 'compare';
  if (document.querySelector('#viewDialog[open]')) return 'viewer';
  const page = currentPageId();
  if (page === 'browse') return 'grid';
  if (page === 'edit') return 'editor';
  if (page === 'cull') return 'compare';
  return page;
}

// Resolve the selection before showModal moves focus away from the photo.
function shortcutTarget() {
  if (sheetSurface === 'review') {
    const target = document.getElementById('predictionTarget')?.textContent;
    return target ? target + ' · Accept and reject save now' : 'No pending prediction';
  }
  if (sheetSurface === 'burst') return (document.getElementById('burstKeyTarget')?.textContent || '') +
    ' · Decisions are staged until Apply. Catalog undo is unavailable here.';
  if (sheetSurface === 'pipeline_rapid_review') return 'Decisions are staged until Apply. ' +
    (document.getElementById('undoBtn')?.title || '');
  if (sheetSurface === 'cull') return 'Stage changes to the current frame. Release removes a manual decision.';
  if (sheetSurface === 'lightbox') {
    const cue = document.getElementById('lightboxFlagScope');
    return cue && !cue.hidden ? 'Only the displayed photo · ' + cue.textContent : 'Only the displayed photo';
  }
  if (['viewer','inspector'].includes(sheetSurface)) return 'Only the displayed photo · Changes save immediately';
  if (sheetSurface === 'grid' || sheetSurface === 'misses') {
    const count = sheetSurface === 'grid' ? Vireo.pageHook('getActiveSelection')?.()?.length || 0 :
      document.querySelectorAll('.miss-card.selected').length || (document.querySelector('.miss-card.focused') ? 1 : 0);
    return count ? count + (count === 1 ? ' photo' : ' photos') + ' · Changes save immediately' :
      'Focus or select a photo to use photo shortcuts.';
  }
  return '';
}

let sheetSurface = '';
function renderSheet() {
  const input = /** @type {HTMLInputElement} */ (document.getElementById('shortcutSearch'));
  const query = input.value.trim().toLowerCase();
  const all = /** @type {HTMLInputElement} */ (document.getElementById('shortcutAll')).checked || !!query;
  const rows = commandRows(navbarState.shortcuts || {});
  const staged = sheetSurface === 'lightbox' && document.getElementById('lightboxFlagScope')?.hasAttribute('data-staged');
  if (staged) {
    for (const row of rows) {
      if (row.scope !== 'lightbox') continue;
      if (row.action === 'flag') row.label = 'Stage pick';
      if (row.action === 'reject') row.label = 'Stage rejection';
      if (row.action === 'unflag') row.label = 'Clear staged decision';
    }
  }
  vireoNumberedNavigationPages().forEach((page,index) => {
    if (page) rows.push({scope:'navigation', label:'Go to ' + page.label, key:'ctrl+' + (index+1), action:'', ctx:''});
  });
  const sections = [sheetSurface, 'global', 'navigation', ...all ? Object.keys(SCOPE_LABELS) : []];
  let html = '';
  for (const scope of new Set(sections)) {
    if (!SCOPE_LABELS[scope] || (scope === 'desktop' && !window.__TAURI_INTERNALS__)) continue;
    let contents = '';
    for (const row of rows) {
      if (row.scope !== scope) continue;
      if (scope === 'lightbox' && sheetSurface === scope && !all) {
        if (row.ctx === 'browse' && document.getElementById('lightboxFlagScope')?.hidden &&
            /^(flag|reject|unflag|rate_|color_)/.test(row.action)) continue;
        if (['undo','redo'].includes(row.action) && document.querySelector('.grm-overlay.open, .inspect-overlay.open')) continue;
      }
      if (scope === 'desktop' && !legacyNavigation && /^ctrl\+shift\+[jdwl]$/.test(row.key)) continue;
      if (!all && scope === 'global' && row.key.endsWith('+z') &&
          ['burst','inspector','cull','pipeline_rapid_review','viewer','grid','lightbox'].includes(sheetSurface)) continue;
      const keys = row.key.split(' ').map(formatShortcut);
      if (query && !(query.length === 1 ? keys.some(key => key.toLowerCase() === query) :
        [SCOPE_LABELS[scope], row.label, row.key, ...keys].join(' ').toLowerCase().includes(query))) continue;
      const cap = keys.map(k => '<kbd class="sc-key">' + escapeHtml(k) + '</kbd>').join(' ');
      contents += '<div class="sc-row"><span class="sc-label">' + escapeHtml(row.label) + '</span><span>' + cap + '</span></div>';
    }
    if (contents) html += '<h4 class="sc-group-title">' + SCOPE_LABELS[scope] + '</h4>' + contents;
  }
  const list = document.getElementById('shortcutsSheetContent');
  if (list) list.innerHTML = html || '<p>No matching shortcuts.</p>';
}

/** The sheet's controls a keyboard user can reach, in reading order. */
function sheetControls() {
  var sheet = /** @type {HTMLElement} */ (document.getElementById('shortcutsCheatSheet'));
  return /** @type {HTMLElement[]} */ (Array.from(sheet.querySelectorAll('button, input, a[href]')));
}

// Focus goes to the sheet's close button and comes back when the sheet
// closes: to the control that had it, or to ``returnFocusTo`` when the opener
// is about to be hidden (the navbar's ? menu passes its ? button).
/** @param {HTMLElement | null} [returnFocusTo] */
export function openShortcutsSheet(returnFocusTo) {
  var alreadyOpen = !!_sheetEscToken;
  if (alreadyOpen) Keymap.popEsc(_sheetEscToken ?? -1);
  _sheetEscToken = Keymap.pushEsc(function() { closeShortcutsSheet(); });
  if (!alreadyOpen) _sheetReturnFocus = returnFocusTo || document.activeElement;
  sheetSurface = currentSurface();
  const target = document.getElementById('shortcutTarget');
  if (target) target.textContent = shortcutTarget();
  const sheet = /** @type {HTMLDialogElement} */ (document.getElementById('shortcutsCheatSheet'));
  const input = /** @type {HTMLInputElement} */ (document.getElementById('shortcutSearch'));
  input.value = '';
  const all = /** @type {HTMLInputElement} */ (document.getElementById('shortcutAll'));
  all.checked = false;
  input.addEventListener('input', renderSheet);
  all.addEventListener('change', renderSheet);
  renderSheet();
  sheet.classList.add('open');
  if (!sheet.open) sheet.showModal();
  if (!alreadyOpen) Keymap.lockBodyScroll();
  sheetControls()[0]?.focus();
}

export function closeShortcutsSheet() {
  var wasOpen = !!_sheetEscToken;
  if (wasOpen) { Keymap.popEsc(_sheetEscToken ?? -1); _sheetEscToken = null; }
  const sheet = /** @type {HTMLDialogElement} */ (document.getElementById('shortcutsCheatSheet'));
  sheet.classList.remove('open');
  sheet.close();
  if (wasOpen) Keymap.unlockBodyScroll();
  var back = _sheetReturnFocus;
  _sheetReturnFocus = null;
  if (wasOpen && back instanceof HTMLElement && back !== document.body && back.isConnected) back.focus();
}

// A key pressed while the sheet is open. Tab and Shift+Tab move between the
// sheet's controls, Enter and Space press the focused one, and every other key
// is dropped so the page under the sheet does not act on it.
/** @param {KeyboardEvent} e */
function handleSheetKey(e) {
  var controls = sheetControls();
  var index = controls.indexOf(/** @type {HTMLElement} */ (document.activeElement));
  e.stopImmediatePropagation();
  if (e.key === 'Tab') {
    e.preventDefault();
    var step = e.shiftKey ? -1 : 1;
    controls[index < 0 ? 0 : (index + step + controls.length) % controls.length]?.focus();
    return;
  }
  if (e.target instanceof HTMLInputElement) return;
  if (index >= 0 && (e.key === 'Enter' || e.key === ' ')) return;
  e.preventDefault();
}

// The '?' shortcuts sheet. Bound by navbar-boot.js after the command palette's
// keys and before the lightbox's, the classic scripts' order.
export function bindShortcutsSheetKeys() {
  document.getElementById('shortcutEditLink')?.addEventListener('click', event => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    closeShortcutsSheet();
    navigateToPage('/shortcuts');
  });
  document.addEventListener('keydown', function(e) {
    if (e.defaultPrevented || e.isComposing || window.Keymap?.isDispatchPaused?.()) return;
    if (document.getElementById('shortcutsCheatSheet')?.classList.contains('open')) {
      if (e.key !== 'Escape') handleSheetKey(e);
      return;
    }
    if (e.key !== '?' || e.repeat || e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.target instanceof HTMLElement && (e.target.isContentEditable ||
        e.target.closest('input:not([type=checkbox]), textarea, select, [role=textbox]'))) return;
    if (document.querySelector('.modal-overlay.open, .help-overlay.active, .report-overlay.active, .vireo-ctx-menu, #commandPalette:not([hidden]), #queuePrompt:not([hidden])')) return;
    e.preventDefault();
    e.stopImmediatePropagation();
    openShortcutsSheet();
  }, true);
}
