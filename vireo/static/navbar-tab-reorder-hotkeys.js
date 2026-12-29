import {defaultsFor, effectiveRapidBindings, photoKey, reservedPageKey, RAPID_SHARED, RUN_PROCESS_KEY, SHORTCUT_DEFAULTS, SHORTCUT_LABELS} from './shortcuts/labels.js';
import { navbarState } from './navbar-state.js';
import { vireoSetNumberedNavigationMode } from './navbar-command-palette-open.js';
import { NAV_ALL_PAGES, _navTabs, navigateToPage } from './navbar-tabs.js';
import { formatShortcut, parseShortcut } from './lightbox/keyboard.js';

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

// Replace the leading label text node of a dynamic .nav-tab anchor
// with a label fragment, preserving sibling elements (badge, close
// button, etc.). Returns true if a label node was found+replaced.
/** @param {HTMLElement} link @param {DocumentFragment} fragment */
function replaceTabLabel(link, fragment) {
  // Remove any existing .hk / .hk-suffix from a previous run
  var hk = /** @type {HTMLElement | null} */ (link.querySelector('.hk'));
  if (hk && hk.parentNode === link) hk.remove();
  var hkSuf = /** @type {HTMLElement | null} */ (link.querySelector('.hk-suffix'));
  if (hkSuf && hkSuf.parentNode === link) hkSuf.remove();
  // Find the leading text node and replace it.
  for (const n of link.childNodes) {
    if (n.nodeType === 3 /* Node.TEXT_NODE */ && (n.textContent || '').trim().length > 0) {
      link.replaceChild(fragment, n);
      return true;
    }
  }
  return false;
}

/** @param {Record<string,string>} navShortcuts */
function applyHotkeyHints(navShortcuts) {
  const hrefToAction = Object.fromEntries(shortcutPages().map(page => [page.href, page.id]));
  var navLinks = /** @type {NodeListOf<HTMLAnchorElement>} */ (document.querySelectorAll('.navbar a[href]:not(.brand):not(.nav-icon):not([data-tab])'));
  for (const link of navLinks) {
    var href = link.getAttribute('href');
    var action = link.dataset.navId || hrefToAction[href || ''];
    if (!action) continue;
    link.querySelector('.hk-suffix')?.remove();
    const highlighted = link.querySelector('.hk');
    if (highlighted) {
      highlighted.replaceWith(highlighted.textContent || '');
      link.normalize();
    }
    var keyStr = navShortcuts[action];
    if (!keyStr) continue;

    var isDynamicTab = link.classList.contains('nav-tab');
    var label;
    if (isDynamicTab) {
      // Dynamic tabs have label as a leading text node; siblings are
      // badge / close-button spans we must preserve.
      var labelNode = null;
      for (const cn of link.childNodes) {
        if (cn.nodeType === 3 && (cn.textContent || '').trim().length > 0) {
          labelNode = cn; break;
        }
      }
      label = labelNode ? (labelNode.textContent || '').trim() : (link.textContent || '').trim();
    } else {
      label = (link.textContent || '').trim();
    }

    var sc = parseShortcut(keyStr);
    // Only do inline highlight for single bare keys (no modifiers)
    if (!sc.ctrl && !sc.meta && !sc.shift && !sc.alt && sc.key.length === 1) {
      var idx = label.toLowerCase().indexOf(sc.key.toLowerCase());
      if (idx !== -1) {
        if (isDynamicTab) {
          // Build a DocumentFragment so we don't clobber siblings
          var frag = document.createDocumentFragment();
          if (idx > 0) frag.appendChild(document.createTextNode(label.substring(0, idx)));
          var hkSpan = document.createElement('span');
          hkSpan.className = 'hk';
          hkSpan.textContent = label.charAt(idx);
          frag.appendChild(hkSpan);
          if (idx + 1 < label.length) {
            frag.appendChild(document.createTextNode(label.substring(idx + 1)));
          }
          replaceTabLabel(link, frag);
        } else {
          // Legacy linger anchors: safe to replace innerHTML.
          link.innerHTML = escapeHtml(label.substring(0, idx)) +
            '<span class="hk">' + escapeHtml(label.charAt(idx)) + '</span>' +
            escapeHtml(label.substring(idx + 1));
        }
        continue;
      }
    }
    // Suffix: append (key) after label
    if (isDynamicTab) {
      var frag2 = document.createDocumentFragment();
      frag2.appendChild(document.createTextNode(label + ' '));
      var sufSpan = document.createElement('span');
      sufSpan.className = 'hk-suffix';
      sufSpan.textContent = '(' + formatShortcut(keyStr) + ')';
      frag2.appendChild(sufSpan);
      replaceTabLabel(link, frag2);
    } else {
      link.innerHTML = escapeHtml(label) + ' <span class="hk-suffix">(' +
        escapeHtml(formatShortcut(keyStr)) + ')</span>';
    }
  }
}

// CSS selector for any open overlay/modal. The legacy dispatcher used this
// to bail out before navigating; the new Keymap dispatcher has no such
// built-in suppression, so each registered nav action checks it itself
// (Option B from the migration review). Without this, pressing a configured
// navigation chord while the lightbox is open would close it AND navigate.
export var OVERLAY_SELECTOR = '.lightbox-overlay.active, .pipeline-overlay.active, .similar-overlay.active, .modal-overlay.open, .grm-overlay.open, .inspect-overlay.open, .shortcuts-overlay.open, .help-overlay.active, .report-overlay.active, #viewDialog[open], #queuePrompt:not([hidden])';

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
if (_path === '/browse') _pageCtx = 'browse';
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
  .then(function(/** @type {{numbered_navigation_mode: string; keyboard_shortcuts?: Record<string,Record<string,string>>} | null} */ cfg) {
    if (!cfg) return;
    vireoSetNumberedNavigationMode(cfg.numbered_navigation_mode);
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
    navShortcuts[key] = reservedPageKey(navShortcuts[key], shortcuts) ? '' : navShortcuts[key] || '';
  }
  // Store for other scripts to access
  navbarState.shortcuts = navbarState.shortcuts || shortcuts;
  navbarState.shortcuts.navigation = navShortcuts;

  // Expose so renderStrip() (in another IIFE) can re-apply hints
  // after dynamic tab anchors are inserted.
  _applyNavHotkeyHints = function() { applyHotkeyHints(navShortcuts); };
  applyHotkeyHints(navShortcuts);
  setupNavKeydown(navShortcuts);
}

/* ---------- Shortcuts Cheat Sheet (?) ---------- */
/** @type {Record<string,Record<string,string>>} */ var SC_LABELS = {
  global: {
    _title: 'Global',
    run_process: 'Run Process (desktop)',
    open_shortcuts: 'Open keyboard shortcuts',
    command_palette: 'Open command palette',
    next_tab: 'Next tab',
    previous_tab: 'Previous tab',
    close_tab: 'Close current tab',
    help: 'Open help',
  },
  navigation: SHORTCUT_LABELS.navigation || {},
  review: SHORTCUT_LABELS.review || {},
  pipeline_rapid_review: SHORTCUT_LABELS.pipeline_rapid_review || {},
  browse: {
    ...SHORTCUT_LABELS.browse,
    _title: 'Browse',
    open: 'Open focused photo',
    flag: 'Save pick', reject: 'Save rejection', unflag: 'Clear saved flag',
  },
  misses: {
    _title: 'Possible misses',
    next: 'Next miss',
    previous: 'Previous miss',
    extend_next: 'Extend selection to next miss',
    extend_previous: 'Extend selection to previous miss',
    flag: 'Flag focused or selected photo',
    reject: 'Reject focused or selected photo',
    unflag: 'Clear photo flag',
    open: 'Open focused photo',
    clear_selection: 'Clear selection',
  },
  lightbox: {
    _title: 'Lightbox',
    next: 'Next photo',
    previous: 'Previous photo',
    flag: 'Flag current photo',
    reject: 'Reject current photo',
    unflag: 'Clear pick/reject flag',
    rate_1: 'Rate 1 star', rate_2: 'Rate 2 stars', rate_3: 'Rate 3 stars',
    rate_4: 'Rate 4 stars', rate_5: 'Rate 5 stars',
    zoom: 'Toggle 1:1 zoom',
    zoom_in: 'Zoom in',
    zoom_out: 'Zoom out',
    fit: 'Fit to screen',
    details: 'Toggle photo details',
    toggle_boxes: 'Toggle detection boxes',
    toggle_ui: 'Toggle photo-only view',
    fullscreen: 'Toggle fullscreen photo',
    close_return: 'Close and return',
  },
};

/** @type {NavShortcutDefaults} */ var SC_DEFAULTS = {
  global: {
    run_process: RUN_PROCESS_KEY,
    open_shortcuts: '?',
    command_palette: 'ctrl+k',
    next_tab: 'ctrl+tab',
    previous_tab: 'ctrl+shift+tab',
    close_tab: 'ctrl+w',
    help: 'f1',
  },
  navigation: NAV_DEFAULTS,
  review: defaultsFor('review'),
  browse: {open: 'enter'},
  misses: {
    next: 'arrowright',
    previous: 'arrowleft',
    extend_next: 'shift+j',
    extend_previous: 'shift+k',
    open: 'enter',
    clear_selection: 'escape',
  },
  lightbox: {
    next: 'arrowright',
    previous: 'arrowleft',
    zoom_in: '+',
    zoom_out: '-',
    fit: '0',
    details: 'i',
    fullscreen: 'f',
    close_return: 'g',
  },
};

/** @param {Record<string,Record<string,string>>} shortcuts @param {string} ctx @param {string} action */
function sheetShortcutValue(shortcuts, ctx, action) {
  if (ctx === 'pipeline_rapid_review') return effectiveRapidBindings(shortcuts)[action];
  if (ctx === 'browse' && action !== 'open') return photoKey(shortcuts.browse, action);
  if (ctx === 'global' || ctx === 'browse') return SC_DEFAULTS[ctx]?.[action] ?? '';
  if (ctx === 'misses' || ctx === 'lightbox') {
    return SC_DEFAULTS[ctx]?.[action] ?? photoKey(shortcuts.browse, action);
  }
  return shortcuts[ctx]?.[action] ?? SC_DEFAULTS[ctx]?.[action] ?? '';
}

/** @param {Record<string,Record<string,string>>} shortcuts @param {string} ctx @param {string} action */
function shortcutSource(shortcuts, ctx, action) {
  if (ctx === 'pipeline_rapid_review' && action in RAPID_SHARED && !(action in (shortcuts[ctx] || {}))) return 'Photo shortcut';
  if (ctx === 'lightbox' || ctx === 'misses') return action in (SC_DEFAULTS[ctx] || {}) ? 'Fixed' : 'Photo shortcut';
  if (ctx === 'global' || (ctx === 'browse' && action === 'open')) return 'Fixed';
  return '';
}

function renderSheet() {
  var shortcuts = navbarState.shortcuts || {};
  var html = '';
  for (var ctx in SC_LABELS) {
    var labels = SC_LABELS[ctx];
    if (!labels) continue;
    html += '<div class="sc-group-title">' + labels._title + '</div>';
    for (var action in labels) {
      if (action === '_title') continue;
      var key = sheetShortcutValue(shortcuts, ctx, action);
      var source = shortcutSource(shortcuts, ctx, action);
      html += '<div class="sc-row">' +
        '<span class="sc-key">' + escapeHtml(formatShortcut(key || '')) + '</span>' +
        '<span class="sc-label">' + labels[action] + '</span>' +
        (source ? '<small style="color:var(--text-muted)">' + source + '</small>' : '') +
        '</div>';
    }
  }
  /** @type {HTMLElement} */ (document.getElementById('shortcutsSheetContent')).innerHTML = html;
}

/** The sheet's controls a keyboard user can reach, in reading order. */
function sheetControls() {
  var sheet = /** @type {HTMLElement} */ (document.getElementById('shortcutsCheatSheet'));
  return /** @type {HTMLElement[]} */ (Array.from(sheet.querySelectorAll('button, a[href]')));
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
  renderSheet();
  /** @type {HTMLElement} */ (document.getElementById('shortcutsCheatSheet')).classList.add('open');
  if (!alreadyOpen) Keymap.lockBodyScroll();
  sheetControls()[0]?.focus();
}

export function closeShortcutsSheet() {
  var wasOpen = !!_sheetEscToken;
  if (wasOpen) { Keymap.popEsc(_sheetEscToken ?? -1); _sheetEscToken = null; }
  /** @type {HTMLElement} */ (document.getElementById('shortcutsCheatSheet')).classList.remove('open');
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
  if (index >= 0 && (e.key === 'Enter' || e.key === ' ')) return;
  e.preventDefault();
}

// The '?' shortcuts sheet. Bound by navbar-boot.js after the command palette's
// keys and before the lightbox's, the classic scripts' order.
export function bindShortcutsSheetKeys() {
  // Listen for ? key. Esc is owned by the Keymap.pushEsc stack — this listener
  // only opens the sheet on '?' and consumes non-Esc keys while the sheet is
  // open so page handlers (rating, navigation, etc.) don't also fire.
  document.addEventListener('keydown', function(e) {
    if (/** @type {HTMLElement} */ (e.target).tagName === 'INPUT' || /** @type {HTMLElement} */ (e.target).tagName === 'TEXTAREA' || /** @type {HTMLElement} */ (e.target).tagName === 'SELECT') return;
    if (/** @type {HTMLElement | null} */ (document.querySelector('.pipeline-overlay.active, .similar-overlay.active, .modal-overlay.open, .grm-overlay.open, .inspect-overlay.open, .help-overlay.active'))) return;
    var lightboxOverlay = /** @type {HTMLElement} */ (document.getElementById('lightboxOverlay'));
    if (lightboxOverlay && (document.fullscreenElement === lightboxOverlay || document.webkitFullscreenElement === lightboxOverlay)) return;
    // When sheet is open, consume non-Esc keys so page handlers don't fire.
    // Esc is handled by the Keymap.pushEsc stack and must reach the dispatcher.
    if (/** @type {HTMLElement} */ (document.getElementById('shortcutsCheatSheet')).classList.contains('open')) {
      if (e.key === 'Escape') return;
      handleSheetKey(e);
      return;
    }
    if (e.key === '?' && !e.ctrlKey && !e.metaKey && !e.altKey) {
      e.preventDefault();
      openShortcutsSheet();
    }
  });
}

