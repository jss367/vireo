import { _navTabs, navigateToPage } from './navbar-tabs.js';
import { openCommandPalette, renderCommandPalette } from './navbar-command-palette.js';

// Both the browser handler and the native menu use this ordered destination list.
export let legacyNavigation = true;
export var vireoNumberedNavigationMode = 'tab_order';
export function vireoNumberedNavigationPages() {
  const fixed = ['import', 'browse', 'pipeline', 'pipeline_review', 'review',
    'cull', 'jobs', 'highlights', 'misses'];
  const nav = _navTabs;
  const ids = vireoNumberedNavigationMode === 'fixed_pages'
    ? fixed : (nav ? nav.getTabs() : []);
  const all = nav ? nav.getAllPages() : [];
  // Keep empty slots in place if a registry entry is unavailable.
  return ids.slice(0, 9).map(id => all.find(page => page.id === id) || null);
}
let nativeNavigationSync = Promise.resolve();
export function vireoSyncNumberedNavigation() {
  if (!_navTabs || !window.__TAURI_INTERNALS__) return;
  const legacy = legacyNavigation;
  const paths = vireoNumberedNavigationPages().map(page => page ? page.href : '');
  // Serialize native updates so a slower earlier render cannot restore old bindings.
  nativeNavigationSync = nativeNavigationSync.then(() =>
    window.__TAURI_INTERNALS__?.invoke('sync_navigation_shortcuts', {paths, legacy}).then(() => {})
  ).catch(error => console.warn('[nav] Could not sync native shortcuts', error));
  return nativeNavigationSync;
}
/** @type {NavbarApi['vireoSetNumberedNavigationMode']} */ export function vireoSetNumberedNavigationMode(mode, legacy = true) {
  legacyNavigation = legacy;
  vireoNumberedNavigationMode = mode === 'fixed_pages' ? 'fixed_pages' : 'tab_order';
  document.dispatchEvent?.(new CustomEvent('vireo:navigation-keys'));
  return vireoSyncNumberedNavigation();
}

/** @type {number|null} */ let paletteEscape = null;
/** @type {Element|null} */ let paletteFocus = null;

// Reveal the palette overlay; openCommandPalette (navbar-command-palette.js)
// refreshes the page list first.
export function revealCommandPalette() {
  // A managed VireoDialog on the stack has made this overlay's branch inert
  // via updateBackground(), so revealing #commandPalette would present a
  // visible but inoperable palette whose input and results cannot receive
  // focus; the dialog's focus containment would also pull focus back out of
  // the palette, and the first Escape is owned by the dialog's Keymap
  // handler. Treat Ctrl/Cmd+K (and the ⌘K hint click) as a no-op in that
  // state so the user keeps interacting with the dialog; dismissing the
  // dialog clears the inert state and the palette opens normally afterward.
  if (document.querySelector?.('.shortcuts-overlay.open, dialog[open], #queuePrompt:not([hidden])')) return;
  if (window.VireoDialog && window.VireoDialog.hasActive && window.VireoDialog.hasActive()) return;
  const overlay = /** @type {HTMLElement} */ (document.getElementById('commandPalette'));
  if (!overlay) return;
  if (paletteEscape === null) {
    paletteFocus = document.activeElement;
    paletteEscape = Keymap.pushEsc(closeCommandPalette);
  }
  overlay.removeAttribute('hidden');
  const input = /** @type {HTMLInputElement} */ (document.getElementById('cmdPaletteInput'));
  if (input) { input.value = ''; input.focus(); }
  renderCommandPalette('');
}
export function closeCommandPalette() {
  const overlay = /** @type {HTMLElement} */ (document.getElementById('commandPalette'));
  if (overlay) overlay.setAttribute('hidden', '');
  if (paletteEscape !== null) Keymap.popEsc(paletteEscape);
  paletteEscape = null;
  if (paletteFocus instanceof HTMLElement && paletteFocus.isConnected) paletteFocus.focus({preventScroll:true});
  paletteFocus = null;
}
// Cmd/Ctrl+K, Cmd/Ctrl+1..9, Control+Tab and the desktop's secondary shortcuts.
// navbar-boot.js binds this first among the navbar's document keydown
// listeners, the order the classic scripts attached them in.
export function bindCommandPaletteKeys() {
  document.addEventListener('keydown', function(e) {
    if (e.defaultPrevented || e.isComposing || e.repeat || (e.metaKey && e.ctrlKey)) return;
    if (document.querySelector?.('.shortcuts-overlay.open, #queuePrompt:not([hidden]), #commandPalette:not([hidden]), .modal-overlay.open, .help-overlay.active, .report-overlay.active, dialog[open]')) return;
    const isMac = navigator.platform.toUpperCase().indexOf('MAC') >= 0;
    const mod = isMac ? e.metaKey : e.ctrlKey;
    // Keep the desktop's existing secondary navigation shortcuts available
    // when a menu item uses its single accelerator slot for a number.
    if (legacyNavigation && window.__TAURI_INTERNALS__ && mod && e.shiftKey && !e.altKey) {
      /** @type {Record<string,string>} */ const paths = {j: '/jobs', d: '/dashboard', w: '/library-tools', l: '/logs'};
      const path = paths[e.key.toLowerCase()];
      if (path) {
        e.preventDefault();
        navigateToPage(path);
        return;
      }
    }
    if (mod && !e.altKey && !e.shiftKey && e.key.toLowerCase() === 'k') {
      e.preventDefault();
      openCommandPalette();
      return;
    }
    if (e.key === 'Tab' && e.ctrlKey && !e.metaKey && !e.altKey) {
      const tabs = Array.from(document.querySelectorAll('#navTabStrip .nav-tab[data-nav-id]'));
      const index = tabs.findIndex(tab => tab.classList.contains('active'));
      const next = tabs[(index + (e.shiftKey ? -1 : 1) + tabs.length) % tabs.length];
      const target = _navTabs?.getAllPages().find(page => page.id === next?.getAttribute('data-nav-id'));
      if (target) { e.preventDefault(); navigateToPage(target.href); }
      return;
    }
    // Cmd/Ctrl+1..9 → tab position or fixed page, according to Settings.
    // Match logical digits: some layouts need Shift to produce them. A shifted
    // symbol such as "!" is not a digit and still leaves this handler untouched.
    if (mod && !e.altKey && /^[1-9]$/.test(e.key)) {
      const pages = vireoNumberedNavigationPages();
      const idx = parseInt(e.key, 10) - 1;
      const target = pages[idx];
      if (target) {
        e.preventDefault();
        navigateToPage(target.href);
      }
    }
  });
}
