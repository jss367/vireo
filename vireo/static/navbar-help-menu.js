// The navbar's "?" menu: Help, Keyboard shortcuts, Report an issue, Advanced
// mode and Theme, each with a text label. The first four are markup in
// _navbar.html bound by navbar-markup.js; this module opens and closes the
// menu, draws one choice per theme, and shows the current theme and whether
// advanced mode is on. While the menu is open it takes every plain key before
// any page handler does.

import { currentTheme, getThemeList, isAdvancedMode, setTheme } from './navbar-shared-helpers.js';

const toggle = document.getElementById('helpToggle');
const menu = document.getElementById('navHelpMenu');
const themes = document.getElementById('themeToggle');
let escapeToken = 0;

/** The menu's items in reading order. */
function items() {
  return menu ? /** @type {HTMLElement[]} */ (Array.from(menu.querySelectorAll('button'))) : [];
}

function showState() {
  const advanced = isAdvancedMode();
  document.getElementById('devModeToggle')?.setAttribute('aria-checked', String(advanced));
  const state = document.getElementById('devModeState');
  if (state) state.textContent = advanced ? 'On' : 'Off';
  const theme = currentTheme();
  themes?.querySelectorAll('button').forEach(choice => {
    choice.setAttribute('aria-checked', String(choice.dataset.themeId === theme));
  });
}

function drawThemeChoices() {
  if (!themes) return;
  getThemeList().forEach(theme => {
    const choice = document.createElement('button');
    choice.type = 'button';
    choice.className = 'nav-help-item';
    choice.setAttribute('role', 'menuitemradio');
    choice.dataset.themeId = theme.id;
    choice.textContent = theme.name;
    choice.addEventListener('click', () => setTheme(theme.id));
    themes.appendChild(choice);
  });
}

/** @param {{restoreFocus?: boolean}} [options] */
function closeMenu(options = {}) {
  if (!menu || menu.hidden) return;
  menu.hidden = true;
  toggle?.setAttribute('aria-expanded', 'false');
  if (escapeToken) { Keymap.popEsc(escapeToken); escapeToken = 0; }
  if (options.restoreFocus !== false) toggle?.focus();
}

function openMenu() {
  if (!menu || !menu.hidden) return;
  showState();
  menu.hidden = false;
  toggle?.setAttribute('aria-expanded', 'true');
  escapeToken = Keymap.pushEsc(() => closeMenu());
  items()[0]?.focus();
}

drawThemeChoices();
showState();
window.addEventListener('themechange', showState);
window.addEventListener('advancedmodechange', showState);

toggle?.addEventListener('click', () => menu?.hidden ? openMenu() : closeMenu());

// An item that opens another surface (Help, the shortcuts sheet, the report
// form) closes the menu and leaves focus where that surface put it. Advanced
// mode and Theme change in place, so the menu stays open to show the result.
menu?.addEventListener('click', event => {
  const item = /** @type {Element} */ (event.target).closest('[role="menuitem"]');
  if (item) closeMenu({restoreFocus: false});
});

/** Move focus to another item, entering the menu when focus is outside it.
 * @param {string} key */
function moveFocus(key) {
  const all = items();
  const index = all.indexOf(/** @type {HTMLElement} */ (document.activeElement));
  /** @type {Record<string, number>} */
  const targets = {
    ArrowDown: (index + 1) % all.length,
    ArrowUp: index < 0 ? all.length - 1 : (index - 1 + all.length) % all.length,
    Home: 0,
    End: all.length - 1,
  };
  const next = targets[key];
  if (next === undefined) return false;
  all[next]?.focus();
  return true;
}

// The open menu owns the keyboard. Pages act on plain keys (arrows change the
// burst on Rapid Review, p and x stage decisions, Space checks a photo) in
// listeners on the window and the document, many in the capture phase, and
// each decides for itself which overlays it yields to. This listener is on the
// window in the capture phase and is added when the navbar loads, before any
// page script, so it runs first and no page handler sees a key the menu takes.
window.addEventListener('keydown', event => {
  if (!menu || menu.hidden) return;
  // Escape goes to Keymap's stack, which closes the menu.
  if (event.key === 'Escape' || ['Shift', 'Control', 'Alt', 'Meta', 'CapsLock'].includes(event.key)) return;
  // Tab leaves the menu from the ? button. A chord or a function key (Cmd+K,
  // F1) is a command for the page: the menu closes and the page gets the key.
  if (event.key === 'Tab') { closeMenu(); return; }
  if (event.ctrlKey || event.metaKey || event.altKey || /^F\d+$/.test(event.key)) {
    closeMenu({restoreFocus: false});
    return;
  }
  event.stopImmediatePropagation();
  // Enter and Space press the focused item or the ? button, as the browser
  // does for any button.
  const active = document.activeElement;
  const presses = (event.key === 'Enter' || event.key === ' ') &&
    active instanceof HTMLElement && (menu.contains(active) || active === toggle);
  if (presses) return;
  event.preventDefault();
  moveFocus(event.key);
}, true);

document.addEventListener('click', event => {
  if (!(/** @type {Element} */ (event.target)).closest('.nav-help')) closeMenu({restoreFocus: false});
});

// Focus moved to a control outside the menu (a dialog that opened, the Help
// search field): the menu closes, so an open menu always has focus inside it
// or nowhere.
document.addEventListener('focusin', event => {
  if (!menu || menu.hidden) return;
  const target = event.target;
  if (target instanceof Node && !menu.contains(target) && target !== toggle) closeMenu({restoreFocus: false});
});
