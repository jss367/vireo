// Capturing a new key for one action: the button waits for the next key
// press (the global Keymap dispatcher is paused meanwhile), rejects a key
// another action in the context already uses, and saves the rest.
// ES module.

import { state } from './state.js';
import { pauseKeymapDispatch, resumeKeymapDispatch } from './shared.js';
import { findConflict, renderShortcutsEditor, saveShortcuts, showConflict } from './editor.js';

/** @param {HTMLElement} btn @param {string} ctx @param {string} action */
export function startCapture(btn, ctx, action) {
  if (state.capturingBtn) return;
  document.getElementById('shortcutConflict')?.replaceChildren();
  btn.focus();
  state.capturingBtn = btn;
  btn.classList.add('capturing');
  btn.textContent = 'Press a key...';

  // Pause the global Keymap dispatcher so registered nav actions don't fire
  // (and navigate the user away) while we're trying to capture the next key.
  // Both this listener and the dispatcher run in the capture phase, but the
  // dispatcher was registered at module load and wins the race otherwise.
  pauseKeymapDispatch(onKey);

  function endCapture() {
    document.removeEventListener('keydown', onKey, true);
    btn.removeEventListener('blur', onBlur);
    resumeKeymapDispatch();
  }

  /** @param {KeyboardEvent} e */
  function onKey(e) {
    if (e.isComposing) return;
    e.preventDefault();
    e.stopPropagation();
    if (e.repeat || ['CapsLock','NumLock','ScrollLock','Fn','AltGraph'].includes(e.key)) return;
    if (['Control', 'Shift', 'Alt', 'Meta'].indexOf(e.key) !== -1) return;

    const chord = window.Keymap?.shortcutFromEvent(e);
    if (!chord) return;
    if (chord === 'escape') { onBlur(); return; }
    const keyStr = chord === 'backspace' ? '' : chord;
    const conflict = findConflict(ctx, action, keyStr);
    if (conflict) {
      btn.classList.remove('capturing');
      state.capturingBtn = null;
      endCapture();
      renderShortcutsEditor();
      showConflict(ctx, action, keyStr);
      return;
    }

    var shortcuts = /** @type {ShortcutConfig} */ (state.currentShortcuts);
    (shortcuts[ctx] = shortcuts[ctx] || {})[action] = keyStr;
    btn.classList.remove('capturing');
    state.capturingBtn = null;
    endCapture();
    renderShortcutsEditor();
    saveShortcuts();
  }

  document.addEventListener('keydown', onKey, true);

  function onBlur() {
    if (state.capturingBtn === btn) {
      btn.classList.remove('capturing');
      state.capturingBtn = null;
      endCapture();
      renderShortcutsEditor();
    }
    btn.removeEventListener('blur', onBlur);
  }
  btn.addEventListener('blur', onBlur);
}
