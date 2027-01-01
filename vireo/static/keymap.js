// Shortcut matching, scoped dispatch and the Escape stack.
(function (window) {
  'use strict';

  /** @param {string} str */
  function parseShortcut(str) {
    var parts = str.toLowerCase().split('+');
    var key = parts.pop() || '';
    var mods = { ctrl: false, meta: false, shift: false, alt: false };
    parts.forEach(function (m) { if (m === 'ctrl' || m === 'meta' || m === 'shift' || m === 'alt') mods[m] = true; });
    return { key: key, ctrl: mods.ctrl, meta: mods.meta, shift: mods.shift, alt: mods.alt };
  }

  // The stored spelling is layout-independent for Space and Plus. Keep
  // platform shortcuts (ctrl) distinct from physical Control (control).
  /** @param {KeyboardEvent} e */
  function shortcutFromEvent(e) {
    if (e.isComposing || e.key === 'Dead' || e.key === 'Process' || e.key === 'Unidentified' ||
        (e.ctrlKey && e.metaKey) || e.getModifierState?.('AltGraph')) return '';
    const parts = [];
    let key = e.key.toLowerCase();
    if (e.ctrlKey || e.metaKey) parts.push('ctrl');
    // Shift produces different characters on different keyboard layouts.
    // A logical digit always retains its rating meaning on a shifted layout.
    if (e.shiftKey && key !== '+' && key !== '?' && !/^\d$/.test(key)) {
      parts.push('shift');
      if (e.code === 'Digit0') key = '0';
    }
    if (e.altKey) parts.push('alt');
    if (key === ' ') key = 'space';
    if (key === '+') key = 'plus';
    if (key === '\\') key = 'backslash';
    parts.push(key);
    return parts.join('+');
  }

  /** @param {KeyboardEvent} e @param {string} shortcutStr */
  function matchesShortcut(e, shortcutStr) {
    if (!shortcutStr) return false;
    const chord = shortcutFromEvent(e);
    const expected = shortcutStr.toLowerCase().replace(/^meta\+/, 'ctrl+')
      .replace(/(^|\+) $/, '$1space').replace(/(^|\+)\+$/, '$1plus').replace('shift+plus', 'plus');
    if (expected.startsWith('control+')) return e.ctrlKey && chord === expected.replace('control+', 'ctrl+');
    return chord === expected;
  }

  function isInputFocused() {
    var el = document.activeElement;
    if (!el) return false;
    var tag = el.tagName;
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return true;
    if (el instanceof HTMLElement && el.isContentEditable) return true;
    return false;
  }

  // scope -> array of shortcut definitions
  /** @type {Record<string, KeymapShortcut[]>} */
  var _registry = { global: [] };

  /** @param {string} scope @param {KeymapShortcut} shortcut */
  function register(scope, shortcut) {
    var shortcuts = _registry[scope] || (_registry[scope] = []);
    shortcuts.push(shortcut);
  }

  /** @param {string} scope */
  function shortcutsForScope(scope) {
    var globals = _registry.global || [];
    var scoped = _registry[scope];
    if (scope === 'global' || !scoped) return globals.slice();
    return scoped.concat(globals);
  }

  var _currentScope = 'global';

  /** @param {string} scope */
  function setScope(scope) { _currentScope = scope; }
  function getScope() { return _currentScope; }

  // Reference-counted body scroll lock. Stacked overlays each lock once on
  // open and unlock once on close; only the outermost transition touches the
  // DOM. Without this, closing a top overlay while a lower one is still open
  // would unconditionally unlock page scroll behind the active overlay.
  var _bodyScrollLockCount = 0;

  function lockBodyScroll() {
    if (_bodyScrollLockCount === 0) document.body.style.overflow = 'hidden';
    _bodyScrollLockCount++;
  }

  function unlockBodyScroll() {
    if (_bodyScrollLockCount === 0) return;
    _bodyScrollLockCount--;
    if (_bodyScrollLockCount === 0) document.body.style.overflow = '';
  }

  // Esc stack — single owner of the Escape key. Handlers push themselves
  // onto the stack; pressing Esc invokes (and removes) the top handler only.
  /** @type {{token: number, handler: (event: KeyboardEvent) => void}[]} */
  var _escStack = [];
  var _escNextToken = 1;

  /** @param {(event: KeyboardEvent) => void} handler */
  function pushEsc(handler) {
    var token = _escNextToken++;
    _escStack.push({ token: token, handler: handler });
    return token;
  }

  /** @param {number} token */
  function popEsc(token) {
    for (var i = _escStack.length - 1; i >= 0; i--) {
      var entry = _escStack[i];
      if (entry && entry.token === token) {
        _escStack.splice(i, 1);
        return true;
      }
    }
    return false;
  }

  /** @param {KeyboardEvent} e */
  function _handleEsc(e) {
    if (!matchesShortcut(e, 'escape')) return false;
    if (_escStack.length === 0) return false;
    var top = _escStack.pop();
    if (!top) return false;
    e.preventDefault();
    e.stopImmediatePropagation();
    try { top.handler(e); } catch (err) { console.error('Esc handler error', err); }
    return true;
  }

  // Pause flag — when set, the dispatcher yields the keypress entirely so a
  // higher-priority capture-phase listener (e.g. the /shortcuts editor's key
  // capture) can claim the next press without nav/global actions firing first.
  // Both listeners run in the capture phase; this dispatcher is registered at
  // module load and would otherwise win the race.
  var _dispatchPaused = false;
  /** @type {((event: KeyboardEvent) => void) | null} */
  var _captureKeyHandler = null;

  /** @param {(event: KeyboardEvent) => void} [captureHandler] */
  function pauseDispatch(captureHandler) {
    _dispatchPaused = true;
    _captureKeyHandler = captureHandler || null;
  }
  function resumeDispatch() { _dispatchPaused = false; _captureKeyHandler = null; }
  function isDispatchPaused() { return _dispatchPaused; }

  // Native menu accelerators can consume a key before the webview sees it.
  // Deliver that shortcut directly to the recorder that paused dispatch.
  /** @param {string} shortcut */
  function captureNativeShortcut(shortcut) {
    if (!_dispatchPaused || !_captureKeyHandler) return false;
    var parsed = parseShortcut(shortcut);
    _captureKeyHandler(new KeyboardEvent('keydown', {
      key: parsed.key, ctrlKey: parsed.ctrl, metaKey: parsed.meta,
      shiftKey: parsed.shift, altKey: parsed.alt, cancelable: true
    }));
    return true;
  }

  /** @param {KeyboardEvent} e */
  function _dispatch(e) {
    if (_dispatchPaused || e.isComposing || e.defaultPrevented) return;
    if (e.repeat && e.key === 'Escape') { e.preventDefault(); e.stopImmediatePropagation(); return; }
    // Esc runs first — even if focus is in an input, an open modal should
    // still be dismissable with Esc from a field inside it.
    if (_handleEsc(e)) return;
    // Find owns this chord before configurable actions can navigate or edit
    // a photo. Its later capture listener handles the event; recording still
    // takes priority via the pause check above.
    if (window.__TAURI_INTERNALS__ && window.VireoPageFind && matchesShortcut(e, 'ctrl+f')) return;
    if (isInputFocused()) return;
    if (document.querySelector?.('.shortcuts-overlay.open, #commandPalette:not([hidden])')) return;
    var candidates = shortcutsForScope(_currentScope);
    for (var i = 0; i < candidates.length; i++) {
      var sc = candidates[i];
      if (!sc || !matchesShortcut(e, sc.key)) continue;
      // Action contract: returning false means "I didn't actually handle this"
      // (e.g. early-return because an overlay is open). In that case we do NOT
      // preventDefault and we continue to the next candidate so another scope
      // still has a chance to handle the key.
      if (e.repeat && !sc.repeat) {
        e.preventDefault();
        e.stopImmediatePropagation();
        return;
      }
      var handled;
      try { handled = sc.action(e); }
      catch (err) { console.error('Keymap action error', err); handled = true; }
      if (handled !== false) {
        e.preventDefault();
        e.stopImmediatePropagation();
        return;
      }
      // action returned false — try the next candidate
    }
  }

  // Register in capture phase so the Esc-stack stops later document capture
  // listeners as well as bubble-phase page handlers from consuming the key.
  // This preserves the "Esc dismisses overlay without leaking to page" contract
  // that previously required individual capture-phase listeners per overlay.
  document.addEventListener('keydown', _dispatch, true);

  window.Keymap = {
    shortcutFromEvent,
    parseShortcut: parseShortcut,
    matchesShortcut: matchesShortcut,
    isInputFocused: isInputFocused,
    register: register,
    shortcutsForScope: shortcutsForScope,
    setScope: setScope,
    getScope: getScope,
    pushEsc: pushEsc,
    popEsc: popEsc,
    lockBodyScroll: lockBodyScroll,
    unlockBodyScroll: unlockBodyScroll,
    pauseDispatch: pauseDispatch,
    resumeDispatch: resumeDispatch,
    isDispatchPaused: isDispatchPaused,
    captureNativeShortcut: captureNativeShortcut
  };
})(window);
