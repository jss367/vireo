// The Keymap scope's shortcuts: the shared photo bindings and the staged
// decision actions, and the key caps the buttons show.
// ES module.

import { toggleEyes } from './comparison.js';
import { applyCurrent } from './apply.js';
import { clearCurrent, decideCurrent, moveRapidPhoto, undoLast } from './decisions.js';
import { isQueuePromptOpen, requestClassic, stepBurst, toggleSidebar } from './queue.js';
import {
  formatShortcut, loadShortcutLabels, publishKeyboardShortcuts, registerScopedShortcut, safeFetch,
  showBurstInspector, showBurstLayout,
} from './shared.js';
import { rapid } from './state.js';
import { toggleRapidZoom } from './zoom.js';

// Each scoped action consumes one keystroke. Global shortcuts remain available
// when the active view has no local work (for example, undo after Apply).
export var RAPID_SCOPE = 'pipeline_rapid_review';

/** @param {string} action */
function handleRapidShortcutAction(action) {
  if (isQueuePromptOpen()) return true;
  if (document.querySelector('.lightbox-overlay.active, .similar-overlay.active, .vireo-ctx-menu, .shortcuts-overlay.open, .help-overlay.active, .report-overlay.active, #commandPalette:not([hidden]), .modal-overlay.open')) return false;
  switch (action) {
    case 'forward': moveRapidPhoto(1); break;
    case 'previous': moveRapidPhoto(-1); break;
    case 'pick': decideCurrent('pick'); break;
    case 'reject': decideCurrent('reject'); break;
    case 'leave': decideCurrent('review'); break;
    case 'clear': clearCurrent(); break;
    case 'undo':
      if (!rapid.history.length) return false;
      undoLast();
      break;
    case 'apply': applyCurrent(false); break;
    case 'exit':
      if (document.getElementById('rapidSidebar')?.classList.contains('expanded')) toggleSidebar(false);
      else requestClassic(true);
      break;
    case 'nextBurst': stepBurst(1); break;
    case 'previousBurst': stepBurst(-1); break;
    case 'applyNext': applyCurrent(true); break;
    case 'grid': case 'pair': case 'single':
      if (rapid.seeded && !rapid.applying) showBurstLayout(action);
      break;
    case 'eyes':
      if (rapid.seeded && !rapid.applying) toggleEyes();
      break;
    case 'zoom':
      if (document.getElementById('grmLoupe')?.hidden) showBurstInspector(true);
      toggleRapidZoom();
      break;
    default: return false;
  }
  return true;
}

export async function loadRapidShortcuts() {
  const {effectiveRapidBindings, SHORTCUT_LABELS} = await loadShortcutLabels();
  const cfg = await safeFetch('/api/config', {}, {toast: false}).catch(() => (/** @type {RapidShortcutConfig} */ ({})));
  const shortcuts = cfg.keyboard_shortcuts || {};
  const bindings = effectiveRapidBindings(shortcuts);
  publishKeyboardShortcuts(shortcuts);
  for (const [action, key] of Object.entries(bindings)) {
    if (!key) continue;
    registerScopedShortcut(RAPID_SCOPE, {
      key, name: action, description: SHORTCUT_LABELS.pipeline_rapid_review?.[action] || action,
      category: 'Rapid Review', action: () => handleRapidShortcutAction(action),
    });
  }
  document.querySelectorAll('[data-rapid-key]').forEach(el => {
    const key = bindings[el.getAttribute('data-rapid-key') || ''];
    el.textContent = key ? formatShortcut(key) : '';
  });
}
