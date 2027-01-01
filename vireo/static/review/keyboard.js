// The accept, reject and skip keyboard shortcuts for the first visible pending card.
// ES module.

import { acceptPrediction, rejectPrediction } from './decisions.js';
import { getVisibleItems, predictionTarget, renderGrid, skipReviewPrediction } from './grid.js';
import { matchesShortcut, showToast } from './shared.js';
import { state } from './state.js';

/** @type {{accept:string;reject:string;skip_pending:string}|null} */ var _shortcuts = null;

/** @param {{accept:string;reject:string;skip_pending:string}} shortcuts */
export function setReviewShortcuts(shortcuts) {
  _shortcuts = shortcuts;
}

/* ---------- Keyboard Shortcuts ---------- */
export function bindReviewKeyboard() {
  document.addEventListener('keydown', function(e) {
    if (e.target instanceof Element && e.target.closest('input, textarea, select, [role=textbox]')) return;
    if (e.isComposing || e.repeat || e.defaultPrevented || (e.target instanceof HTMLElement && e.target.isContentEditable)) return;
    if (state.mode !== 'review') return;
    if (!_shortcuts) return;
    // Ignore prediction keys while a filter-driven reload is in flight — the ``predictions``
    // array still points at the pre-reload rows, so a keystroke would
    // accept/skip a card that no longer matches the visible chips.
    if (state.predictionsReloading) return;
    // No-op while an overlay owns the keyboard (lightbox, burst modal, etc.) —
    // otherwise prediction keys would invisibly accept/reject grid cards behind it.
    if (document.querySelector(/** @type {'div'} */ ('.lightbox-overlay.active, .pipeline-overlay.active, .similar-overlay.active, .modal-overlay.open, .grm-overlay.open, .inspect-overlay.open, .shortcuts-overlay.open, .help-overlay.active, .report-overlay.active, dialog[open], .vireo-ctx-menu, #commandPalette:not([hidden])'))) return;
    const accept = matchesShortcut(e, _shortcuts.accept);
    const reject = matchesShortcut(e, _shortcuts.reject);
    const skip = matchesShortcut(e, _shortcuts.skip_pending);
    if (!accept && !reject && !skip) {
      if (matchesShortcut(e, 'x') && _shortcuts.reject === 'r') {
        e.preventDefault();
        showToast('Use R to reject a prediction. X rejects photos in photo views.', 'info');
      }
      return;
    }
    const items = getVisibleItems();
    const first = predictionTarget(items);
    if (!first || !document.querySelector('#grid .keyboard-target[data-pred-id="' + first.id + '"]')) return;
    e.preventDefault();
    if (skip) {
      if (predictionTarget(items.filter(p => p.id !== first.id))) {
        skipReviewPrediction(first.id);
        renderGrid();
      } else showToast('This is the last pending prediction in this view.', 'info');
    } else if (accept) acceptPrediction(first.id);
    else if (reject) rejectPrediction(first.id);
  });
}
