// Back to Browse, the unsaved-edits guard, and Prev/Next photo navigation.
// ES module.

import { loadPhoto } from './loading.js';
import { confirmInPage } from './shared.js';
import { isEditorDirty, state } from './state.js';

// Ask before unsaved edits are lost. Resolves true when there is nothing to
// lose or the user agrees. The editor keeps running while the question is
// open, so callers check their own guards again afterwards.
/** @param {string} title @param {string=} confirmLabel */ export async function confirmDiscardEdits(title, confirmLabel) {
  if (!isEditorDirty()) return true;
  return confirmInPage({title: title, confirmLabel: confirmLabel || 'Discard edits', danger: true});
}

export async function goBackToBrowse() {
  if (!(await confirmDiscardEdits('Discard unsaved edits to this photo?'))) return;
  // The explicit confirm above already covered this navigation; don't let the
  // beforeunload guard prompt a second time. Re-arm shortly after in case the
  // navigation is cancelled or the page comes back from the bfcache.
  state.suppressUnloadPrompt = true;
  setTimeout(function() { state.suppressUnloadPrompt = false; }, 1000);
  if (window.history.length > 1) window.history.back();
  else window.location.href = '/library?tool=browse';
}

export function initUnloadGuard() {
  // Prev/Next confirm discards via editorNav, and Back via goBackToBrowse —
  // this catches every other way off the page with unsaved edits: navbar
  // links, refresh, tab close.
  window.addEventListener('beforeunload', function(e) {
    if (state.suppressUnloadPrompt || !isEditorDirty()) return;
    e.preventDefault();
    e.returnValue = '';
  });
}

export function updateNavControls() {
  var ids = state.navIds || [];
  var idx = ids.indexOf(Number(state.photoId));
  var prev = /** @type {HTMLButtonElement} */ (document.getElementById('prevBtn'));
  var next = /** @type {HTMLButtonElement} */ (document.getElementById('nextBtn'));
  var pos = /** @type {HTMLElement} */ (document.getElementById('editorNavPos'));
  var hasNav = ids.length > 1 && idx !== -1;
  if (prev) { prev.hidden = !hasNav; prev.disabled = !hasNav || idx <= 0; }
  if (next) { next.hidden = !hasNav; next.disabled = !hasNav || idx >= ids.length - 1; }
  if (pos) pos.textContent = hasNav ? (idx + 1) + ' / ' + ids.length : '';
}

/** @param {number} delta */ export async function editorNav(delta) {
  var ids = state.navIds || [];
  var current = Number(state.photoId);
  var idx = ids.indexOf(current);
  if (idx === -1) return false;
  var newIdx = idx + delta;
  if (newIdx < 0 || newIdx >= ids.length) return false;
  if (!(await confirmDiscardEdits('Discard unsaved edits to this photo?'))) return;
  // The answer was about the photo that was open when the question was asked.
  if (Number(state.photoId) !== current) return;
  var photoId = ids[newIdx]; if (photoId !== undefined) loadPhoto(photoId);
}
