// The editor's photo search box and its results.
// ES module.

import { loadPhoto } from './loading.js';
import { confirmDiscardEdits, updateNavControls } from './navigation.js';
import { editNav, safeFetch } from './shared.js';
import { editorErrorMessage, isEditorDirty, state } from './state.js';

/** @param {string} text @param {boolean=} isError */ function setSearchStatus(text, isError) {
  var el = /** @type {HTMLElement} */ (document.getElementById('editorSearchStatus'));
  if (!el) return;
  el.textContent = text || '';
  el.classList.toggle('error', !!isError);
}

export function scheduleEditorSearch() {
  if (state.searchTimer) clearTimeout(state.searchTimer);
  state.searchTimer = null;
  var input = /** @type {HTMLInputElement} */ (document.getElementById('editorSearchInput'));
  var q = input ? input.value.trim() : '';
  if (!q) {
    clearEditorSearchResults();
    return;
  }
  if (q === state.searchQuery &&
      state.searchQuerySeq === state.searchSeq) {
    // Trimmed query unchanged since our last dispatch AND that dispatch is
    // still current (e.g. typing a trailing space after "American Robin"),
    // so its in-flight response will still pass the seq guard. Bumping the
    // seq here would invalidate it while the debounced replacement would
    // early-return on the same-query check, leaving the UI stuck at
    // "Searching...".
    return;
  }
  // Either the trimmed query actually changed, or the previously-dispatched
  // fetch has been invalidated by an intermediate keystroke (user typed a
  // different query then reverted before the debounce fired). In both cases
  // bump the seq so any in-flight response fails the seq guard, then debounce
  // a replacement fetch.
  state.searchSeq++;
  state.searchTimer = setTimeout(function() {
    state.searchTimer = null;
    runEditorSearch();
  }, 300);
}

function clearEditorSearchResults() {
  state.searchSeq++;
  state.searchQuery = '';
  state.searchQuerySeq = 0;
  state.navIds = (state.baseNavIds || []).slice();
  editNav()?.setList(state.navIds, state.photoId);
  setSearchStatus('');
  updateNavControls();
}

/** @param {{immediate?:boolean}=} opts */ export async function runEditorSearch(opts) {
  opts = opts || {};
  if (state.searchTimer) {
    clearTimeout(state.searchTimer);
    state.searchTimer = null;
  }
  var input = /** @type {HTMLInputElement} */ (document.getElementById('editorSearchInput'));
  var q = input ? input.value.trim() : '';
  if (!q) {
    clearEditorSearchResults();
    return;
  }
  if (q === state.searchQuery && !opts.immediate &&
      state.searchQuerySeq === state.searchSeq) {
    // Same trimmed query as our last dispatch and that dispatch is still
    // current (nothing invalidated it) — no need to refire. If the seqs no
    // longer match, `scheduleEditorSearch` bumped the seq because an
    // intermediate keystroke invalidated the in-flight response, so we must
    // fall through to dispatch a replacement.
    return;
  }
  if (isEditorDirty()) {
    setSearchStatus('Save or discard this photo before searching.', true);
    return;
  }

  var seq = ++state.searchSeq;
  state.searchQuery = q;
  state.searchQuerySeq = seq;
  setSearchStatus('Searching...');
  try {
    var params = new URLSearchParams();
    params.set('keyword', q);
    params.set('sort', 'name');
    /** @type {{photo_ids?:number[]}} */ var data = await safeFetch('/api/photos/ids?' + params.toString(), {}, {toast: false});
    if (seq !== state.searchSeq) return;
    var ids = (data.photo_ids || [])
      .map(function(id) { return Number(id); })
      .filter(function(id) { return Number.isFinite(id) && id > 0; });
    if (!ids.length) {
      state.navIds = [];
      editNav()?.setList([], null);
      setSearchStatus('No matches for "' + q + '".', true);
      updateNavControls();
      return;
    }

    var current = Number(state.photoId);
    var target = ids.indexOf(current) === -1 ? ids[0] || current : current;
    // Dirty state can change during the fetch above. Run the confirm before
    // any nav/status mutation so a dismissed prompt leaves the editor
    // untouched — otherwise the navIds/nav position/status would already
    // describe the search target while the still-loaded dirty photo isn't in
    // ids, leaving the editor visibly inconsistent.
    if (target !== current) {
      if (!(await confirmDiscardEdits('Discard unsaved edits to this photo?'))) return;
      // A newer search, or another photo opened, while the question was open.
      if (seq !== state.searchSeq || Number(state.photoId) !== current) return;
    }
    state.navIds = ids;
    editNav()?.setList(ids, target);
    setSearchStatus(ids.length.toLocaleString() + ' match' + (ids.length === 1 ? '' : 'es'));
    updateNavControls();
    if (target !== current) {
      await loadPhoto(target);
    }
  } catch (e) {
    if (seq !== state.searchSeq) return;
    setSearchStatus(editorErrorMessage(e) || 'Search failed', true);
  }
}
