// Bulk actions over the selection: apply type, move to the top level and delete.

import { state } from './state.js';
import { loadKeywords } from './loading.js';
import { keywordErrorMessage } from './merge-helpers.js';
import { confirmInPage, showToast } from './shared.js';

let savingType = false;

export function bindKeywordBulkApply() {
  document.getElementById('kwBulkApply')?.addEventListener('click', () => {
    const newType = /** @type {HTMLSelectElement} */ (document.getElementById('kwBulkType')).value;
    applyKeywordType(Array.from(state.selectedIds), newType);
  });
}

// A retype can merge away an id. Refresh identities once after all writes,
// and retry only the failed ids, even if the selection changes afterwards.
/** @param {number[]} ids @param {string} newType */
export async function applyKeywordType(ids, newType) {
  if (!ids.length || !newType || savingType) return;
  savingType = true;
  const result = /** @type {HTMLElement} */ (document.getElementById('kwTypeResult'));
  const apply = /** @type {HTMLButtonElement} */ (document.getElementById('kwBulkApply'));
  apply.disabled = true;
  result.textContent = 'Changing keyword types…';
  /** @type {Map<number, string>} */ const failures = new Map();
  let merged = 0;
  try {
    for (const id of ids) {
      try {
        const resp = await fetch('/api/keywords/' + id, {
          method: 'PUT',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({type: newType})
        });
        /** @type {KeywordMutation} */ const data = await resp.json();
        if (!resp.ok || data.error) throw new Error(data.error || ('HTTP ' + resp.status));
        if (data.merged) merged++;
      } catch (e) {
        const kw = state.allKeywords.find(k => k.id === id);
        failures.set(id, (kw?.name || 'Keyword ' + id) + ': ' + keywordErrorMessage(e));
      }
    }
    state.selectedIds.clear();
    failures.forEach((_, id) => state.selectedIds.add(id));
    /** @type {HTMLSelectElement} */ (document.getElementById('kwBulkType')).value = '';
    await loadKeywords();
    result.textContent = (ids.length - merged - failures.size) + ' changed, ' + merged +
      ' merged, ' + failures.size + ' failed. ';
    if (failures.size) {
      result.append(Array.from(failures.values()).join(' · ') + ' ');
      const retry = document.createElement('button');
      retry.type = 'button';
      retry.className = 'kw-bulk-btn';
      retry.textContent = 'Retry failed changes';
      retry.addEventListener('click', () => applyKeywordType(Array.from(failures.keys()), newType));
      result.append(retry);
    }
  } finally {
    apply.disabled = false;
    savingType = false;
  }
}

/** @param {number[]} ids */
export async function moveKeywordsToTopLevel(ids) {
  try {
    const resp = await fetch('/api/keywords/top-level', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({keyword_ids: ids})
    });
    const data = await resp.json();
    if (!resp.ok || data.error) throw new Error(data.error || ('HTTP ' + resp.status));
    await loadKeywords();
    const moved = data.moved.length + ' keyword' + (data.moved.length === 1 ? '' : 's') + ' moved to the top level';
    if (data.blocked.length) {
      const first = data.blocked[0];
      showToast(moved + ', ' + data.blocked.length + ' not moved. ' + (first.name || 'Keyword ' + first.id) +
        ': ' + first.error, 'error');
    } else {
      showToast(moved, 'success');
    }
  } catch (e) {
    showToast('Could not move the keywords: ' + keywordErrorMessage(e), 'error');
  }
}

// -- Bulk delete --
export async function deleteSelectedKeywords() {
  const ids = Array.from(state.selectedIds);
  if (!ids.length) return;
  if (!(await confirmInPage({
    title: 'Delete ' + ids.length + ' keyword(s)?',
    message: 'This will also remove them from all photos.',
    confirmLabel: ids.length === 1 ? 'Delete keyword' : 'Delete keywords',
    danger: true,
  }))) return;

  let failed = 0;
  let firstError = '';
  for (const id of ids) {
    try {
      const resp = await fetch('/api/keywords/' + id, { method: 'DELETE' });
      if (!resp.ok) {
        /** @type {KeywordMutation} */ const data = await resp.json().catch(() => ({}));
        throw new Error(data.error || ('HTTP ' + resp.status));
      }
      state.allKeywords = state.allKeywords.filter(k => k.id !== id);
      delete state.parentMap[id];
    } catch(e) {
      console.error('Failed to delete', id, e);
      failed++;
      if (!firstError) firstError = keywordErrorMessage(e) || 'request failed';
    }
  }
  state.selectedIds.clear();
  await loadKeywords();
  if (failed) {
    showToast('Could not delete ' + failed + ' of ' + ids.length +
      ' keyword(s): ' + firstError, 'error');
  }
}
