// loadKeywords(): the identities fetch that every edit refetches through.

import { state } from './state.js';
import { render } from './render.js';

// The Library can include independently kept photos outside the standalone tool's grants.
/** @param {string} path */
export function managerUrl(path) {
  return '/api/keywords/' + path + (document.getElementById('keywordManager') ? '?library=1' : '');
}

let generation = 0;
export async function loadKeywords() {
  const request = ++generation;
  const table = /** @type {HTMLElement} */ (document.getElementById('kwTable'));
  table.inert = true;
  try {
    const response = await fetch(managerUrl('identities'));
    if (!response.ok) throw new Error('Could not load keywords');
    const groups = await response.json();
    if (request !== generation) return;
    state.identityGroups = groups;
    table.inert = false;
    state.allKeywords = state.identityGroups.flatMap(group => group.members);
    const editable = new Set((state.showRecords ? state.allKeywords : state.identityGroups.filter(k => k.members.length === 1)).map(k => k.id));
    state.selectedIds.forEach(id => { if (!editable.has(id)) state.selectedIds.delete(id); });
    state.parentMap = {};
    state.allKeywords.forEach(k => { state.parentMap[k.id] = k.name; });
    render();
  } catch(e) {
    if (request !== generation) return;
    state.allKeywords = [];
    state.identityGroups = [];
    state.selectedIds.clear();
    render();
    /** @type {HTMLElement} */ (document.getElementById('kwEmpty')).style.display = 'block';
    /** @type {HTMLElement} */ (document.getElementById('kwEmpty')).textContent = 'Failed to load keywords.';
  }
}
