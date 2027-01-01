// The review of species stored under several names: load iNaturalist's names,
// then merge the chosen species one at a time through the merge endpoints.

import { state } from './state.js';
import { loadKeywords, managerUrl } from './loading.js';
import { keywordErrorMessage } from './merge-helpers.js';
import { showToast } from './shared.js';

/** @param {string} id */
function element(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @template T @param {string} path @param {object} body @returns {Promise<T>} */
async function post(path, body) {
  const response = await fetch(managerUrl(path), {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'The request failed.');
  return data;
}

/** @param {number} count @param {string} noun */
function counted(count, noun) {
  return count.toLocaleString() + ' ' + noun + (count === 1 ? '' : 's');
}

/** @param {KeywordDoubleName} merge */
function mergeRow(merge) {
  const row = document.createElement('div');
  const label = document.createElement('label');
  const box = document.createElement('input');
  const name = document.createElement('strong');
  const note = document.createElement('span');
  box.type = 'checkbox';
  box.checked = !merge.unfamiliar.length;
  name.textContent = merge.name;
  note.className = 'kw-parent';
  note.textContent = merge.keywords.map(k => k.name + ' (' + counted(k.photo_count, 'photo') + ')').join(' + ')
    + (merge.unfamiliar.length
      ? '. Not a name iNaturalist lists for this species: ' + merge.unfamiliar.join(', ') + '. Check its photos first.' : '');
  label.append(box, ' ', name, ' ', note);
  row.append(label);
  return {row, box, note, merge};
}

/** @param {KeywordDoubleName} merge */
async function mergeSpecies(merge) {
  const body = {keyword_ids: merge.keywords.map(k => k.id), target_id: merge.target_id, overrides: {name: merge.name}};
  /** @type {KeywordMergePreview & {preview_token?: string}} */ const preview = await post('merge-preview', body);
  if (!preview.preview_token) throw new Error('These keywords differ in more than their name. Merge them from the table.');
  await post('merge', {...body, preview_token: preview.preview_token});
}

/** @param {ReturnType<typeof mergeRow>[]} rows @param {HTMLButtonElement} button */
async function mergeChosen(rows, button) {
  const chosen = rows.filter(r => r.box.checked && !r.box.disabled);
  let failed = 0;
  button.disabled = true;
  for (const [index, {box, note, merge}] of chosen.entries()) {
    button.textContent = 'Merging ' + (index + 1) + ' of ' + chosen.length + '…';
    box.disabled = true;
    try {
      await mergeSpecies(merge);
      note.textContent = 'Merged.';
    } catch (error) {
      failed += 1;
      box.checked = false;
      note.textContent = 'Not merged: ' + keywordErrorMessage(error);
    }
  }
  state.selectedIds.clear();
  await loadKeywords();
  showToast(counted(chosen.length - failed, 'merge') + ' done' + (failed ? ', ' + failed + ' failed.' : '.'), failed ? 'error' : undefined);
}

/** @param {KeywordDoubleNames} found */
function showReview(found) {
  const list = element('kwDoubleNames');
  const rows = found.merges.map(mergeRow);
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'kw-link-btn';
  const update = () => {
    const count = rows.filter(r => r.box.checked && !r.box.disabled).length;
    button.textContent = count ? 'Merge names of ' + count.toLocaleString() + ' species' : 'Merge names';
    button.disabled = !count;
  };
  button.addEventListener('click', () => mergeChosen(rows, button).finally(update));
  list.replaceChildren(...rows.map(r => r.row));
  if (rows.length) list.append(button);
  else list.append('No species has two names to merge.');
  for (const {box} of rows) box.addEventListener('change', update);
  update();
  if (found.kept.length) {
    const kept = document.createElement('p');
    kept.className = 'kw-parent';
    kept.textContent = 'Kept, because iNaturalist uses them for subspecies: '
      + found.kept.map(k => k.name + ' (' + k.species + ')').join(', ') + '.';
    list.append(kept);
  }
}

let generation = 0;
async function loadDoubleNames() {
  const request = ++generation;
  element('kwDoubleNames').textContent = 'Asking iNaturalist for its names…';
  try {
    /** @type {KeywordDoubleNames} */ const found = await post('double-names', {});
    if (request === generation) showReview(found);
  } catch (error) {
    if (request === generation) element('kwDoubleNames').textContent = keywordErrorMessage(error);
  }
}

export function bindDoubleNames() {
  element('kwReviewDoubleNames').addEventListener('click', () => {
    element('kwDoubleNameReview').hidden = false;
    loadDoubleNames();
  });
}

/** Close the review and drop an answer still on its way. */
export function resetDoubleNames() {
  generation += 1;
  element('kwDoubleNameReview').hidden = true;
  element('kwDoubleNames').replaceChildren();
}
