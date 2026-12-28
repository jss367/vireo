// ABA rarity codes on the Life List checklist: the code beside each species,
// the filter by code, and the dialog that saves the user's copy of the ABA
// Checklist. Vireo does not come with the checklist, so every control here
// reads the `aba_checklist` status the checklist page returns.
import {button, dialog, failure, modal, node, panel, panelSignal, select} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */

const CHECKLIST_PAGE = 'https://www.aba.org/aba-checklist/';
/** What a filter choice keeps, as the count line says it. */
/** @type {Record<string,string>} */
const KEEPS = {
  '3+':'ABA Code 3 or above', none:'no ABA code', 1:'ABA Code 1', 2:'ABA Code 2',
  3:'ABA Code 3', 4:'ABA Code 4', 5:'ABA Code 5', 6:'ABA Code 6',
};
let filter = 'all';

export function abaFilter() { return filter; }

/** The sort option exists only while a checklist is saved: the server refuses the order without one.
 * @param {Data|undefined} checklist @returns {string[][]} */
export function abaSortOptions(checklist) {
  return checklist?.installed ? [['aba','ABA code (rarest first)']] : [];
}

/** @param {Data} data */
export function abaCountLine(data) {
  const shown = data.card_total.toLocaleString();
  if (filter === 'all' || data.species_total === undefined) return shown + ' confirmed species in this view';
  return shown + ' of ' + data.species_total.toLocaleString() + ' confirmed species in this view have ' + KEEPS[filter];
}

export function abaEmptyLine() {
  return filter === 'all' ? 'No confirmed species in this view.'
    : 'No confirmed species in this view have ' + KEEPS[filter] + '.';
}

/** @param {HTMLTableCellElement} cell @param {Data} group @param {Data} checklist */
export function abaCell(cell, group, checklist) {
  if (group.aba_code == null) {
    cell.textContent = '—';
    cell.title = 'The ' + checklist.label + ' has no entry under this species\u2019 names. '
      + 'It lists birds recorded in the United States and Canada.';
    return;
  }
  const code = node('span', String(group.aba_code), 'lv-aba-code');
  code.dataset.code = String(group.aba_code);
  cell.append(code);
  const meaning = checklist.codes.find((/** @type {Data} */ entry) => entry.code === group.aba_code)?.meaning;
  cell.title = 'The ' + checklist.label + ' lists ' + group.aba_entry + ' as Code ' + group.aba_code
    + (meaning ? '. ' + meaning + '.' : '.');
}

/** @param {string|undefined} stamp */
function day(stamp) { return stamp ? stamp.slice(0, 10) : 'an unknown date'; }

/** @param {Data} checklist */
function savedCopy(checklist) {
  const wrap = node('div');
  wrap.append(node('p', 'Saved on this computer: ' + checklist.label
    + (checklist.published ? ' (' + checklist.published + ')' : '') + ', '
    + checklist.species.toLocaleString() + ' species, from ' + (checklist.source || 'an unknown source')
    + ' on ' + day(checklist.downloaded_at) + '.'));
  const table = node('table', '', 'lv-checklist');
  const head = table.createTHead().insertRow();
  for (const title of ['Code', 'Meaning', 'Species on the checklist']) head.append(node('th', title));
  const body = table.createTBody();
  for (const entry of checklist.codes) {
    const row = body.insertRow();
    row.insertCell().textContent = String(entry.code);
    row.insertCell().textContent = entry.meaning;
    row.insertCell().textContent = entry.species.toLocaleString();
  }
  wrap.append(table);
  return wrap;
}

/** @param {Data|undefined} checklist @param {()=>void} refresh */
function abaDialog(checklist, refresh) {
  panel('ABA rarity codes');
  const current = panelSignal();
  const progress = node('p');
  progress.setAttribute('aria-live', 'polite');
  /** @param {string} doing @param {() => Promise<Data>} save */
  async function saveWith(doing, save) {
    progress.textContent = doing;
    try {
      const saved = await save();
      if (current.aborted) return;
      progress.textContent = 'Saved the ' + saved.label + '.';
      dialog.close();
      refresh();
    } catch (error) {
      progress.textContent = '';
      throw error;
    }
  }
  const download = button(checklist?.installed ? 'Download again from aba.org' : 'Download from aba.org',
    () => saveWith('Asking aba.org for the checklist…',
      () => request('life-list/aba-checklist/download', {}, current)), 'lv-primary');
  const file = node('input');
  file.type = 'file';
  file.accept = '.csv,.zip';
  file.hidden = true;
  file.addEventListener('change', () => {
    const chosen = file.files?.[0];
    if (chosen) upload(chosen, current, saveWith).catch(failure);
  });
  const choose = button('Choose a file you downloaded…', () => file.click());
  const page = node('a', 'Open the checklist page on aba.org');
  page.href = CHECKLIST_PAGE;
  page.target = '_blank';
  page.rel = 'noopener';
  const actions = node('div', '', 'lv-life-tools');
  actions.append(download, choose, file, page);
  modal.append(
    node('p', 'The American Birding Association gives each bird on its checklist a code from 1 '
      + '(regular and widespread) to 6 (cannot be found). A code describes the whole United States and '
      + 'Canada, so a Code 1 bird can still be rare where you photographed it. Vireo shows the code beside '
      + 'each species in this checklist and can sort and filter by it. No identification reads a code.'),
    node('p', 'The checklist is the ABA\u2019s copyrighted work, so Vireo does not come with it. Download asks '
      + 'aba.org for the checklist page and its CSV file, and saves the species names and codes on this '
      + 'computer. Nothing about your library is sent.'),
    ...(checklist?.installed ? [savedCopy(checklist)] : []), actions, progress);
}

/** @param {File} chosen @param {AbortSignal} signal
 * @param {(doing:string, save:() => Promise<Data>) => Promise<void>} saveWith */
function upload(chosen, signal, saveWith) {
  return saveWith('Reading ' + chosen.name + '…', async () => {
    const form = new FormData();
    form.append('file', chosen, chosen.name);
    const response = await fetch('/api/life-list/aba-checklist/import', {method:'POST', body:form, signal});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not read that file.');
    return data;
  });
}

/** The filter and the checklist's name while a copy is saved, else the button that offers the codes.
 * @param {Data|undefined} checklist @param {()=>void} refresh @returns {HTMLElement[]} */
export function abaControls(checklist, refresh) {
  if (!checklist?.installed) {
    filter = 'all';
    return [button('Add ABA rarity codes…', () => abaDialog(checklist, refresh))];
  }
  const choices = select('ABA code', [
    ['all','Any ABA code or none'], ['3+','ABA Code 3 and above'], ['1','ABA Code 1'], ['2','ABA Code 2'],
    ['3','ABA Code 3'], ['4','ABA Code 4'], ['5','ABA Code 5'], ['6','ABA Code 6'], ['none','No ABA code'],
  ]);
  choices.value = filter;
  choices.addEventListener('change', () => { filter = choices.value; refresh(); });
  const about = button(checklist.label, () => abaDialog(checklist, refresh));
  about.title = 'Where the ABA codes come from, what each code means, and how to update them';
  return [choices, about];
}
