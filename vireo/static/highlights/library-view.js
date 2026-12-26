// The photo view this browser tab holds in the Library, when the tab came
// from there. The Library keeps it in sessionStorage. This page shows it in
// the navbar's photo view picker, sends it with every highlights request and
// writes the picker's choice back, so the Library opens on the same photos.
// ES module.

import { safeFetch } from './shared.js';

/** @typedef {Record<string, any>} Data */

/** @param {string} catalog @returns {Data} */
function allPhotos(catalog) {
  return {version: 1, catalog, source: {kind: 'library'}, choices: {}};
}

/** What the Library remembered for this tab, or null when the tab never opened the Library.
 * @returns {Data | null} */
function readTab() {
  // vireo-library-links.js sets this before the page draws, and the template
  // hides the page's own folder, year and species controls by it.
  if (!document.documentElement.dataset.libraryMode) return null;
  const catalog = sessionStorage.getItem('vireo.library.active') || '';
  try {
    const state = JSON.parse(sessionStorage.getItem('vireo.library.' + catalog) || 'null');
    if (state?.scope?.view && state.catalog === catalog) return state;
  } catch { /* A state this page cannot read shows every photo. */ }
  return {catalog, scope: {view: allPhotos(catalog)}, labels: []};
}

/** @type {Data | null} */
let tab = readTab();
let viewName = 'All photos';

/** @param {Data} view */
function filtered(view) {
  const rules = view.rules;
  return !!(Object.keys(view.choices || {}).length || (Array.isArray(rules) ? rules.length : rules) || view.visual);
}

/** Whether the photo view picker, and not the page's own controls, chooses the photos. */
export function readsLibraryView() {
  return !!tab;
}

/** The view to send with a request, or null when it selects every photo.
 * @returns {Data | null} */
export function libraryScope() {
  if (!tab) return null;
  // The tab keeps its own copy of a saved view, so its revision is not sent:
  // a view renamed in another tab still opens here.
  const scope = {...tab.scope};
  delete scope.revision;
  if (!scope.saved_id && !scope.collection_id && scope.view.source.kind === 'library' && !filtered(scope.view)) {
    return null;
  }
  return {...scope, catalog: tab.catalog};
}

/** The name the picker shows, for the Save default. */
export function libraryViewName() {
  return viewName;
}

/** @param {HTMLSelectElement} picker @param {Data} catalog */
function show(picker, catalog) {
  const state = /** @type {Data} */ (tab);
  const {view, saved_id: id} = state.scope;
  const saved = id && catalog.saved.find((/** @type {Data} */ row) => row.id === id && !row.deleted)?.name;
  const origin = catalog.origins.find((/** @type {Data} */ row) => row.id === view.source.id)?.name;
  var text = filtered(view) ? (origin ? origin + ' · Filtered' : 'Filtered photos') : origin || '';
  if (id) text = !saved ? 'View unavailable' : state.savedCopy === JSON.stringify(view) ? '' : saved + ' · Modified';
  /** @type {HTMLOptionElement} */ (picker.options[0]).text = text;
  picker.value = text ? 'current' : String(id || 0);
  viewName = picker.selectedOptions[0]?.text || 'All photos';
  picker.title = viewName;
  // A saved view's name already stands for its choices. A filtered view has
  // no name, so the line lists what the Library sidebar narrowed it to.
  const labels = new Map(state.labels || []);
  const parts = text ? Object.entries(/** @type {Record<string, Data>} */ (view.choices || {}))
    .map(([axis, choice]) => String(labels.get(axis) || choice.id)) : [];
  /** @type {HTMLElement} */ (document.getElementById('libraryViewName')).textContent =
    viewName + (parts.length ? ' (' + parts.join(' · ') + ')' : '');
  /** @type {HTMLElement} */ (document.getElementById('libraryViewLine')).hidden = false;
}

/** @param {HTMLSelectElement} picker @param {Data[]} saved */
function populate(picker, saved) {
  const temporary = new Option('', 'current');
  temporary.disabled = temporary.hidden = true;
  picker.replaceChildren(temporary, new Option('All photos', '0'));
  /** @type {Map<string, HTMLOptGroupElement>} */
  const groups = new Map();
  for (const row of saved) {
    if (row.deleted) continue;
    const label = row.pin_order ? 'Pinned' : row.group_name || 'Saved views';
    var group = groups.get(label);
    if (!group) {
      group = document.createElement('optgroup');
      group.label = label;
      groups.set(label, group);
      picker.append(group);
    }
    group.append(new Option(row.name, String(row.id)));
  }
}

/** Put the picker's choice where the Library reads this tab's view.
 * @param {number} id @param {string} catalog */
async function choose(id, catalog) {
  /** @type {Data} */
  var scope = {view: allPhotos(catalog)};
  if (id) {
    /** @type {Data} */
    const data = await safeFetch('/api/library/resolve', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({saved_id: id, catalog, preview: true}),
    });
    scope = {saved_id: id, revision: data.saved.revision,
      view: {...data.view, catalog, choices: data.view.choices || {}}};
  }
  tab = {scope, tool: 'browse', page: 1, savedCopy: id ? JSON.stringify(scope.view) : '', catalog, labels: []};
  sessionStorage.setItem('vireo.library.' + catalog, JSON.stringify(tab));
}

/** Show the tab's view in the navbar picker and reload when the user picks another.
 * @param {() => void} changed */
export async function bindLibraryView(changed) {
  if (!tab) return;
  const picker = /** @type {HTMLSelectElement} */ (document.getElementById('navPhotoView'));
  /** @type {Data} */
  const catalog = await safeFetch('/api/library/views', undefined, {toast: false});
  if (tab.catalog !== catalog.catalog) {
    // The tab's view belongs to another catalog, and the server refused it.
    tab = {catalog: catalog.catalog, scope: {view: allPhotos(catalog.catalog)}, labels: []};
    changed();
  }
  populate(picker, catalog.saved);
  show(picker, catalog);
  picker.hidden = false;
  picker.addEventListener('change', async () => {
    picker.disabled = true;
    try {
      await choose(Number(picker.value), catalog.catalog);
      changed();
    } catch { /* safeFetch said why; the picker returns to the view still shown. */ }
    picker.disabled = false;
    show(picker, catalog);
  });
}
