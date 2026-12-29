import {el, node} from './controls.js';

/** @typedef {{id:number,name:string,pin_order?:number,group_name?:string,deleted?:number}} SavedView */

const picker = /** @type {HTMLSelectElement} */ (el('navPhotoView'));
const temporary = new Option('', 'current');
temporary.disabled = temporary.hidden = true;
const home = el('allPhotos');
const chip = el('activeViewChip');
const sidebar = el('librarySidebar');
let currentView = '';

/** @param {(id:number) => void} choose */
export function bindPicker(choose) {
  picker.hidden = false;
  picker.addEventListener('change', () => choose(Number(picker.value)));
  sidebar.addEventListener('click', event => {
    if (!(event.target instanceof Element)) return;
    const id = event.target.closest('button[data-view-id]:enabled')?.getAttribute('data-view-id');
    if (!id || (id === '0' && currentView === '0')) return;
    choose(id === currentView ? 0 : Number(id));
  });
  chip.addEventListener('click', () => {
    choose(0);
    home.focus();
  });
}

/** The sidebar manages views. The tab strip offers the same live choices,
 * including imported views, without a second catalog request.
 * @param {SavedView[]} saved */
export function populatePicker(saved) {
  home.removeAttribute('disabled');
  const value = picker.value;
  picker.replaceChildren(temporary, new Option('All photos', '0'));
  /** @type {Map<string, HTMLOptGroupElement>} */
  const groups = new Map();
  for (const row of saved) {
    if (row.deleted) continue;
    const label = row.pin_order ? 'Pinned' : row.group_name || 'Saved views';
    let group = groups.get(label);
    if (!group) {
      group = node('optgroup');
      group.label = label;
      groups.set(label, group);
      picker.append(group);
    }
    group.append(new Option(row.name, String(row.id)));
  }
  picker.value = value;
}

/** Keep the original option available as a reset when a saved view has
 * temporary refinements, or when the source is a previous photo set.
 * @param {number | undefined} id @param {string} [description] @param {string} [savedName] */
export function showView(id, description = '', savedName = '') {
  temporary.text = description;
  picker.value = description ? 'current' : String(id || 0);
  picker.title = picker.selectedOptions[0]?.text || '';
  chip.hidden = !savedName;
  el('activeViewName').textContent = savedName;
  chip.title = savedName ? savedName + ', show all photos' : '';
  chip.setAttribute('aria-label', chip.title);
  currentView = id ? String(id) : picker.value;
  syncSidebar();
}

/** Searching the sidebar rebuilds the buttons even while a view is opening. */
export function syncSidebar() {
  for (const row of sidebar.querySelectorAll('button[data-view-id]')) {
    const description = row.getAttribute('aria-description') || '';
    if (row.getAttribute('data-view-id') === currentView) {
      row.setAttribute('aria-current','true');
      if (row !== home) row.setAttribute('title',description + ' · Click again to show all photos');
    } else {
      row.removeAttribute('aria-current');
      if (row !== home) row.setAttribute('title',description);
    }
  }
}
