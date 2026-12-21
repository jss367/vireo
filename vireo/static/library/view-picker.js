import {el, node} from './controls.js';

/** @typedef {{id:number,name:string,pin_order?:number,group_name?:string,deleted?:number}} SavedView */

const picker = /** @type {HTMLSelectElement} */ (el('navPhotoView'));
const temporary = new Option('', 'current');
temporary.disabled = temporary.hidden = true;

/** @param {(id:number) => void} choose */
export function bindPicker(choose) {
  picker.hidden = false;
  picker.addEventListener('change', () => choose(Number(picker.value)));
}

/** The sidebar manages views. The tab strip offers the same live choices,
 * including imported views, without a second catalog request.
 * @param {SavedView[]} saved */
export function populatePicker(saved) {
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
 * @param {number | undefined} id @param {string} [description] */
export function showView(id, description = '') {
  temporary.text = description;
  picker.value = description ? 'current' : String(id || 0);
  picker.title = picker.selectedOptions[0]?.text || '';
  for (const row of el('savedViews').querySelectorAll('button[data-view-id]')) {
    if (id && row.getAttribute('data-view-id') === String(id)) row.setAttribute('aria-current','true');
    else row.removeAttribute('aria-current');
  }
}
