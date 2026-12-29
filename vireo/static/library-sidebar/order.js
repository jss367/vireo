import {button,el,node} from './controls.js';

const preference = 'vireo.library.sidebarOrder';
export const groups = new Map([
  ['dates',''], ['folders',''], ['species',''],
  ['places',''], ['trips',''], ['predictions',''],
  ['imports','Manage photos'], ['cameras','Equipment'], ['lenses','Equipment'],
]);

/** @param {Map<string,HTMLDetailsElement>} sections */
export function bindOrder(sections) {
  const toggle = el('reorderSections');
  const browse = el('browseSections');
  const editor = el('sectionOrder');
  const rows = el('sectionRows');
  const status = el('sectionStatus');
  const reset = el('resetSections');
  const defaults = [...groups.keys()];
  const saved = (localStorage.getItem(preference) || '').split(',').filter(id => groups.has(id));
  let order = [...new Set([...saved,...defaults])];
  const visible = () => order.filter(id => sections.has(id));

  function layout() {
    const ids = visible();
    const headings = ids.map(id => groups.get(id)).filter((name,i,all) => name !== all[i-1]);
    // The unlabeled sections belong directly under Browse by. A heading above
    // them would make them look like part of another group.
    const grouped = headings[0] === '' && new Set(headings).size === headings.length;
    browse.replaceChildren();
    rows.replaceChildren();
    let previous;
    for (const [index,id] of ids.entries()) {
      const details = sections.get(id);
      if (!details) continue;
      const group = groups.get(id);
      if (grouped && group && group !== previous) browse.append(node('h3',group,'lv-kicker'));
      previous = group;
      browse.append(details);
      const title = details.querySelector('summary')?.textContent || id;
      const row = node('div','','lv-row');
      row.dataset.section = id;
      row.append(node('span',title,'lv-grow'));
      for (const step of [-1,1]) {
        const arrow = button(step < 0 ? '↑' : '↓', () => move(index,index+step));
        arrow.setAttribute('aria-label','Move ' + title + (step < 0 ? ' up' : ' down'));
        arrow.disabled = !ids[index+step];
        row.append(arrow);
      }
      rows.append(row);
    }
    reset.hidden = order.join() === defaults.join();
  }

  /** @param {number} from @param {number} to */
  function move(from,to) {
    const ids = visible();
    const id = ids[from];
    const target = ids[to];
    if (!id || !target || from === to) return;
    // Keep the Browse-only predictions section in the preference on Website.
    order.splice(order.indexOf(id),1);
    order.splice(order.indexOf(target) + Number(from < to),0,id);
    localStorage.setItem(preference,order.join());
    layout();
    const row = rows.children.item(to);
    const arrows = row?.querySelectorAll('button');
    const direction = from < to ? 1 : 0;
    const next = arrows?.[direction];
    (next?.disabled ? arrows?.[1-direction] : next)?.focus();
    status.textContent = row?.firstElementChild?.textContent + ' moved to ' + (to+1) + ' of ' + ids.length + '.';
  }

  toggle.addEventListener('click', () => {
    browse.hidden = !browse.hidden;
    editor.hidden = !browse.hidden;
    toggle.textContent = editor.hidden ? 'Reorder' : 'Done';
    toggle.setAttribute('aria-expanded',String(!editor.hidden));
    status.textContent = '';
  });
  reset.addEventListener('click', () => {
    order = [...defaults];
    localStorage.removeItem(preference);
    layout();
    toggle.focus();
    status.textContent = 'Default order restored.';
  });
  bindDrag(rows,move);
  toggle.removeAttribute('disabled');
  layout();
}

/** @param {HTMLElement} rows @param {(from:number,to:number)=>void} move */
function bindDrag(rows,move) {
  /** @type {HTMLElement|null} */ let source = null;
  /** @type {HTMLElement|null} */ let target = null;
  /** @param {HTMLElement} row */
  const index = row => Array.from(rows.children).indexOf(row);
  function clear() {
    source?.classList.remove('lv-dragging');
    target?.classList.remove('lv-before','lv-after');
    source = target = null;
  }
  rows.addEventListener('pointerdown', event => {
    if (source || event.button || !event.isPrimary || !(event.target instanceof HTMLElement) || event.target.closest('button')) return;
    source = event.target.closest('[data-section]');
    if (!source) return;
    rows.setPointerCapture(event.pointerId);
    source.classList.add('lv-dragging');
  });
  rows.addEventListener('pointermove', event => {
    if (!source || !rows.hasPointerCapture(event.pointerId)) return;
    target?.classList.remove('lv-before','lv-after');
    target = document.elementFromPoint(event.clientX,event.clientY)?.closest('[data-section]') || null;
    if (target && target !== source && rows.contains(target)) {
      target.classList.add(index(target) < index(source) ? 'lv-before' : 'lv-after');
    }
  });
  rows.addEventListener('pointerup', event => {
    if (!rows.hasPointerCapture(event.pointerId)) return;
    if (source && target) move(index(source),index(target));
    clear();
  });
  rows.addEventListener('lostpointercapture',clear);
}
