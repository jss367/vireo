import {button,el,node} from './controls.js';

const preference = 'vireo.library.sidebarOrder';
const hiddenKey = 'vireo.library.hiddenSections';
export const axes = ['dates','folders','species','places','trips','predictions','imports','cameras','lenses'];

/** @param {string} id @param {HTMLDetailsElement} details */
function rememberOpen(id,details) {
  const key = 'vireo.library.open.' + id;
  const saved = localStorage.getItem(key);
  if (saved !== null) details.open = saved === 'true';
  details.addEventListener('toggle', () => localStorage.setItem(key,String(details.open)));
}

/** @param {string} id @param {string} title @param {HTMLDetailsElement} details @param {Set<string>} hidden */
function visibilityControl(id,title,details,hidden) {
  const check = node('input');
  check.type = 'checkbox';
  check.checked = !details.hidden;
  check.setAttribute('aria-label','Show ' + title);
  check.addEventListener('change', () => {
    details.hidden = !check.checked;
    if (check.checked) hidden.delete(id);
    else {
      hidden.add(id);
      details.open = false;
    }
    localStorage.setItem(hiddenKey,[...hidden].join());
  });
  return check;
}

/** @param {Map<string,HTMLDetailsElement>} sections */
export function bindOrder(sections) {
  const toggle = el('reorderSections');
  const browse = el('browseSections');
  const editor = el('sectionOrder');
  const rows = el('sectionRows');
  const status = el('sectionStatus');
  const reset = el('resetSections');
  const hidden = new Set((localStorage.getItem(hiddenKey) || '').split(',').filter(id => axes.includes(id)));
  const saved = (localStorage.getItem(preference) || '').split(',').filter(id => axes.includes(id));
  let order = [...new Set([...saved,...axes])];
  const available = () => order.filter(id => sections.has(id));
  rememberOpen('saved', /** @type {HTMLDetailsElement} */ (el('savedSection')));
  for (const [id,details] of sections) {
    rememberOpen(id,details);
    details.hidden = hidden.has(id);
    if (details.hidden) details.open = false;
  }

  function layout() {
    const ids = available();
    browse.replaceChildren();
    rows.replaceChildren();
    for (const [index,id] of ids.entries()) {
      const details = sections.get(id);
      if (!details) continue;
      browse.append(details);
      const title = details.querySelector('summary')?.textContent || id;
      const row = node('div','','lv-row');
      row.dataset.section = id;
      row.append(visibilityControl(id,title,details,hidden),node('span',title,'lv-grow'));
      for (const step of [-1,1]) {
        const arrow = button(step < 0 ? '↑' : '↓', () => move(index,index+step));
        arrow.setAttribute('aria-label','Move ' + title + (step < 0 ? ' up' : ' down'));
        arrow.disabled = !ids[index+step];
        row.append(arrow);
      }
      rows.append(row);
    }
  }

  /** @param {number} from @param {number} to */
  function move(from,to) {
    const ids = available();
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
    status.textContent = row?.querySelector('span')?.textContent + ' moved to ' + (to+1) + ' of ' + ids.length + '.';
  }

  toggle.addEventListener('click', () => {
    browse.hidden = !browse.hidden;
    editor.hidden = !browse.hidden;
    toggle.textContent = editor.hidden ? 'Customize' : 'Done';
    toggle.setAttribute('aria-expanded',String(!editor.hidden));
    status.textContent = '';
  });
  el('collapseSections').addEventListener('click', () => {
    for (const section of sections.values()) section.open = false;
    status.textContent = 'All Browse by sections collapsed.';
  });
  reset.addEventListener('click', () => {
    order = [...axes];
    hidden.clear();
    localStorage.removeItem(hiddenKey);
    for (const section of sections.values()) {
      section.hidden = false;
      section.open = false;
    }
    localStorage.removeItem(preference);
    layout();
    toggle.focus();
    status.textContent = 'Default sections and order restored.';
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
    if (source || event.button || !event.isPrimary || !(event.target instanceof HTMLElement) || event.target.closest('button,input')) return;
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
