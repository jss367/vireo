import {node,button} from './controls.js';
/** @typedef {Record<string, any>} Data */
/** @typedef {{id:string|number|number[],exclude?:number[],op:string}} Choice */

/** @param {string} axis @param {Data[]} rows @param {Set<string>} opened @param {string} keyName
 * @param {HTMLInputElement} find @param {HTMLSelectElement} mode @param {HTMLElement} list @param {HTMLInputElement} direct
 * @param {Choice|undefined} selected @param {(axis:string,choice:Choice,label:string)=>void} choose */
export function drawRows(axis,rows,opened,keyName,find,mode,list,direct,selected,choose,limit=250) {
  const term = find.value.toLocaleLowerCase().trim();
  const tree = mode.value !== 'list' && !term;
  const parents = new Set(rows.map(r=>r.parent));
  const compact = tree && axis === 'folders' && mode.value === 'tree';
  const visible = new Map(/** @type {[any, Data[]][]} */ ([]));
  const focus = document.activeElement;
  const id = focus instanceof HTMLElement && list.contains(focus) ? focus.dataset.row : null;
  const top = list.scrollTop;
  list.replaceChildren();
  for (const r of rows) {
    if (tree && (!r.visible || compact && r.redundant)) continue;
    if (!tree && !term && axis === 'folders' && !r.direct) continue;
    if (!tree && !term && axis !== 'places' && parents.has(r.id)) continue;
    if (term && ![r.id,r.label,r.scientific,r.context,...(r.aliases || [])].some(
      word => String(word || '').toLocaleLowerCase().includes(term))) continue;
    const parent = tree ? (compact ? r.compactParent : r.tree_parent) : null;
    const group = visible.get(parent) || [];
    group.push(r);
    visible.set(parent, group);
  }
  let remaining = 0;
  /** @param {Data} r @param {number} depth */
  function draw(r, depth) {
    if (list.childElementCount >= limit) {remaining++; return;}
    const row = node('div', '', 'lv-row');
    row.style.paddingLeft = Math.min(5,depth) * 11 + 'px';
    const key = String(r.id);
    const children = visible.get(r.id);
    const open = opened.has(key);
    if (children) {
      const toggle = button(open ? '▾' : '▸', () => {
        if (open) opened.delete(key);
        else opened.add(key);
        localStorage.setItem(keyName,JSON.stringify([...opened].slice(-150)));
        drawRows(axis,rows,opened,keyName,find,mode,list,direct,selected,choose,limit);
      });
      toggle.dataset.row = 'expand-' + key;
      toggle.setAttribute('aria-label', (open ? 'Collapse ' : 'Expand ') + r.label);
      toggle.setAttribute('aria-expanded', String(open));
      row.append(toggle);
    }
    const value = r.op === 'only' ? key.replace(/:only$/, '') : r.id;
    const pick = button(r.label, () => choose(axis, {id:value, op:axis === 'folders' && direct.checked ? 'exact' : r.op},
      r.op === 'only' ? r.context + ' · ' + r.label : r.label), 'lv-grow');
    pick.dataset.row = key;
    if (r.context || r.scientific) pick.append(node('small', r.context || r.scientific));
    pick.setAttribute('aria-pressed', String(Array.isArray(selected?.id) ? selected.id.includes(value) : selected?.id === value && (axis === 'folders' || selected?.op === r.op)));
    if (axis === 'folders' && selected?.exclude?.includes(value)) pick.prepend('Excluded · ');
    const count = axis === 'folders' && direct.checked ? r.direct : r.count;
    pick.setAttribute('aria-label',[r.label,r.context,count + ' photos'].filter(Boolean).join(' · '));
    row.append(pick, node('small', String(count)));
    list.append(row);
    if (children && open) for (const child of children) draw(child, depth+1);
  }
  for (const row of visible.get(null) || []) draw(row, 0);
  if (remaining) list.append(button('Show more…', () => {
    drawRows(axis,rows,opened,keyName,find,mode,list,direct,selected,choose,limit+250);
    const next = list.children[limit]?.querySelector('.lv-grow');
    if (next instanceof HTMLElement) next.focus();
  }));
  if (!list.childElementCount) list.textContent = 'No matches';
  list.scrollTop = top;
  if (id) /** @type {HTMLButtonElement|null} */ (list.querySelector('button[data-row="' + CSS.escape(id) + '"]'))?.focus({preventScroll:true});
}

/** @param {KeyboardEvent} event */
export function moveFocus(event) {
  const target = event.target;
  const list = event.currentTarget;
  if (!(target instanceof HTMLButtonElement) || !(list instanceof HTMLElement)) return;
  const row = target.parentElement;
  if (!row) return;
  const toggle = row.querySelector('button[aria-expanded]');
  const open = toggle?.getAttribute('aria-expanded') === 'true';
  if ((event.key === 'ArrowRight' && !open || event.key === 'ArrowLeft' && open) && toggle instanceof HTMLButtonElement) {
    event.preventDefault();
    toggle.click();
    return;
  }
  const rows = [...list.querySelectorAll('.lv-row')];
  const index = rows.indexOf(row);
  const next = {ArrowUp:index-1, ArrowDown:index+1, Home:0, End:rows.length-1};
  if (Object.hasOwn(next,event.key)) {
    event.preventDefault();
    const field = rows[next[/** @type {keyof typeof next} */(event.key)]]?.querySelector('.lv-grow');
    if (field instanceof HTMLButtonElement) field.focus();
  }
}

/** @param {Data[]} items @returns {Data[]} */
export function folders(items) {
  const children = new Map();
  for (const row of items) children.set(row.parent_id,(children.get(row.parent_id) || 0)+1);
  const byId = new Map(items.map(row=>[row.id,row]));
  const redundant = (/** @type {Data} */ row) => children.get(row.id) === 1 && !row.total;
  return items.map(f=>{
    let parent = byId.get(f.parent_id);
    for (let i=0; parent && i<100 && redundant(parent); i++) parent = byId.get(parent.parent_id);
    const status = f.status === 'missing' ? ' · Offline' : f.status === 'partial' ? ' · Partial' : '';
    return {id:f.id,label:(f.name || f.path.split('/').pop()) + status, context:f.path,
      direct:f.total,count:f.subtree,tree_parent:f.parent_id,compactParent:parent?.id ?? null,
      visible:true,op:'under',redundant:redundant(f)};
  });
}
