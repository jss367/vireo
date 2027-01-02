import {node,button,failure} from './controls.js';
import {request} from './shared.js';
import {hasDay,markAudit} from './dates.js';
/** @typedef {Record<string, any>} Data */
/** @typedef {{id:string|number|number[],exclude?:number[],op:string}} Choice */
/** @typedef {'open'|'toggle'|'extend'|'exclude'} Action */
/** @typedef {{axis:string, rows:Data[], opened:Set<string>, keyName:string, find:HTMLInputElement,
 *   mode:HTMLSelectElement, list:HTMLElement, direct:HTMLInputElement, selected:Choice|undefined, empty:string,
 *   manageFolder?:(id:number,path:string,anchor:HTMLElement,filter:()=>void)=>void,
 *   choose:(axis:string,choice:Choice,label:string,action:Action)=>void}} Tree */

/** A row's name away from its branch. A row for photos tagged only at its parent's level reads the
 * same under every parent, so it carries the parent's name.
 * @param {Data} r @returns {string} */
export function rowName(r) {
  return r.op === 'only' ? r.context + ' · ' + r.label : r.label;
}

/** Which folders a choice includes and excludes, and which rows sit inside an included folder.
 * @param {Choice|undefined} selected @param {Data[]} rows */
function folderState(selected,rows) {
  const ids = new Set(selected ? Array.isArray(selected.id) ? selected.id : [selected.id] : []);
  const excluded = new Set(selected?.exclude || []);
  const parents = new Map(rows.map(r => [r.id,r.tree_parent]));
  /** @param {any} id */
  const inside = id => {
    let parent = parents.get(id);
    for (let i=0; parent != null && i<100; i++) {
      if (ids.has(parent)) return true;
      parent = parents.get(parent);
    }
    return false;
  };
  return {ids,excluded,inside};
}

/** The name, state and exclude control of one folder row.
 * @param {Tree} tree @param {Data} r @param {HTMLButtonElement} pick @param {HTMLElement} row
 * @param {ReturnType<typeof folderState>} state @param {Choice} choice */
function folderRow({axis,mode,direct,choose,manageFolder},r,pick,row,state,choice) {
  const off = state.excluded.has(r.id);
  if (manageFolder) {
    const status = r.activity?.status || r.staged;
    if (status) pick.append(node('small',status));
    if (r.activity?.destination) {
      const transfer = button('NAS…', () => {
        window.dispatchEvent(new CustomEvent('vireo:show-pending-archive',{detail:{folderId:r.id}}));
      });
      transfer.dataset.row = 'transfer-' + r.id;
      transfer.title = ['NAS transfer options', r.label, status, r.activity.destination].join(' · ');
      transfer.setAttribute('aria-label',transfer.title);
      row.append(transfer);
    }
    function manage() {
      manageFolder?.(Number(r.id),r.context,more,()=>choose(axis,choice,r.label,'open'));
    }
    pick.addEventListener('contextmenu',event=>{ event.preventDefault(); manage(); });
    const more = button('…',manage,'lv-folder-actions');
    more.dataset.row = 'manage-' + r.id;
    more.title = 'Manage folder · ' + r.context;
    more.setAttribute('aria-label','Manage folder ' + r.label);
    row.append(more);
  }
  // Tree and List show the name. The path is the tooltip, and Full paths prints it.
  if (mode.value === 'full') pick.append(node('small',r.context));
  else pick.title = r.context;
  pick.setAttribute('aria-pressed',String(state.ids.has(r.id)));
  if (off) {
    row.classList.add('lv-excluded');
    pick.append(node('small','Excluded'));
  }
  if (!off && (direct.checked || !state.inside(r.id))) return;
  const omit = button('⊘',() => choose(axis,choice,r.label,'exclude'),'lv-omit');
  omit.dataset.row = 'omit-' + r.id;
  omit.setAttribute('aria-label','Exclude ' + r.label);
  omit.setAttribute('aria-pressed',String(off));
  omit.title = off ? 'Stop excluding this subfolder' : 'Exclude this subfolder';
  row.append(omit);
}

/** @param {Tree} tree */
export function drawRows(tree,limit=250) {
  const {axis,rows,opened,keyName,find,mode,list,direct,selected,choose} = tree;
  const term = find.value.toLocaleLowerCase().trim();
  const nested = mode.value !== 'list' && !term;
  const parents = new Set(rows.map(r=>r.parent));
  const compact = nested && axis === 'folders' && mode.value === 'tree';
  const visible = new Map(/** @type {[any, Data[]][]} */ ([]));
  const state = axis === 'folders' ? folderState(selected,rows) : null;
  const focus = document.activeElement;
  const id = focus instanceof HTMLElement && list.contains(focus) ? focus.dataset.row : null;
  const top = list.scrollTop;
  list.replaceChildren();
  for (const r of rows) {
    if (nested && (!r.visible || compact && r.redundant)) continue;
    if (!nested && !term && axis === 'folders' && !r.direct) continue;
    if (!nested && !term && axis !== 'places' && parents.has(r.id)) continue;
    if (term && ![r.id,r.label,r.scientific,r.context,...(r.aliases || [])].some(
      word => String(word || '').toLocaleLowerCase().includes(term))) continue;
    const parent = nested ? (compact ? r.compactParent : r.tree_parent) : null;
    const group = visible.get(parent) || [];
    group.push(r);
    visible.set(parent, group);
  }
  // A compact row can start with a skipped parent's name instead of its own.
  if (compact) {
    for (const group of visible.values()) group.sort((a,b) => a.compactLabel.localeCompare(b.compactLabel));
  }
  list.classList.toggle('lv-tree', visible.size > 1);
  let remaining = 0;
  /** @param {Data} r @param {number} depth */
  function draw(r, depth) {
    if (list.childElementCount >= limit) {remaining++; return;}
    const row = node('div', '', 'lv-row');
    row.style.setProperty('--depth', String(Math.min(5,depth)));
    const key = String(r.id);
    const children = visible.get(r.id);
    const open = opened.has(key);
    if (children) {
      const toggle = button(open ? '▾' : '▸', () => {
        if (open) opened.delete(key);
        else opened.add(key);
        localStorage.setItem(keyName,JSON.stringify([...opened].slice(-150)));
        drawRows(tree,limit);
      });
      toggle.dataset.row = 'expand-' + key;
      toggle.setAttribute('aria-label', (open ? 'Collapse ' : 'Expand ') + r.label);
      toggle.setAttribute('aria-expanded', String(open));
      row.append(toggle);
    }
    const value = r.op === 'only' ? key.replace(/:only$/, '') : r.id;
    const choice = {id:value, op:state && direct.checked ? 'exact' : r.op};
    const label = rowName(r);
    const shown = compact && r.compactLabel || r.treeLabel || r.label;
    const pick = node('button', shown, 'lv-grow');
    if (r.treeLabel) pick.classList.add('lv-all-taxa');
    pick.type = 'button';
    // Command-click (Ctrl-click on Windows and Linux) adds a folder or a day to the combined set or
    // removes it. Shift-click chooses a run of days.
    const sets = !!state || axis === 'dates' && r.op === 'under';
    pick.addEventListener('click', event => Promise.resolve().then(() =>
      choose(axis,choice,label,!sets ? 'open' : event.shiftKey && !state ? 'extend' :
        event.metaKey || event.ctrlKey ? 'toggle' : 'open')).catch(failure));
    pick.dataset.row = key;
    const count = state && direct.checked ? r.direct : r.count;
    row.append(pick);
    if (state) folderRow(tree,r,pick,row,state,choice);
    else {
      const detail = r.context || r.scientific;
      if (detail && detail !== shown) pick.append(node('small', detail));
      pick.setAttribute('aria-pressed', String(selected?.id === value && selected?.op === r.op ||
        axis === 'dates' && hasDay(selected, String(value))));
    }
    const spoken = state ? [mode.value === 'full' && r.context, r.activity?.status || r.staged,
      r.activity?.destination, state.excluded.has(r.id) && 'Excluded'] : [r.context];
    if (axis === 'dates') {
      markAudit(pick,r.label,count,{audited:r.audited,last_audit:r.last_audit});
      row.title = pick.title;
    } else pick.setAttribute('aria-label',[shown,...spoken,Number(count).toLocaleString() + ' photos'].filter(Boolean).join(' · '));
    row.append(node('small', Number(count).toLocaleString()));
    list.append(row);
    if (children && open) for (const child of children) draw(child, depth+1);
  }
  for (const row of visible.get(null) || []) draw(row, 0);
  if (remaining) list.append(button('Show more…', () => {
    drawRows(tree,limit+250);
    const next = list.children[limit]?.querySelector('.lv-grow');
    if (next instanceof HTMLElement) next.focus();
  }));
  if (!list.childElementCount) list.textContent = term ? 'No matches' : tree.empty;
  list.scrollTop = top;
  if (id) /** @type {HTMLButtonElement|null} */ (list.querySelector('button[data-row="' + CSS.escape(id) + '"]'))?.focus({preventScroll:true});
}

/** The list is inert while its rows refresh. WebKit can leave a clicked button
 * unfocused, so remember the row the user chose. Respect any intervening focus change.
 * @param {HTMLElement} list @param {Choice} choice @param {Action} action */
export function holdFocus(list,choice,action) {
  const id = (action === 'exclude' ? 'omit-' : '') + choice.id;
  return () => {
    if (document.activeElement !== document.body) return;
    /** @type {HTMLButtonElement|null} */ (list.querySelector('button[data-row="' + CSS.escape(id) + '"]'))?.focus({preventScroll:true});
  };
}

/** @param {KeyboardEvent} event */
export function moveFocus(event) {
  const target = event.target;
  const list = event.currentTarget;
  if (!(target instanceof HTMLButtonElement) || !(list instanceof HTMLElement)) return;
  const row = target.parentElement;
  if (!row) return;
  // The keyboard form of Command-click and Shift-click. A browser may leave the modifier off the click
  // it makes for Enter.
  if (event.key === 'Enter' && (event.metaKey || event.ctrlKey || event.shiftKey) && target.classList.contains('lv-grow')) {
    event.preventDefault();
    target.dispatchEvent(new MouseEvent('click',{metaKey:event.metaKey,ctrlKey:event.ctrlKey,shiftKey:event.shiftKey}));
    return;
  }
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

// Check storage independently from the folder counts. A slow or unavailable
// drive must not block opening, filtering or excluding a folder.
/** @param {AbortSignal} signal */
export async function folderActivity(signal) {
  const [local, pending] = await Promise.all([
    request('catalog/local-folders',undefined,signal).catch(()=>null),
    request('import/pending-archives',undefined,signal).catch(()=>null),
  ]);
  const activity = new Map();
  const jobs = new Map();
  for (const job of local?.jobs || []) {
    for (const id of job.folder_ids || []) jobs.set(Number(id),job.type);
  }
  const stages = new Map([
    ['work-locally-folder-stage','Copying locally'],
    ['work-locally-folder-sync','Syncing local changes'],
    ['work-locally-folder-discard','Removing local copy'],
  ]);
  for (const item of local?.folders || []) {
    const root = Number(item.root_folder_id);
    const id = Number(item.requested_folder_id || root);
    const stage = stages.get(jobs.get(root) || jobs.get(id));
    if (stage) activity.set(id,{status:stage});
    else if (item.state === 'recovery' || item.changes_error) activity.set(id,{status:'Local copy needs attention'});
    else if (item.state === 'staging') activity.set(id,{status:'Copying locally'});
    else if (item.state !== 'remote') activity.set(id,{status:'Working locally'});
  }
  for (const item of pending?.items || []) {
    const status = item.error || item.source_available === false ? 'Transfer needs attention' :
      item.state === 'sending' ? 'Sending to NAS' : 'Waiting for NAS transfer';
    for (const id of item.folder_ids || []) activity.set(Number(id),{status,destination:item.destination});
  }
  return activity;
}

/** @param {Data[]} items @returns {Data[]} */
export function folders(items) {
  const children = new Map();
  for (const row of items) children.set(row.parent_id,(children.get(row.parent_id) || 0)+1);
  const byId = new Map(items.map(row=>[row.id,row]));
  const redundant = (/** @type {Data} */ row) => children.get(row.id) === 1 && !row.total;
  const name = (/** @type {Data} */ row) => row.name || row.path.split('/').pop();
  return items.map(f=>{
    let parent = byId.get(f.parent_id);
    // Tree leaves out a parent that only wraps one subfolder. The row that takes its place carries
    // its name, so Brazil/2026 does not read as a bare "2026" beside the other top folders.
    const skipped = [];
    for (let i=0; parent && i<100 && redundant(parent); i++) {
      skipped.unshift(name(parent));
      parent = byId.get(parent.parent_id);
    }
    const status = f.status === 'missing' ? ' · Offline' : f.status === 'partial' ? ' · Partial' : '';
    return {id:f.id,label:name(f) + status, compactLabel:[...skipped,name(f)].join('/') + status, context:f.path,
      staged:f.is_staged ? 'Staged' : '',direct:f.total,count:f.subtree,tree_parent:f.parent_id,compactParent:parent?.id ?? null,
      visible:true,op:'under',redundant:redundant(f)};
  });
}
