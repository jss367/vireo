// Shared, window-local photo viewer. Each request carries its complete source.
import {request} from './shared.js';
/** @typedef {Record<string, any>} Data */
/** @typedef {{id: string|number, op: string}} Choice */
/** @typedef {{version: number, catalog:string, source:Data, rules?:Data|Data[], visual?:Data, choices:Record<string, Choice>}} View */
/** @typedef {{view:View, saved_id?:number,revision?:number,collection_id?:number,workspace?:number}} Scope */
const tools = new Map(Object.entries({browse:'Browse', highlights:'Highlights', map:'Map',
  dashboard:'Dashboard', keywords:'Keywords', 'life-list':'Life List', cull:'Cull', review:'Review',
  process:'Process', export:'Export', compare:'Compare workspaces'}));
const axes = ['species', 'dates', 'places', 'folders', 'cameras', 'lenses', 'imports', 'trips'];
const url = new URL(location.href);
const query = url.searchParams;
let tool = query.get('tool') || 'browse';
if (!tools.has(tool)) tool = 'browse';
let generation = 0;
let dialogGeneration = 0;
let page = 1;
let ready = false;
let savedCopy = '';
let pendingSave = query.has('save');
let cancel = new AbortController();
const size = 80;
const selected = new Set(/** @type {number[]} */ ([]));
/** @type {Data} */ let catalog;
/** @type {Data} */ let result;
/** @type {Scope} */ let scope;
/** @type {Map<string, string>} */ const labels = new Map();
/** @type {Map<string, () => void>} */ const reloadAxes = new Map();
/** @param {string} id */
function el(id) { return /** @type {HTMLElement} */ (document.getElementById(id)); }
/** @param {string} id */
function input(id) { return /** @type {HTMLInputElement} */ (el(id)); }
/** @template {keyof HTMLElementTagNameMap} T @param {T} tag @param {string} [text] */
function node(tag, text = '', cls = '') {
  const n = document.createElement(tag);
  n.textContent = text;
  if (cls) n.className = cls;
  return n;
}
/** @param {string} text @param {() => unknown} run */
function button(text, run, cls = '') {
  const b = node('button', text, cls);
  b.type = 'button';
  b.addEventListener('click', () => Promise.resolve().then(run).catch(failure));
  return b;
}
/** @param {string} name @param {string[][]} options */
function select(name, options) {
  const field = node('select');
  field.setAttribute('aria-label', name);
  for (const [key, label] of options) field.add(new Option(label, key));
  return field;
}
/** @param {string} placeholder @param {string} [value] */
function entry(placeholder, value = '') {
  const field = node('input');
  field.placeholder = placeholder;
  field.setAttribute('aria-label', placeholder);
  field.value = value;
  return field;
}
const dialog = /** @type {HTMLDialogElement} */ (el('viewDialog'));
const modal = el('dialogBody');
const results = el('viewResults');
const errorBox = el('viewError');
const source = /** @type {HTMLSelectElement} */ (el('viewSource'));
/** @param {unknown} error */
function failure(error) {
  if (error instanceof Error && error.name === 'AbortError') return;
  const box = dialog.open ? el('dialogError') : errorBox;
  box.hidden = false;
  box.textContent = error instanceof Error ? error.message : String(error);
}
/** @param {string} title */
function panel(title) {
  modal.replaceChildren(node('h2', title));
  el('dialogError').replaceChildren();
  if (!dialog.open) dialog.showModal();
  return ++dialogGeneration;
}
dialog.addEventListener('close', () => { dialogGeneration++; });
el('closeViewDialog').addEventListener('click', () => dialog.close());
function workspace() {
  sessionStorage.removeItem('vireo.library.active');
  location.assign('/browse');
}
el('leaveLibrary').addEventListener('click', workspace);
function sessionKey() { return 'vireo.library.' + catalog.catalog; }
/** @param {number} [workspaceId] @returns {View} */
function fresh(workspaceId) {
  return {version:1, catalog:catalog.catalog, source:workspaceId ?
    {kind:'workspace', id:workspaceId} : {kind:'library'}, choices:{}};
}
/** @param {Data} old */
function transfer(old) {
  const view = fresh(old.workspace_id);
  const base = old.base;
  if (base.rules) view.rules = base.rules;
  if (base.visual) view.visual = base.visual;
  if (base.folder_id) view.choices.folders = {id:base.folder_id, op:old.direct ? 'exact' : 'under'};
  if (base.year) view.choices.dates = {id:base.year, op:'under'};
  for (const axis of axes.slice(0,3)) {
    const item = old[axis === 'species' ? 'choice' : axis];
    if (item) view.choices[axis] = {id:item.op === 'only' ? item.id.replace(/:only$/, '') : item.id, op:item.op};
  }
  scope = {view};
  if (base.collection_id) Object.assign(scope, {collection_id:base.collection_id, workspace:old.workspace_id});
}
function remember(push = false) {
  const state = {scope, tool, page, savedCopy, catalog:catalog.catalog, labels:[...labels.entries()]};
  const addr = new URL('/library', location.href);
  if (scope.saved_id) {
    addr.searchParams.set('view', String(scope.saved_id));
    addr.searchParams.set('catalog', catalog.catalog);
  }
  if (tool !== 'browse') addr.searchParams.set('tool', tool);
  if (push) history.pushState(state, '', addr);
  else history.replaceState(state, '', addr);
  sessionStorage.setItem(sessionKey(), JSON.stringify(state));
  sessionStorage.setItem('vireo.library.active', catalog.catalog);
}
/** @param {Data} state */
function restore(state) {
  if (state.catalog !== catalog.catalog) throw new Error('Catalog changed. Choose a source.');
  scope = state.scope;
  savedCopy = state.savedCopy || '';
  tool = state.tool;
  page = state.page || 1;
  labels.clear();
  for (const [k,v] of state.labels || []) labels.set(k,v);
}
/** @param {number} id */
async function openSaved(id, push = true) {
  const seq = ++generation;
  ready = false;
  cancel.abort();
  el('actionMenu').inert = el('saveView').inert = el('viewAxes').inert = true;
  for (const key of ['coverage','toolSummary','viewPager','refinements','viewTools']) el(key).replaceChildren();
  selected.clear();
  dialog.close();
  results.replaceChildren();
  el('viewName').textContent = 'Opening view…';
  try {
    const data = await request('library/resolve', {saved_id:id, preview:true, catalog:catalog.catalog});
    if (generation !== seq) return;
    labels.clear();
    scope = {saved_id:id, revision:data.saved.revision, view:{...data.view, catalog:catalog.catalog, choices:data.view.choices || {}}};
    savedCopy = JSON.stringify(scope.view);
    change(push);
  } catch (e) {
    if (generation !== seq) return;
    el('viewName').textContent = 'View unavailable';
    failure(e);
    errorBox.append(button('Refresh', () => openSaved(id)), button('Entire library', () => reset()));
  }
}
function reset(id = 0) {
  scope = {view:fresh(id)};
  labels.clear();
  change();
}
source.addEventListener('change', () => reset(Number(source.value)));
function change(push = true) {
  page = 1;
  selected.clear();
  remember(push);
  load();
}
function toolbar() {
  const bar = el('viewTools');
  bar.replaceChildren();
  for (const [id, text] of tools) {
    const b = button(text, () => {
      if (tool !== id) { tool = id; change(); }
    });
    b.setAttribute('aria-pressed', String(tool === id));
    bar.append(b);
  }
  const grid = ['browse','cull','review','process','export'].includes(tool);
  for (const id of ['viewGroup','viewSort','stackLabel']) el(id).hidden = !grid;
  source.value = String(scope.view.source.id || 0);
  chips();
}
/** @param {string} axis @param {Choice|null} choice */
function choose(axis, choice, label = '') {
  if (choice) scope.view.choices[axis] = choice;
  else delete scope.view.choices[axis];
  labels.set(axis, label);
  change();
}
function chips() {
  const bar = el('refinements');
  bar.replaceChildren();
  for (const [axis, choice] of Object.entries(scope.view.choices)) {
    const title = labels.get(axis) || String(choice.id);
    bar.append(button(axis + ' · ' + title + ' ×', () => choose(axis, null)));
  }
  if (scope.view.rules) bar.append(button('Filters ×', () => { delete scope.view.rules; change(); }));
  if (scope.view.visual) bar.append(button('Visual · ' + scope.view.visual.prompt + ' ×', () => {
    delete scope.view.visual; change();
  }));
  if (scope.saved_id && savedCopy !== JSON.stringify(scope.view)) {
    const id = scope.saved_id;
    bar.append(button('Reset saved view', () => openSaved(id)));
  }
  if (bar.childElementCount || scope.saved_id) bar.append(button('All photos in source', () => reset(scope.view.source.id)));
}
el('viewSearch').addEventListener('submit', event => {
  event.preventDefault();
  if (!ready) return;
  const value = input('findPhotos').value.trim();
  if (!value) return;
  if (input('matchMode').value === 'visual') scope.view.visual = {prompt:value, strength:'balanced'};
  else refine({field:'metadata', op:'contains', value});
  input('findPhotos').value = '';
  change();
});
/** @param {Data} rule */
function refine(rule) {
  const base = scope.view.rules;
  scope.view.rules = [...(Array.isArray(base) ? base : base ? [base] : []), rule];
}
for (const key of ['viewSort','viewGroup','viewStacks']) {
  const field = input(key);
  const saved = localStorage.getItem('vireo.library.' + key);
  if (key === 'viewStacks') field.checked = saved === 'true';
  else if (saved) field.value = saved;
  field.addEventListener('change', () => {
    localStorage.setItem('vireo.library.' + key, key === 'viewStacks' ? String(field.checked) : field.value);
    page = 1;
    remember();
    load();
  });
}


/** @param {string} axis @param {Data[]} rows @param {Set<string>} opened @param {string} keyName
 * @param {HTMLInputElement} find @param {HTMLSelectElement} mode @param {HTMLElement} list @param {HTMLInputElement} direct */
function drawRows(axis,rows,opened,keyName,find,mode,list,direct) {
  const term = find.value.toLocaleLowerCase().trim();
  const tree = mode.value === 'tree' && !term;
  const selected = scope.view.choices[axis];
  const visible = new Map(/** @type {[any, Data[]][]} */ ([]));
  const focus = document.activeElement;
  const id = focus instanceof HTMLElement && list.contains(focus) ? focus.dataset.row : null;
  const top = list.scrollTop;
  list.replaceChildren();
  for (const r of rows) {
    if (tree && !r.visible) continue;
    if (!tree && !term && axis !== 'places' && r.leaves > 1) continue;
    if (term && ![r.id,r.label,r.scientific,r.context,...(r.aliases || [])].some(
      word => String(word || '').toLocaleLowerCase().includes(term))) continue;
    const parent = tree ? r.tree_parent : null;
    const group = visible.get(parent) || [];
    group.push(r);
    visible.set(parent, group);
  }
  /** @param {Data} r @param {number} depth */
  function draw(r, depth) {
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
        drawRows(axis,rows,opened,keyName,find,mode,list,direct);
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
    pick.setAttribute('aria-pressed', String(selected?.id === value && (axis === 'folders' || selected?.op === r.op)));
    const count = axis === 'folders' && direct.checked ? r.direct : r.count;
    pick.setAttribute('aria-label',[r.label,r.context,count + ' photos'].filter(Boolean).join(' · '));
    row.append(pick, node('small', String(count)));
    list.append(row);
    if (children && open) for (const child of children) draw(child, depth+1);
  }
  for (const row of visible.get(null) || []) draw(row, 0);
  if (!list.childElementCount) list.textContent = 'No matches';
  list.scrollTop = top;
  if (id) /** @type {HTMLButtonElement|null} */ (list.querySelector('button[data-row="' + CSS.escape(id) + '"]'))?.focus({preventScroll:true});
}

/** @param {KeyboardEvent} event */
function moveFocus(event) {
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

/** @param {string} axis */
function section(axis) {
  const title = axis.charAt(0).toUpperCase() + axis.slice(1);
  const details = node('details');
  const tools = node('div', '', 'lv-tools');
  const find = entry('Find ' + axis);
  find.type = 'search';
  const mode = select(title + ' display', [['tree','Tree'], ['list','List']]);
  mode.hidden = ['lenses','imports','trips'].includes(axis);
  mode.value = localStorage.getItem('vireo.' + axis + '.mode') || (axis === 'cameras' ? 'list' : 'tree');
  if (!mode.value) mode.value = 'tree';
  const list = node('div', '', 'lv-list');
  const direct = node('input');
  direct.type = 'checkbox';
  const folderLabel = node('label');
  folderLabel.append(direct, ' In this folder only');
  tools.append(find, mode);
  if (axis === 'folders') tools.append(folderLabel);
  details.append(node('summary', title), tools, list);
  el('viewAxes').append(details);
  /** @type {Data[]} */ let rows = [];
  let seq = 0;
  let last = '';
  let opened = new Set(/** @type {string[]} */ ([]));
  const expandKey = () => sessionKey() + '.' + (scope.view.source.id || 'all') + '.' + axis;
  list.addEventListener('keydown',moveFocus);
  const render = () => drawRows(axis,rows,opened,expandKey(),find,mode,list,direct);
  const refresh = async () => {
    const choice = scope.view.choices[axis];
    if (!details.open && !choice) return;
    const mine = ++seq;
    const gen = generation;
    list.textContent = 'Loading…';
    try {
      const data = await request('library/navigation', {...scope,section:axis}, cancel.signal);
      if (gen !== generation || mine !== seq) return;
      if (axis === 'folders') {
        direct.checked = choice?.op === 'exact';
        rows = data.folders.map(/** @param {Data} f */ f => ({
          id:f.id,label:(f.name || f.path.split('/').pop()) + (f.status === 'missing' ? ' · Offline' : ''),
          context:f.path, direct:f.total, count:f.subtree, tree_parent:f.parent_id, visible:true, op:'under',
        }));
      } else rows = data.nodes;
      const byId = new Map(rows.map(r => [r.id, r]));
      for (const row of rows) {
        if (row.op === 'only') row.context = byId.get(row.parent)?.label || row.context;
        if (!byId.has(row.tree_parent)) row.tree_parent = null;
      }
      if (!['imports','trips'].includes(axis)) rows.sort((a,b) => axis === 'dates' ? b.id.localeCompare(a.id) : a.label.localeCompare(b.label));
      if (last !== expandKey()) {
        last = expandKey();
        opened = new Set(JSON.parse(localStorage.getItem(last) || '[]'));
      }
      const current = choice && byId.get(choice.op === 'only' ? choice.id + ':only' : choice.id);
      if (current) {
        const path = [current.label];
        let parent = byId.get(current.parent || current.tree_parent);
        for (let i=0; parent && i<32; i++) {
          path.unshift(parent.label);
          opened.add(String(parent.id));
          parent = byId.get(parent.parent || parent.tree_parent);
        }
        labels.set(axis, path.join(' › '));
        chips();
      }
      render();
    } catch (error) {
      if (gen === generation && mine === seq) list.replaceChildren(node('p',String(error)),button('Retry',refresh));
    }
  };
  reloadAxes.set(axis,refresh);
  details.addEventListener('toggle', () => { if (ready && details.open) refresh(); });
  find.addEventListener('input', render);
  direct.addEventListener('change', () => {
    const choice = scope.view.choices.folders;
    if (choice) choose(axis,{id:choice.id,op:direct.checked ? 'exact' : 'under'},labels.get(axis));
    else render();
  });
  mode.addEventListener('change', () => { localStorage.setItem('vireo.' + axis + '.mode', mode.value); render(); });
  details.open = axis === 'species';
}

el('findViews').addEventListener('input',savedRows);
function savedRows() {
  const box = el('savedViews');
  box.replaceChildren();
  const query = input('findViews').value.toLocaleLowerCase().trim();
  const groups = new Map();
  for (const row of catalog.saved) {
    const origin = row.workspace ? catalog.workspaces.find(/** @param {Data} w */ w => w.id === row.workspace)?.name ||
      'Missing workspace' : 'Entire library';
    const key = row.deleted ? 'Deleted' : row.pin_order ? 'Pinned' : row.group_name || 'Saved';
    if (query && ![row.name,key,origin].some(s=>s.toLocaleLowerCase().includes(query))) continue;
    if (!groups.has(key)) {
      const group = node('details');
      group.append(node('summary',key));
      group.open = !row.deleted || !!query;
      box.append(group);
      groups.set(key,group);
    }
    const div = node('div', '', 'lv-row');
    const open = button((row.pin_order ? '★ ' : '') + row.name, () => openSaved(row.id), 'lv-grow');
    open.disabled = !!row.deleted;
    open.append(node('small',origin + (row.snapshot ? ' · Snapshot' : ' · Live')));
    const menu = button(row.deleted ? 'Restore' : '•••', () => row.deleted ? edit('restore',row) : manage(row));
    menu.setAttribute('aria-label', (row.deleted ? 'Restore ' : 'Manage ') + row.name);
    div.append(open,menu);
    groups.get(key).append(div);
  }
  if (!box.childElementCount) box.textContent = 'Save a live view to revisit it here.';
}
async function catalogInfo() {
  const data = await request('library/views');
  if (catalog && data.catalog !== catalog.catalog) throw new Error('Catalog changed. Reopen the library.');
  catalog = data;
  source.replaceChildren(new Option('Entire library','0'));
  for (const w of catalog.workspaces) source.add(new Option('Workspace · ' + w.name,String(w.id)));
  savedRows();
}
/** @param {string} action @param {Data|null} row */
async function edit(action,row,name='') {
  const target = row ? {saved_id:row.id,revision:row.revision} : scope;
  const saved = await request('library/views',{...target,action,name,catalog:catalog.catalog});
  dialog.close();
  await catalogInfo();
  if (action !== 'delete') return openSaved(saved.id);
  if (scope.saved_id === saved.id) await openSaved(saved.id,false);
  else source.value = String(scope.view.source.id || 0);
}
/** @param {Data} row */
function manage(row) {
  panel(row.name);
  const text = entry('View name',row.name);
  const actions = node('div','','lv-tools');
  actions.append(button('Rename', () => edit('rename',row,text.value)),
    button(row.pin_order ? 'Unpin' : 'Pin', () => edit('pin',row)),
    button('Duplicate', () => edit('duplicate',row,text.value + ' copy')),
    button('Delete', () => edit('delete',row)));
  const group = entry('Group name',row.group_name || '');
  modal.append(text,actions,group,button('Move to group',()=>edit('group',row,group.value.trim())),
    node('p','Clear the group name to ungroup. Deleted views can be restored in the sidebar.'));
}
function saveView() {
  if (!ready) return;
  panel('Save view');
  const text = entry('View name', result.saved?.name || '');
  const actions = node('div','','lv-tools');
  if (!result.saved?.snapshot) actions.append(button('Save new live view', () => edit('create',null,text.value),'lv-primary'));
  actions.append(button('Save snapshot', () => edit('snapshot',null,text.value)));
  if (result.saved && !result.saved.snapshot) actions.append(button('Update ' + result.saved.name, () => edit('update',null)));
  modal.append(node('p',result.source + ' · ' + result.total + ' photos · ' + result.offline + ' offline'),text,
    node('p','Live views include future matches. Snapshots retain just the photos matching now.'),actions);
  text.focus();
}
el('saveView').addEventListener('click', saveView);


/** @param {number} id */
function media(id, kind='thumbnail') {
  return '/api/library/media/' + catalog.catalog + '/' + id + '/' + kind;
}
/** @param {number} id */
async function detail(id) {
  const seq = panel('Loading photo…');
  const data = await request('library/resolve', {...scope, photo_id:id});
  if (seq !== dialogGeneration) return;
  const image = node('img','','lv-large');
  image.alt = data.filename;
  image.src = media(id);
  const buttons = node('div','','lv-tools');
  const photos = result.photos || result.groups || [];
  const index = photos.findIndex(/** @param {Data} p */ p => p.id === id);
  if (index > 0) buttons.append(button('Previous', () => detail(photos[index-1].id)));
  if (index >= 0 && photos[index+1]) buttons.append(button('Next', () => detail(photos[index+1].id)));
  if (data.status !== 'missing') buttons.append(button('Full resolution', () => {
    image.addEventListener('error', () => { image.src = media(id); failure(new Error('Original unavailable')); }, {once:true});
    image.src = media(id,'original');
  }));
  const current = photos[index];
  for (const member of current?.members || []) buttons.append(button('#' + member, () => detail(member)));
  modal.replaceChildren(node('h2',data.filename), image, buttons,
    node('p',[data.status === 'missing' ? 'Offline' : '', data.timestamp,data.camera_model,data.lens].filter(Boolean).join(' · ')),
    node('p','Folder · ' + data.path), node('p','Tags · ' + (data.tags.map(/** @param {Data} t */ t=>t.name).join(', ') || 'None')));
  if (data.status !== 'missing') {
    const versions = select('Version', [['','Current edit'], ...data.versions.map(/** @param {Data} v */ v=>[v.id,v.name])]);
    modal.append(versions, button('Export this photo…', () => previewAction('export',[id],versions.value)));
  }
}
/** @param {Data} row */
function card(row) {
  const div = node('article','','lv-card');
  const open = button('', () => detail(row.id));
  const img = node('img');
  img.loading = 'lazy';
  img.alt = row.filename || row.label;
  img.src = media(row.id);
  img.addEventListener('error', () => { img.alt = 'No cached preview'; }, {once:true});
  const info = [row.folder_status === 'missing' ? 'Offline' : '', row.total ? row.total + ' photos' : '',
    row.timestamp?.slice(0,10) || row.last_seen?.slice(0,10), row.rating ? '★ ' + row.rating : '',
    row.members?.length > 1 ? row.members.length + ' in stack' : ''].filter(Boolean);
  open.append(img,node('strong',row.filename || row.label),node('small',info.join(' · ')));
  div.append(open);
  if (row.identity) {
    div.append(button('View photos', () => {
      if (tool === 'keywords') refine({field:'keyword_identity', op:'equals', value:row.identity});
      else refine({field:'species_branch',op:'exact',value:row.identity,workspace_id:scope.view.source.id || null});
      tool='browse';
      change();
    }));
  } else {
    const tick = node('input');
    tick.type = 'checkbox';
    tick.setAttribute('aria-label','Select ' + row.filename);
    const ids = row.members?.length ? row.members : [row.id];
    tick.checked = ids.every(/** @param {number} id */ id => selected.has(id));
    tick.addEventListener('change', () => {
      for (const id of ids) {
        if (tick.checked) selected.add(id);
        else selected.delete(id);
      }
      actionLabel();
    });
    div.append(tick);
  }
  return div;
}
function actionLabel() {
  el('actionMenu').textContent = selected.size ? 'Actions · ' + selected.size + ' selected' : 'Actions…';
}
/** @param {string[]} headings @param {(string|number|HTMLElement)[][]} rows */
function table(headings,rows) {
  const t = node('table');
  const header = t.createTHead().insertRow();
  for (const name of headings) header.append(node('th',name));
  const tbody = t.createTBody();
  for (const values of rows) {
    const line = tbody.insertRow();
    for (const value of values) line.insertCell().append(value instanceof HTMLElement ? value : String(value));
  }
  results.append(t);
}
async function mapView() {
  const {points,located,limit} = result;
  el('toolSummary').textContent = located + ' with coordinates · ' + points.length + ' shown · limit ' + limit;
  if (!located) return;
  const map = node('div','','lv-map');
  const fallback = node('div');
  for (const point of points) fallback.append(button(point.filename + ' · ' + point.lat + ', ' + point.lng,()=>detail(point.id)));
  results.append(map,fallback);
  const gen = generation;
  try {
    if (!document.getElementById('library-map-styles')) {
      const css = node('link');
      css.id = 'library-map-styles';
      css.rel = 'stylesheet';
      css.href = 'https://unpkg.com/leaflet@1.9.4/dist/leaflet.css';
      document.head.append(css);
    }
    for (const path of ['leaflet@1.9.4/dist/leaflet','leaflet.markercluster@1.5.3/dist/leaflet.markercluster']) {
      if (document.getElementById(path)) continue;
      await new Promise((resolve,reject) => {
        const js = node('script');
        js.id = path;
        js.src = 'https://unpkg.com/' + path + '.js';
        js.addEventListener('load', resolve);
        js.addEventListener('error', () => { js.remove(); reject(new Error('Map offline')); }, {once:true});
        document.head.append(js);
      });
    }
    if (gen !== generation) return;
    const L = /** @type {any} */ (window).L;
    const layer = L.map(map);
    L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',{attribution:'© OpenStreetMap contributors'}).addTo(layer);
    const group = L.markerClusterGroup({iconCreateFunction:/** @param {any} cluster */ cluster =>
      L.divIcon({className:'lv-cluster',html:String(cluster.getChildCount()),iconSize:[32,32]})});
    for (const p of points) group.addLayer(L.marker([p.lat,p.lng]).on('click',()=>detail(p.id).catch(failure)));
    layer.addLayer(group);
    layer.fitBounds(group.getBounds(),{maxZoom:12});
    fallback.hidden = true;
  } catch { map.replaceWith(node('p','The map is unavailable. Photos with coordinates are listed below.')); }
}
/** @param {Data} row */
async function compareWorkspace(row) {
  const seq = panel('Compare with ' + row.name);
  const response = await request('library/resolve',{...scope,tool:'compare',against:row.id});
  if (seq !== dialogGeneration) return;
  modal.append(node('p','The current view is the proposed rule. Your workspace will stay unchanged.'));
  for (const [key,title] of Object.entries({unchanged:'In both',added:'Newly included',excluded:'Left out',undated:'Unknown date in either set'})) {
    const examples = response.examples.filter(/** @param {Data} e */ e => e.category === key);
    modal.append(node('h3',title + ' · ' + (examples[0]?.total || 0)));
    const strip = node('div','','lv-tools');
    for (const photo of examples) {
      const img = node('img','','lv-example');
      img.alt = img.title = photo.filename;
      img.src = media(photo.id);
      strip.append(img);
    }
    modal.append(strip);
  }
  modal.append(button('Save separate view…',saveView,'lv-primary'));
}
function render() {
  const total = result.card_total ?? result.total;
  const pages = Math.ceil(total/size);
  const status = el('toolSummary');
  results.replaceChildren();
  results.className = '';
  status.replaceChildren();
  const pager = el('viewPager');
  pager.replaceChildren();
  actionLabel();
  if (tool === 'dashboard') {
    table(['Capture year','Photos','Available','Picks','4+ stars','Place tag','Identified'],result.years.map(
      /** @param {Data} r */ r => [r.year === 'Unknown' ? r.year : button(r.year, () => {
        refine({field:'capture_period',op:'under',value:r.year,workspace_id:scope.view.source.id || null});
        tool='browse'; change();
      }),r.total,r.available,r.picks,r.rated,r.places,r.identified]));
    return;
  }
  if (tool === 'compare') {
    status.textContent = 'Choose a workspace to compare sample photos. No membership changes will be made.';
    table(['Workspace','In both','Newly included','Left out','Workspace total'],result.workspaces.map(
      /** @param {Data} w */ w => [button(w.name,()=>compareWorkspace(w)),w.matches,result.total-w.matches,w.size-w.matches,w.size]));
    return;
  }
  if (tool === 'map') return mapView();
  if (tool === 'highlights') status.textContent = total + ' confirmed tag groups · highest rating, then quality within this view';
  if (tool === 'keywords') status.textContent = total + ' tags used in this view';
  if (tool === 'life-list') status.textContent = total + ' species confirmed at species rank in this view';
  if (tool === 'cull' || tool === 'review') {
    status.append(node('p','Select frames here, then open a fixed collection in your workspace for decisions. Existing review runs stay unchanged.'),
      button('Prepare collection…',()=>previewAction('collection')));
  }
  if (tool === 'process' || tool === 'export') status.append(button(
    (tool === 'process' ? 'Preview process' : 'Preview export') + '…',()=>previewAction(tool),'lv-primary'));
  results.className = 'lv-grid';
  let group = '';
  for (const p of result.photos || result.groups || []) {
    if (p.browse_group && p.browse_group !== group) {
      group = p.browse_group;
      results.append(node('h3',group));
    }
    results.append(card(p));
  }
  if (!results.childElementCount) results.append(node('p','No matching photos in this view.'));
  if (pages > 1) {
    const jump = (/** @type {number} */ next) => {
      page = next; remember(); load();
      el('library').querySelector('main')?.scrollTo(0,0);
    };
    if (page>1) pager.append(button('Previous page',()=>jump(page-1)));
    pager.append(node('span',page + ' / ' + pages));
    if (page<pages) pager.append(button('Next page',()=>jump(page+1)));
  }
}
async function load() {
  const gen = ++generation;
  cancel.abort();
  cancel = new AbortController();
  dialog.close();
  ready = false;
  errorBox.hidden = true;
  results.inert = true;
  results.setAttribute('aria-busy','true');
  el('viewPager').replaceChildren();
  el('toolSummary').replaceChildren();
  el('coverage').textContent = 'Loading photos…';
  el('actionMenu').inert = el('saveView').inert = el('viewAxes').inert = true;
  toolbar();
  try {
    const data = await request('library/resolve', {...scope, tool, size, page,
      group:input('viewGroup').value, sort:input('viewSort').value, stacks:input('viewStacks').checked}, cancel.signal);
    if (gen !== generation) return;
    if (scope.collection_id) {
      scope = {view:data.view};
      remember();
    }
    result = data;
    el('viewName').textContent = [data.saved?.name, data.source].filter(Boolean).join(' · ');
    const index = data.coverage ? data.coverage.indexed + ' of ' + data.coverage.candidates + ' indexed'
      : data.model ? data.indexed + ' indexed' : 'Visual index unavailable';
    el('coverage').textContent = data.total + ' photos · ' + data.available + ' available · ' + data.offline + ' offline · ' + index;
    ready = true;
    render();
    for (const fn of reloadAxes.values()) fn();
    results.inert = false;
    results.setAttribute('aria-busy','false');
    el('actionMenu').inert = el('saveView').inert = el('viewAxes').inert = false;
    if (pendingSave) { pendingSave = false; saveView(); }
  } catch (error) {
    if (gen !== generation) return;
    el('coverage').textContent = 'Results unavailable · previous results may be stale';
    failure(error);
    errorBox.append(button('Retry',refresh),button('Clear view',()=>reset()));
  }
}
async function refresh() {
  await catalogInfo();
  selected.clear();
  if (scope?.saved_id) {
    const id = scope.saved_id;
    const row = catalog.saved.find(/** @param {Data} r */ r => r.id === id);
    if (!row || row.deleted || row.revision !== scope.revision) return openSaved(id,false);
  }
  await load();
}
el('refreshView').addEventListener('click', () => refresh().catch(failure));


/** @param {string} action @param {number[]} [ids] */
async function previewAction(action,ids=[...selected],version='') {
  if (!ready) return;
  const seq = panel('Review targets');
  const data = await request('library/preview',{...scope,action,
    ...(ids.length ? {selection:ids} : {}), ...(version ? {version_id:version} : {})});
  if (seq !== dialogGeneration) return;
  const job = action === 'export' || action === 'process';
  modal.append(node('p',data.count + (data.count === 1 ? ' photo · ' : ' photos · ') + data.offline + (job ? ' offline skipped' : ' offline included')));
  if (!data.count) return;
  if (data.blocked) {
    modal.append(node('p','Finish local work or pending archive changes before using this selection.'));
    return;
  }
  if (action === 'working-set') return createSet(data,action);
  for (const owner of data.owners) {
    if (owner.id === data.owner) {
      modal.append(node('p','Workspace and settings · ' + owner.name));
    } else {
      modal.append(button('Switch to ' + owner.name + ' and preview again',async () => {
        await request('workspaces/' + owner.id + '/activate',{});
        if (seq === dialogGeneration) await previewAction(action,ids,version);
      }));
    }
  }
  if (!data.owner) {
    modal.append(node('p',data.owners.length ? 'Choose a workspace that covers every target.' :
      'No workspace covers every target. You can create one with individual photo grants.'),
      button('Preview new working set…',()=>previewAction('working-set',ids)));
    return;
  }
  if (action === 'rating' || action === 'flag') {
    const options = action === 'flag' ? [['flagged','Pick'],['rejected','Reject'],['none','Clear flag']] :
      Array.from({length:6},(_,n)=>[String(n),n ? n + ' ★' : 'Clear rating']);
    const field = select(action,options);
    const submit = button('Apply ' + action,async () => {
      submit.disabled = true;
      await request('batch/' + action,{library_manifest:data.token,[action]:action === 'flag' ? field.value : Number(field.value)});
      if (seq === dialogGeneration) { selected.clear(); await load(); }
    },'lv-primary');
    modal.append(node('p','Shared photo metadata changes everywhere. Undo is recorded in this workspace.'),field,submit);
    return;
  }
  if (!job) return createSet(data,action);
  if (action === 'process') {
    const processes = await request('processes');
    if (seq !== dialogGeneration) return;
    const field = select('Process',processes.map(/** @param {Data} p */ p => [p.id,p.name]));
    if (!field.value) return modal.append(node('p','Save a process in your workspace first.'));
    return modal.append(field,button('Review plan', () => reviewJob(action,{
      library_manifest:data.token,process_id:Number(field.value)
    })));
  }
  const {presets} = await request('export/presets');
  if (seq !== dialogGeneration) return;
  const preset = select('Export preset',[...presets.map(/** @param {Data} p */ p => [p.name,p.name]),['','Default']]);
  if (presets.some(/** @param {Data} p */ p => p.name === 'Main')) preset.value = 'Main';
  const options = () => presets.find(/** @param {Data} p */ p => p.name === preset.value)?.settings || {};
  const destination = entry('Destination folder',options().destination);
  preset.addEventListener('change', () => {destination.value = options().destination || '';});
  modal.append(preset,destination,button('Check export', () => {
    if (!destination.value.trim()) throw new Error('Enter a destination folder');
    return reviewJob(action,{...options(),library_manifest:data.token,destination:destination.value.trim()});
  }));
}
/** @param {Data} data @param {string} action */
function createSet(data,action) {
  const set = action === 'working-set';
  const name = entry(set ? 'Workspace name' : 'Collection name',result.saved?.name || '');
  const submit = button(set ? 'Create workspace' : 'Create collection',async () => {
    submit.disabled = true;
    try {
      const created = await request('library/working-set',{action,token:data.token,name:name.value});
      await catalogInfo();
      source.value = String(scope.view.source.id || 0);
      if (!submit.isConnected || !dialog.open) return;
      panel('Created ' + name.value);
      if (!set && (tool === 'review' || tool === 'cull')) {
        modal.append(button('Open collection in ' + tools.get(tool),()=>{
          sessionStorage.removeItem('vireo.library.active');
          location.assign('/' + tool + '?collection_id=' + created.collection);
        },'lv-primary'));
      }
      modal.append(button(set ? 'Switch workspace and open Browse' : 'Open collection in Browse',async () => {
        if (set) await request('workspaces/' + created.workspace + '/activate',{});
        sessionStorage.removeItem('vireo.library.active');
        location.assign(set ? '/browse' : '/browse?collection_id=' + created.collection);
      }));
    } finally { submit.disabled = false; }
  },'lv-primary');
  modal.append(node('p',set ? 'Grant a new workspace access to these photos only. No folders are added. Your current workspace stays active.' :
    'Save just these photos as a fixed collection for workspace tools.'),name,submit);
}
/** @param {string} action @param {Data} body */
async function reviewJob(action,body) {
  const seq = dialogGeneration;
  const process = action === 'process';
  const plan = process ? await request('pipeline/plan',{...body,describe_run:true}) :
    await request('jobs/export/preflight',body);
  if (seq !== dialogGeneration) return;
  for (const field of modal.querySelectorAll('input,select,button')) field.setAttribute('disabled','');
  if (process) {
    body.expected_run = plan.run;
    for (const [stage,details] of Object.entries(/** @type {Record<string,Data>} */ (plan.stages))) {
      modal.append(node('p',[stage,details.state,details.summary].filter(Boolean).join(' · ')));
    }
  } else {
    const info = plan.location_summary;
    modal.append(node('p',info.photo_count + ' files · ' + plan.rename_count + ' renamed · ' + info.gps_count +
      ' with GPS available · ' + info.place_count + ' with places available'),
      node('p','Metadata · ' + (plan.metadata.requested_fields.join(', ') || 'None')));
  }
  const launch = button('Start ' + action,async () => {
    launch.disabled = true;
    await request('jobs/' + (process ? 'pipeline' : 'export'),body);
    if (seq !== dialogGeneration) return;
    panel('Job submitted');
    modal.append(node('p','Follow progress in Jobs.'));
  },'lv-primary');
  modal.append(launch);
}
el('actionMenu').addEventListener('click', () => {
  if (!ready) return;
  panel(selected.size ? selected.size + ' selected' : 'All ' + result.total + ' photos in view');
  const box = node('div','','lv-tools');
  for (const [key,title] of Object.entries({export:'Export',process:'Process',rating:'Set rating',flag:'Set flag',collection:'Workspace collection','working-set':'New working set'})) {
    box.append(button(title + '…',()=>previewAction(key)));
  }
  if (selected.size) box.append(button('Clear selection',()=>{selected.clear(); dialog.close(); render();}));
  modal.append(box);
});

async function start() {
  await catalogInfo();
  for (const axis of axes) section(axis);
  const stored = sessionStorage.getItem(sessionKey());
  if (history.state?.scope) restore(history.state);
  else if (query.has('view')) {
    if (query.has('catalog') && query.get('catalog') !== catalog.catalog) throw new Error('View belongs to another catalog.');
    return openSaved(Number(query.get('view')),false);
  } else if (query.get('source') === 'workspace') {
    const raw = sessionStorage.getItem('vireo.library.transfer');
    sessionStorage.removeItem('vireo.library.transfer');
    if (!raw) throw new Error('Reopen this view from your workspace.');
    transfer(JSON.parse(raw));
  } else if (query.get('source') === 'library') scope = {view:fresh()};
  else if (sessionStorage.getItem('vireo.library.active')) {
    if (!stored || sessionStorage.getItem('vireo.library.active') !== catalog.catalog) throw new Error('Choose a source for this catalog.');
    const destination = tool;
    restore(JSON.parse(stored));
    tool = destination;
    page = 1;
  } else scope = {view:fresh()};
  remember();
  await load();
}
window.addEventListener('popstate',event=>{
  if (!event.state?.scope) return location.reload();
  try {
    restore(event.state);
    selected.clear();
    remember();
    load();
  } catch (error) { failure(error); }
});
window.addEventListener('pageshow',event=>{
  if (event.persisted && scope) { remember(); selected.clear(); load(); }
});
start().catch(failure);
