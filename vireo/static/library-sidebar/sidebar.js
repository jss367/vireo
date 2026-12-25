import {dateRange,dateLabel} from './dates.js';
import {drawRows,moveFocus,folders} from './tree.js';
import {el,input,node,button,select,entry,failure} from './controls.js';
import {bindOrder,groups} from './order.js';
import {libraryFolders} from './sources.js';
import {createDateOrder,request} from './shared.js';

export {dateLabel};

/** @typedef {Record<string, any>} Data */
/** @typedef {{id: string|number|number[],exclude?:number[], include?:Data, op: string}} Choice */
/** @typedef {{read:()=>{scope:Data,signal:AbortSignal}|null, labels:Map<string,string>, chips:()=>void,
 *   sessionKey:()=>string, choose:(axis:string,choice:Choice|null,label?:string)=>void}} Sidebar */

/** @param {Sidebar} context @param {(details:HTMLDetailsElement)=>()=>Promise<void>} [predictions] */
export function bindAxes(context, predictions) {
  const sections = new Map();
  /** @type {Array<()=>Promise<void>>} */
  const reload = [];
  for (const axis of groups.keys()) {
    if (axis === 'predictions' && !predictions) continue;
    const title = axis === 'predictions' ? 'Predicted species' : axis.charAt(0).toUpperCase() + axis.slice(1);
    const details = node('details');
    details.append(node('summary', title));
    sections.set(axis, details);
    reload.push(axis === 'predictions' && predictions ? predictions(details) : section(axis,context,details,title));
  }
  bindOrder(sections);
  return () => { for (const refresh of reload) void refresh(); };
}

/** @param {string} axis @param {string} title */
function displayMode(axis, title) {
  const mode = select(title + ' display', [['tree','Tree'], ['list','List']]);
  if (axis === 'folders') mode.add(new Option('Full paths','full'));
  mode.hidden = ['lenses','trips'].includes(axis);
  mode.value = localStorage.getItem('vireo.' + axis + '.mode') || (['cameras','imports'].includes(axis) ? 'list' : 'tree');
  if (!mode.value) mode.value = 'tree';
  return mode;
}

/** @param {Choice} choice @param {Data[]} rows */
function folderNames(choice,rows) {
  const byId = new Map(rows.map(r=>[r.id,r.label]));
  const ids = Array.isArray(choice.id) ? choice.id : [choice.id];
  return ids.map(id=>byId.get(id) || id).join(', ') +
    (choice.include?.value?.length ? ' plus ' + choice.include.value.length + ' individual photos' : '') +
    (choice.exclude?.length ? ' except ' + choice.exclude.map(id=>byId.get(id) || id).join(', ') : '');
}
/** @param {Sidebar} context @param {string} key @param {Choice} next @param {string} label @param {string} mode @param {Data[]} rows */
function pickBranch({read,choose},key,next,label,mode,rows) {
  const current = read();
  if (!current) return;
  /** @type {Choice|undefined} */ const prior = current.scope.view.choices.folders;
  if (key !== 'folders' || mode === 'one') return choose(key,next,label);
  if (!prior && mode === 'exclude') return failure(new Error('Choose a folder to include first.'));
  const ids = new Set(prior ? Array.isArray(prior.id) ? prior.id : [Number(prior.id)] : []);
  const exclude = new Set(prior?.exclude || []);
  const set = mode === 'exclude' ? exclude : ids;
  const id = Number(next.id);
  if (set.has(id)) set.delete(id);
  else set.add(id);
  if (!ids.size) return choose(key,null);
  const choice = {...prior,id:[...ids],op:next.op,exclude:[...exclude]};
  choose(key,choice,folderNames(choice,rows));
}

/** @param {HTMLElement} tools @param {HTMLInputElement} direct */
function folderTools(tools,direct) {
  const folderLabel = node('label');
  folderLabel.append(direct, ' In this folder only');
  const combine = select('Choose folders', [['one','One folder'],['many','Combine folders'],['exclude','Exclude subfolders']]);
  tools.append(folderLabel,combine,button('Library folders…',libraryFolders));
  return combine;
}

/** @param {Data[]} rows */
function indexRows(rows) {
  const byId = new Map(rows.map(r => [r.id, r]));
  for (const row of rows) {
    if (row.op === 'only') row.context = byId.get(row.parent)?.label || row.context;
    if (!byId.has(row.tree_parent)) row.tree_parent = null;
  }
  return byId;
}

/** @param {Choice|undefined} choice @param {Map<any,Data>} byId @param {Set<string>} opened */
function nameCurrentBranch(choice,byId,opened) {
  const current = choice && byId.get(choice.op === 'only' ? choice.id + ':only' : choice.id);
  if (current) {
    const path = [current.label];
    let parent = byId.get(current.parent || current.tree_parent);
    for (let i=0; parent && i<32; i++) {
      path.unshift(parent.label);
      opened.add(String(parent.id));
      parent = byId.get(parent.parent || parent.tree_parent);
    }
    return path.join(' › ');
  }
}

/** @param {string} axis @param {Sidebar} context @param {HTMLDetailsElement} details @param {string} title */
function section(axis,context,details,title) {
  const {read,labels,sessionKey,choose,chips} = context;
  const tools = node('div', '', 'lv-tools');
  const find = entry('Find ' + axis);
  find.type = 'search';
  const mode = displayMode(axis, title);
  const list = node('div', '', 'lv-list');
  const direct = node('input');
  direct.type = 'checkbox';
  tools.append(find, mode);
  const combine = axis === 'folders' ? folderTools(tools,direct) : null;
  details.append(tools);
  const range = axis === 'dates' ? dateRange(details,choose) : null;
  details.append(list);
  /** @type {Data[]} */ let rows = [];
  let seq = 0;
  let last = '';
  let opened = new Set(/** @type {string[]} */ ([]));
  const expandKey = () => sessionKey() + '.' + (read()?.scope.view.source.id || 'all') + '.' + axis;
  list.addEventListener('keydown',moveFocus);
  const render = () => {
    const current = read();
    if (!current || !details.open) return;
    drawRows(axis,rows,opened,expandKey(),find,mode,list,direct,current.scope.view.choices[axis],
      (key,next,label)=>pickBranch(context,key,next,label,combine?.value || 'one',rows));
  };
  const order = axis === 'dates' ? createDateOrder(() => {
    list.scrollTop = 0;
    sortRows();
    render();
  }) : null;
  if (order) tools.append(order.button);
  function sortRows() {
    if (order) rows.sort((a,b) => order.compare(a.id,b.id));
    else if (!['imports','trips'].includes(axis)) rows.sort((a,b) => a.label.localeCompare(b.label));
  }
  const refresh = async () => {
    const current = read();
    if (!current) return;
    const {scope,signal} = current;
    const choice = scope.view.choices[axis];
    range?.(choice);
    if (range && choice?.op === 'range') { labels.set(axis,dateLabel(choice)); chips(); }
    if (!details.open && (!choice || choice.op === 'range')) return;
    const mine = ++seq;
    list.inert = true;
    list.setAttribute('aria-busy','true');
    try {
      const data = await request('library/navigation', {...scope,section:axis}, signal,
        window.Vireo.api.searchLaneHeaders('library-' + axis, mine));
      if (signal.aborted || mine !== seq) return;
      if (axis === 'folders') {
        direct.checked = choice?.op === 'exact';
        rows = folders(data.folders);
        if (choice && Array.isArray(choice.id)) {
          if (combine && combine.value === 'one') combine.value = 'many';
          labels.set(axis,folderNames(choice,rows));
          chips();
        }
      } else rows = data.nodes;
      const byId = indexRows(rows);
      sortRows();
      if (last !== expandKey()) {
        last = expandKey();
        opened = new Set(JSON.parse(localStorage.getItem(last) || '[]'));
      }
      const name = nameCurrentBranch(choice,byId,opened);
      if (name) { labels.set(axis,name); chips(); }
      render();
    } catch (error) {
      if (!signal.aborted && mine === seq) list.replaceChildren(node('p',String(error)),button('Retry',refresh));
    } finally {
      if (mine === seq) {
        list.inert = false;
        list.removeAttribute('aria-busy');
      }
    }
  };
  details.addEventListener('keydown',event=>{
    if (event.key !== 'Escape') return;
    details.open = false;
    details.querySelector('summary')?.focus();
  });
  details.addEventListener('toggle', () => { if (details.open) refresh(); });
  find.addEventListener('input', render);
  direct.addEventListener('change', () => {
    const choice = read()?.scope.view.choices.folders;
    if (choice) choose(axis,{...choice,op:direct.checked ? 'exact' : 'under'},labels.get(axis));
    else render();
  });
  mode.addEventListener('change', () => { localStorage.setItem('vireo.' + axis + '.mode', mode.value); render(); });
  return refresh;
}

/** @param {Data} catalog @param {number|undefined} current @param {(id:number)=>unknown} chooseView
 * @param {(row:Data)=>unknown} [manage] */
export function drawSavedViews(catalog,current,chooseView,manage) {
  const box = el('savedViews');
  box.replaceChildren();
  input('findViews').hidden = !catalog.saved.length;
  const query = input('findViews').value.toLocaleLowerCase().trim();
  const groups = new Map();
  for (const row of catalog.saved) {
    if (row.deleted && !manage) continue;
    const origin = row.origin ? catalog.origins.find(/** @param {Data} w */ w => w.id === row.origin)?.name ||
      'Original set unavailable' : 'All photos';
    const key = row.deleted ? 'Deleted' : row.pin_order ? 'Pinned' : row.group_name || '';
    if (query && ![row.name,key,origin].some(s=>s.toLocaleLowerCase().includes(query))) continue;
    if (key && !groups.has(key)) {
      const group = node('details');
      group.append(node('summary',key));
      group.open = !row.deleted || !!query;
      box.append(group);
      groups.set(key,group);
    }
    const div = node('div', '', 'lv-row');
    const open = button((row.pin_order ? '★ ' : '') + row.name, () => chooseView(row.id), 'lv-grow');
    open.dataset.viewId = String(row.id);
    if (current === row.id) open.setAttribute('aria-current','true');
    open.disabled = !!row.deleted;
    open.append(node('small',origin + (row.snapshot ? ' · Snapshot' : ' · Live')));
    div.append(open);
    if (manage) {
      const menu = button(row.deleted ? 'Restore' : '•••', () => manage(row));
      menu.setAttribute('aria-label', (row.deleted ? 'Restore ' : 'Manage ') + row.name);
      div.append(menu);
    }
    (groups.get(key) || box).append(div);
  }
  if (!box.childElementCount) box.append(node('small', query ? 'No matching views' : 'Save a view to revisit it here.'));
}
