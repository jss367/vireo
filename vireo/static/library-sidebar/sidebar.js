import {dateRange,dateLabel,tripLabel,changeDays,auditLegend,dateSpan} from './dates.js';
import {drawRows,rowName,holdFocus,moveFocus,folders,folderActivity} from './tree.js';
import {el,input,node,button,select,entry,bindDivider} from './controls.js';
import {axes,bindOrder} from './order.js';
import {taxaControls} from './taxa.js';
import {libraryFolders} from './sources.js';
import {createDateOrder,request} from './shared.js';

export {dateLabel,dateRange,auditLegend};
export {markAudit} from './dates.js';

/** @typedef {Record<string, any>} Data */
/** @typedef {{id: string|number|number[],exclude?:number[], include?:Data, op: string}} Choice */
/** @typedef {'open'|'toggle'|'extend'|'exclude'} Action */
/** @typedef {{read:()=>{scope:Data,signal:AbortSignal}|null, labels:Map<string,string>, chips:()=>void,
 *   dateSource?:()=>string, manageFolder?:(id:number,path:string,anchor:HTMLElement,filter:()=>void)=>void,
 *   sessionKey:()=>string, choose:(axis:string,choice:Choice|null,label?:string)=>void}} Sidebar */

/** @param {HTMLDetailsElement} details @param {string} axis @param {string} title */
function bindListHeight(details,axis,title) {
  const list = details.querySelector('.lv-list');
  if (!(list instanceof HTMLElement)) return;
  list.id = 'library-list-' + axis;
  const handle = node('div','','lv-list-divider');
  handle.tabIndex = 0;
  handle.title = 'Drag to resize. Double-click to reset.';
  handle.setAttribute('role','separator');
  handle.setAttribute('aria-orientation','horizontal');
  handle.setAttribute('aria-label',title + ' list height');
  handle.setAttribute('aria-controls',list.id);
  const min = 44;
  handle.setAttribute('aria-valuemin',String(min));
  list.after(handle);
  const layout = bindDivider(handle, list, {
    storage:'vireo.library.listHeight.' + axis,
    max:() => Math.max(min, Math.floor(window.innerHeight * 0.75)),
    apply:value => list.style.setProperty('--lv-list-height',value),
  });
  // With no saved height, the list follows the number of visible rows.
  const observer = new ResizeObserver(layout);
  observer.observe(list);
  observer.observe(el('library'));
}

/** @param {string} axis */
function sectionName(axis) { return axis === 'species' ? 'taxa' : axis; }

/** @param {Sidebar} context @param {(details:HTMLDetailsElement)=>()=>Promise<void>} [predictions] */
export function bindAxes(context, predictions) {
  const sections = new Map();
  /** @type {Array<(message:string)=>void>} */
  const reload = [];
  for (const axis of axes) {
    if (axis === 'predictions' && !predictions) continue;
    const name = sectionName(axis);
    const title = axis === 'predictions' ? 'Predicted species' : name.charAt(0).toUpperCase() + name.slice(1);
    const details = node('details');
    const status = node('small','','lv-source-status');
    status.setAttribute('role','status');
    const heading = node('summary', title);
    if (axis === 'dates') heading.title = 'Shift-click chooses a run of days. ' + combineKey + '-click adds or removes one.';
    if (axis === 'folders') heading.title = combineKey + '-click to combine folders. Use ⊘ on a subfolder to exclude it.';
    details.append(heading,status);
    sections.set(axis, details);
    const refresh = axis === 'predictions' && predictions ? predictions(details) : section(axis,context,details,title);
    // Restoring an expanded section also queues a toggle event. Only load it
    // once when the initial view and that event arrive together.
    let wasOpen = false;
    details.addEventListener('toggle', () => {
      if (details.open && !wasOpen) void refresh();
      wasOpen = details.open;
    });
    reload.push(message => {
      wasOpen = details.open;
      status.textContent = message;
      const view = message ? null : context.read()?.scope.view;
      const active = axis === 'predictions' ? [view?.rules].flat().some(rule => rule?.field === 'top_predicted_species')
        : !!view?.choices?.[axis];
      heading.classList.toggle('lv-filtered', active);
      if (active) heading.setAttribute('aria-description','Filter applied');
      else heading.removeAttribute('aria-description');
      if (!message) void refresh();
    });
    bindListHeight(details,axis,title);
  }
  bindOrder(sections);
  return (message = '') => { for (const refresh of reload) refresh(message); };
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

const combineKey = /Mac|iPhone|iPad/.test(navigator.platform) ? 'Command' : 'Ctrl';
// What a section with no rows says: for the whole library, then for a view that other filters narrow.
const nothing = new Map([
  ['imports',['No imports recorded','No imports in this view']],
  ['cameras',['No camera names recorded','No camera names in this view']],
  ['lenses',['No lens names recorded','No lens names in this view']],
  ['trips',['No trips of two or more days','No trips of two or more days in this view']],
]);

/** @param {string} axis @param {Data} view */
function emptyText(axis,view) {
  const {choices,rules,visual,source} = view;
  const narrowed = Object.keys(choices).some(key => key !== axis) ||
    !!(Array.isArray(rules) ? rules.length : rules) || !!visual || !!source.id;
  const [whole,scoped] = nothing.get(axis) || [];
  return (narrowed ? scoped : whole) || 'No ' + sectionName(axis) + (narrowed ? ' in this view' : ' to show');
}

/** @param {Choice} choice @param {Data[]} rows */
function folderNames(choice,rows) {
  const byId = new Map(rows.map(r=>[r.id,r.label]));
  const ids = Array.isArray(choice.id) ? choice.id : [choice.id];
  return ids.map(id=>byId.get(id) || id).join(', ') +
    (choice.include?.value?.length ? ' plus ' + choice.include.value.length + ' individual photos' : '') +
    (choice.exclude?.length ? ' except ' + choice.exclude.map(id=>byId.get(id) || id).join(', ') : '');
}

/** A click opens one folder. Command-click adds it to the combined set or takes it out, and a row's
 * exclude control does the same for the excluded subfolders.
 * @param {Sidebar} context @param {Choice} next @param {string} label @param {Action} action @param {Data[]} rows */
function pickFolder({read,choose},next,label,action,rows) {
  const current = read();
  if (!current) return;
  /** @type {Choice|undefined} */ const prior = current.scope.view.choices.folders;
  if (action === 'open' || !prior && action === 'toggle') return choose('folders',next,label);
  if (!prior) return;
  const ids = new Set(Array.isArray(prior.id) ? prior.id : [Number(prior.id)]);
  const exclude = new Set(prior.exclude || []);
  const [set,other] = action === 'exclude' ? [exclude,ids] : [ids,exclude];
  const id = Number(next.id);
  if (set.has(id)) set.delete(id);
  else {
    set.add(id);
    other.delete(id);
  }
  if (!ids.size) return choose('folders',null);
  const only = ids.size === 1 && !exclude.size && !prior.include ? [...ids][0] : undefined;
  if (only !== undefined) return choose('folders',{id:only,op:next.op},rows.find(r => r.id === only)?.label);
  const choice = {...prior,id:[...ids],op:next.op,exclude:[...exclude]};
  choose('folders',choice,folderNames(choice,rows));
}

/** The Folders section's own controls. Returns the function that shows the chosen set above the tree.
 * @param {HTMLElement} tools @param {HTMLDetailsElement} details @param {HTMLInputElement} direct @param {Sidebar} context */
function folderControls(tools,details,direct,context) {
  const only = node('label');
  only.append(direct, ' In this folder only');
  const manage = button('Library folders…',libraryFolders);
  manage.id = 'libraryFolders';
  tools.append(only,manage);
  const count = node('span');
  count.setAttribute('role','status');
  const chosen = node('div','','lv-chosen');
  chosen.append(count,' · ',button('Clear',() => context.choose('folders',null)));
  details.append(chosen);
  /** @param {Choice|undefined} choice */
  return choice => {
    chosen.hidden = !choice;
    if (!choice) return;
    const ids = Array.isArray(choice.id) ? choice.id.length : 1;
    const text = [ids + (ids === 1 ? ' folder' : ' folders'),
      choice.include?.value?.length ? choice.include.value.length + ' individual photos' : '',
      choice.exclude?.length ? choice.exclude.length + ' excluded' : ''].filter(Boolean).join(', ');
    if (count.textContent !== text) count.textContent = text;
  };
}

/** Picks dates the way pickFolder picks folders. The anchor is the row a Shift-click extends from.
 * @param {Sidebar} context @param {()=>Data[]} rows */
function dateChooser({read,choose},rows) {
  let anchor = '';
  /** @param {Choice} next @param {string} label @param {Action} action */
  return (next,label,action) => {
    const prior = read()?.scope.view.choices.dates;
    const row = String(next.id);
    // With nothing chosen, Shift-click opens the row. Otherwise it extends from the last row
    // clicked, or from the chosen year, month or day.
    if (!prior) anchor = '';
    else if (action === 'extend' && !anchor && prior.op === 'under') anchor = String(prior.id);
    if (action === 'open' || action === 'extend' && !anchor) {
      anchor = row;
      return choose('dates',next,label);
    }
    if (action === 'toggle') anchor = row;
    const shown = rows().map(r => String(r.id)).filter(id => id.length === 10);
    const choice = changeDays(prior,row,action === 'extend' ? 'extend' : 'toggle',anchor,shown);
    choose('dates',choice,choice ? dateLabel(choice) : undefined);
  };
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

/** @type {Map<string,string>} */
const speciesPaths = new Map();

/** The taxonomy above a taxon choice, for the tooltip of a chip that shows only its name.
 * Empty until the Taxa section has loaded, and for a name with nothing above it.
 * @param {string} axis @param {string|undefined} label */
export function choicePath(axis,label) {
  return axis === 'species' && speciesPaths.get(label || '') || '';
}

/** Opens the branches above the choice and names it. A place or folder name can repeat, so it is
 * named by its path. The server already makes taxon names distinct, so a taxon keeps its own.
 * @param {string} axis @param {Choice|undefined} choice @param {Map<any,Data>} byId @param {Set<string>} opened */
function nameCurrentBranch(axis,choice,byId,opened) {
  if (choice?.op === 'days') return nameDaySet(choice,byId,opened);
  const current = choice && byId.get(choice.op === 'only' ? choice.id + ':only' : choice.id);
  if (current) {
    const path = [current.label];
    let parent = byId.get(current.parent || current.tree_parent);
    for (let i=0; parent && i<32; i++) {
      path.unshift(parent.label);
      opened.add(String(parent.id));
      parent = byId.get(parent.parent || parent.tree_parent);
    }
    if (axis !== 'species') return path.join(' › ');
    const name = rowName(current);
    speciesPaths.set(name,path.length > 1 ? path.join(' › ') : '');
    return name;
  }
}

/** Names a combined or excluded set and opens the branches that hold its folders, so a set restored
 * from a saved view or a link shows its state on the rows.
 * @param {Choice|undefined} choice @param {Data[]} rows @param {Map<any,Data>} byId @param {Set<string>} opened */
function nameFolderSet(choice,rows,byId,opened) {
  if (!choice || !Array.isArray(choice.id) && !choice.exclude?.length) return;
  for (const id of [...(Array.isArray(choice.id) ? choice.id : []),...(choice.exclude || [])]) {
    let parent = byId.get(byId.get(id)?.tree_parent);
    for (let i=0; parent && i<32; i++) {
      opened.add(String(parent.id));
      parent = byId.get(parent.tree_parent);
    }
  }
  return folderNames(choice,rows);
}

/** Names a set of days and opens the months that hold them, so a set restored from a saved view or
 * a link shows its state on the rows.
 * @param {Choice} choice @param {Map<any,Data>} byId @param {Set<string>} opened */
function nameDaySet(choice,byId,opened) {
  for (const day of String(choice.id).split(',')) nameCurrentBranch('dates',{id:day,op:'under'},byId,opened);
  return dateLabel(choice);
}

/** The Dates section's own controls: the custom range and sets of days.
 * @param {HTMLDetailsElement} details @param {Sidebar} context @param {()=>Data[]} rows */
function dateControls(details,context,rows) {
  const range = dateRange(details,context.choose);
  details.append(auditLegend());
  return {
    pick: dateChooser(context,rows),
    /** Shows the choice in the range form, and names a range or set of days, which have no row of
     * their own. Returns true for those, since a closed list then has nothing to load.
     * @param {Choice|undefined} choice */
    show(choice) {
      range(choice);
      if (choice?.op !== 'range' && choice?.op !== 'days') return false;
      context.labels.set('dates',dateLabel(choice));
      context.chips();
      return true;
    },
  };
}

/** @param {HTMLDetailsElement} details */
function closeOnEscape(details) {
  details.addEventListener('keydown',event=>{
    if (event.key !== 'Escape') return;
    details.open = false;
    details.querySelector('summary')?.focus();
  });
}

// Staging a working copy can change the folder path as well as its badge.
/** @param {HTMLDetailsElement} details @param {(force:boolean)=>Promise<void>} refresh */
function followFolderChanges(details,refresh) {
  const update = () => { if (details.open) void refresh(true); };
  window.addEventListener('vireo:local-folder-status-changed',update);
  window.addEventListener('vireo:pending-archives-changed',update);
}

/** @param {HTMLDetailsElement} details */
function folderBadges(details) {
  let activity = new Map();
  let checkedAt = 0;
  let latest = 0;
  details.addEventListener('toggle', () => { checkedAt = 0; });
  /** @param {Data[]} rows @param {AbortSignal} signal @param {()=>void} render */
  return (rows,signal,render,force = false) => {
    if (!details.open || !document.getElementById('library')) return;
    const mine = ++latest;
    for (const row of rows) row.activity = activity.get(row.id);
    if (!force && Date.now() - checkedAt < 30000) return;
    void folderActivity(signal).then(status=>{
      if (signal.aborted || mine !== latest) return;
      activity = status;
      checkedAt = Date.now();
      if (!rows.some(row=>row.activity?.status !== activity.get(row.id)?.status ||
        row.activity?.destination !== activity.get(row.id)?.destination)) return;
      for (const row of rows) row.activity = activity.get(row.id);
      render();
    });
  };
}

/** Keep the loading message outside the inert rows so screen readers can announce it.
 * @param {HTMLDetailsElement} details @param {string} axis */
function sectionList(details,axis) {
  const list = node('div','','lv-list');
  const status = node('small','','lv-list-status');
  status.setAttribute('role','status');
  details.append(status,list);
  /** @param {boolean} busy */
  function setBusy(busy,caption = '') {
    list.inert = busy;
    if (busy) list.setAttribute('aria-busy','true');
    else list.removeAttribute('aria-busy');
    status.textContent = busy ? 'Loading ' + sectionName(axis) + '…' : caption;
  }
  return {list,setBusy};
}

/** @param {HTMLDetailsElement} details @param {string} axis @param {string} title @param {()=>void} render */
function sectionTools(details,axis,title,render) {
  const tools = node('div', '', 'lv-tools');
  const find = entry('Find ' + sectionName(axis));
  find.type = 'search';
  const mode = displayMode(axis, title);
  const direct = node('input');
  direct.type = 'checkbox';
  tools.append(find, mode);
  details.append(tools);
  closeOnEscape(details);
  find.addEventListener('input', render);
  mode.addEventListener('change', () => { localStorage.setItem('vireo.' + axis + '.mode', mode.value); render(); });
  return {tools,find,mode,direct};
}

/** @param {string} axis @param {Sidebar} context @param {HTMLDetailsElement} details @param {string} title */
function section(axis,context,details,title) {
  const {read,labels,sessionKey,choose,chips} = context;
  const controls = sectionTools(details,axis,title,render);
  const {tools,find,mode,direct} = controls;
  const showFolders = axis === 'folders' ? folderControls(tools,details,direct,context) : null;
  /** @type {Data[]} */ let rows = [];
  const dates = axis === 'dates' ? dateControls(details,context,() => rows) : null;
  const {list,setBusy} = sectionList(details,axis);
  const taxa = axis === 'species' ? taxaControls(controls,list,render) : null;
  // Search and display changes must not redraw the old rows after a failed refresh.
  let loaded = false;
  let seq = 0;
  let last = '';
  let opened = new Set(/** @type {string[]} */ ([]));
  // Only this list loses focus while its rows refresh.
  let refocus = () => {};
  const expandKey = () => sessionKey() + '.' + (read()?.scope.view.source.id || 'all') + '.' + axis;
  list.addEventListener('keydown',moveFocus);
  function render() {
    const current = read();
    if (!current || !details.open || !loaded) return;
    const selected = current.scope.view.choices[axis];
    showFolders?.(selected);
    drawRows({axis,rows:taxa?.display(rows) ?? rows,opened,keyName:expandKey(),find,mode,list,direct,selected,
      empty:emptyText(axis,current.scope.view),manageFolder:context.manageFolder,
      choose:(key,next,label,action) => {
        // Building a set takes several steps, so focus returns to the row. Opening a row leaves
        // focus free for the photo grid's keys.
        refocus = action === 'open' ? () => {} : holdFocus(list,next,action);
        if (showFolders) pickFolder(context,next,label,action,rows);
        else if (dates) dates.pick(next,label,action);
        else choose(key,next,label);
      }});
  }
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
  const updateActivity = folderBadges(details);
  const refresh = async (storageChanged = false) => {
    const current = read();
    if (!current) return;
    const {scope,signal} = current;
    const choice = scope.view.choices[axis];
    const named = dates?.show(choice);
    if (!details.open && (!choice || named)) return;
    const mine = ++seq;
    loaded = false;
    setBusy(true);
    try {
      const data = await request('library/navigation', {...scope,section:axis}, signal,
        window.Vireo.api.searchLaneHeaders('library-' + axis, mine));
      if (signal.aborted || mine !== seq) return;
      if (showFolders) direct.checked = choice?.op === 'exact';
      rows = showFolders ? folders(data.folders) : data.nodes;
      if (showFolders) updateActivity(rows,signal,render,storageChanged);
      if (axis === 'trips') for (const row of rows) row.label = tripLabel(row.id) || row.label;
      const byId = indexRows(rows);
      sortRows();
      if (last !== expandKey()) {
        last = expandKey();
        opened = new Set(JSON.parse(localStorage.getItem(last) || '[]'));
      }
      taxa?.load(byId,choice,last);
      const name = showFolders && nameFolderSet(choice,rows,byId,opened) || nameCurrentBranch(axis,choice,byId,opened);
      if (name) { labels.set(axis,name); chips(); }
      loaded = true;
      render();
    } catch (error) {
      if (signal.aborted || mine !== seq) return;
      loaded = false;
      list.replaceChildren(node('p',String(error)),button('Retry',refresh));
    } finally {
      if (mine === seq) {
        setBusy(false, dates && loaded && context.dateSource ? dateSpan(rows,context.dateSource()) : '');
        refocus();
        refocus = () => {};
      }
    }
  };
  if (showFolders && context.manageFolder) {
    followFolderChanges(details,refresh);
    document.addEventListener('vireo:catalog-checked', () => {
      if (details.open && !loaded && !list.inert) void refresh();
    });
  }
  direct.addEventListener('change', () => {
    const choice = read()?.scope.view.choices.folders;
    if (choice) choose(axis,{...choice,op:direct.checked ? 'exact' : 'under'},labels.get(axis));
    else render();
  });
  return refresh;
}

/** @param {Data} catalog @param {number|undefined} current @param {(id:number)=>unknown} chooseView
 * @param {(row:Data)=>unknown} [manage] */
export function drawSavedViews(catalog,current,chooseView,manage) {
  const box = el('savedViews');
  box.replaceChildren();
  const views = catalog.saved.filter(/** @param {Data} row */ row => manage || !row.deleted);
  el('savedSection').hidden = !views.length;
  const query = input('findViews').value.toLocaleLowerCase().trim();
  const groups = new Map();
  const secondary = document.createDocumentFragment();
  for (const row of views) {
    const origin = row.origin ? catalog.origins.find(/** @param {Data} w */ w => w.id === row.origin)?.name ||
      'Original set unavailable' : 'All photos';
    const key = row.deleted ? 'Deleted' : row.pin_order ? 'Pinned' : row.group_name || '';
    if (query && ![row.name,key,origin].some(s=>s.toLocaleLowerCase().includes(query))) continue;
    // Keep system groups distinct from user groups with the same names.
    const groupId = row.deleted ? 'deleted' : row.pin_order ? 'pinned' : 'group:' + key;
    if (key && !groups.has(groupId)) {
      const group = node('details');
      group.append(node('summary',key));
      const quiet = row.deleted || key === 'Imported views';
      group.open = !quiet || !!query;
      if (quiet) group.className = 'lv-secondary-views';
      (quiet ? secondary : box).append(group);
      groups.set(groupId,group);
    }
    const div = node('div', '', 'lv-row');
    const open = button((row.pin_order ? '★ ' : '') + row.name, () => chooseView(row.id), 'lv-grow');
    open.dataset.viewId = String(row.id);
    if (current === row.id) open.setAttribute('aria-current','true');
    open.disabled = !!row.deleted;
    const description = origin + (row.snapshot ? ' · Snapshot' : ' · Live view');
    open.title = description;
    open.setAttribute('aria-description',description);
    if (row.snapshot) open.append(node('small','Snapshot','lv-snapshot'));
    div.append(open);
    if (manage) {
      const menu = button(row.deleted ? 'Restore' : '•••', () => manage(row));
      menu.setAttribute('aria-label', (row.deleted ? 'Restore ' : 'Manage ') + row.name);
      div.append(menu);
    }
    (groups.get(groupId) || box).append(div);
  }
  box.append(secondary);
  if (query && !box.childElementCount) box.append(node('small','No matching views'));
}
