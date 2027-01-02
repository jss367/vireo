import {button,node} from './controls.js';

/** @typedef {Record<string,any>} Taxon */
const rankKey = 'vireo.library.taxa.ranks';
const optional = ['order','family','genus'];

/** Use the full lineage. The compact tree can skip even a class or a family with one species.
 * Direct identifications, including "Identified to genus only", stay reachable at any setting.
 * @param {Taxon[]} rows @param {Map<string, Taxon>} byId @param {Set<string>} ranks */
function taxonGroups(rows,byId,ranks) {
  const parents = new Set(rows.map(r=>r.parent));
  /** @param {Taxon} r */
  const show = r => r.op === 'only' || !parents.has(r.id) || !optional.includes(r.rank) || ranks.has(r.rank);
  const classes = rows.filter(r=>r.rank === 'class' && r.op !== 'only');
  /** @type {Map<string,Taxon[]>} */
  const groups = new Map();
  for (const r of classes) {
    const name = r.label === r.scientific ? r.label : r.label.toLowerCase();
    groups.set(r.id,[{...r,visible:true,tree_parent:null,scientific:null,treeLabel:'All ' + name}]);
  }
  /** @type {Taxon[]} */
  const other = [];
  for (const r of rows) {
    if (groups.has(r.id) || r.op === 'unassigned' || !show(r)) continue;
    let parent = null;
    let ancestor = byId.get(r.parent);
    while (ancestor && !groups.has(ancestor.id)) {
      if (parent === null && show(ancestor)) parent = ancestor.id;
      ancestor = byId.get(ancestor.parent);
    }
    const group = ancestor ? groups.get(ancestor.id) : other;
    group?.push({...r,visible:true,tree_parent:parent});
  }
  if (other.length || !classes.length) groups.set('other',other);
  const none = rows.find(r=>r.op === 'unassigned');
  if (none) for (const group of groups.values()) group.push(none);
  return {classes,groups};
}

/** @param {HTMLElement} tools @param {()=>void} changed */
function rankControls(tools,changed) {
  const ranks = new Set((localStorage.getItem(rankKey) ?? 'family').split(',').filter(r=>optional.includes(r)));
  const field = node('fieldset','','lv-taxa-ranks');
  field.id = 'taxaRanks';
  field.hidden = true;
  field.append(node('legend','Between class and species'));
  const toggle = button('Ranks',()=>{
    field.hidden = !field.hidden;
    toggle.setAttribute('aria-expanded',String(!field.hidden));
  });
  toggle.setAttribute('aria-expanded','false');
  toggle.setAttribute('aria-controls',field.id);
  tools.classList.add('lv-taxa-tools');
  tools.append(toggle);
  tools.after(field);
  for (const rank of optional) {
    const label = node('label');
    const check = node('input');
    check.type = 'checkbox';
    check.checked = ranks.has(rank);
    check.addEventListener('change',()=>{
      if (check.checked) ranks.add(rank);
      else ranks.delete(rank);
      localStorage.setItem(rankKey,[...ranks].join());
      changed();
    });
    label.append(check,rank.charAt(0).toUpperCase()+rank.slice(1));
    field.append(label);
  }
  return {ranks,toggle,field};
}

/** @param {HTMLElement} tabs */
function tabKeys(tabs) {
  tabs.addEventListener('keydown',event=>{
    const items = [...tabs.querySelectorAll('button')];
    const pos = items.findIndex(t=>t===event.target);
    if (pos < 0) return;
    const next = {ArrowLeft:pos-1,ArrowRight:pos+1,Home:0,End:items.length-1};
    if (!Object.hasOwn(next,event.key)) return;
    event.preventDefault();
    const index = next[/** @type {keyof typeof next} */(event.key)];
    const target = items[(index+items.length)%items.length];
    target?.focus();
    target?.click();
  });
}

/** @param {{tools:HTMLElement,find:HTMLInputElement,mode:HTMLSelectElement}} controls
 * @param {HTMLElement} list @param {()=>void} render */
export function taxaControls({tools,find,mode},list,render) {
  const tabs = node('div','','lv-taxa-tabs');
  tabs.setAttribute('role','tablist');
  tabs.setAttribute('aria-label','Taxonomic classes');
  tabs.hidden = true;
  tabKeys(tabs);
  /** @type {ReturnType<typeof taxonGroups>|null} */
  let tree = null;
  const {ranks,toggle,field} = rankControls(tools,()=>{
    tree = null;
    list.scrollTop = 0;
    render();
  });
  field.after(tabs);
  let active = '';
  /** @type {string|undefined} */
  let lastChoice;
  let key = '';
  /** @type {Map<string,Taxon>} */
  let index = new Map();

  /** @param {string} id */
  function select(id) {
    active = id;
    localStorage.setItem(key,id);
    list.scrollTop = 0;
    render();
    const tab = tabs.querySelector('[aria-selected=true]');
    if (tab instanceof HTMLButtonElement) tab.focus({preventScroll:true});
  }

  /** @param {Map<string,Taxon>} byId @param {Taxon|undefined} choice @param {string} source */
  function load(byId,choice,source) {
    tree = null;
    index = byId;
    key = source + '.class';
    const selected = choice?.id || '';
    const saved = localStorage.getItem(key);
    active = saved || '';
    // Follow a new filter from search or List. An existing filter can coexist with
    // a different class the user was browsing when they left the page.
    if (selected && (!saved || lastChoice !== undefined && selected !== lastChoice)) {
      let current = byId.get(selected);
      if (current && current.op !== 'unassigned') {
        while (current && current.rank !== 'class') current = byId.get(current.parent);
        active = current?.id || 'other';
        localStorage.setItem(key,active);
      }
    }
    lastChoice = selected;
    tabs.replaceChildren();
  }

  /** @param {Taxon[]} rows */
  function display(rows) {
    toggle.hidden = mode.value !== 'tree' || !!find.value.trim();
    if (toggle.hidden) {
      field.hidden = tabs.hidden = true;
      toggle.removeAttribute('aria-expanded');
      list.removeAttribute('role');
      list.removeAttribute('aria-labelledby');
      return rows;
    }
    toggle.setAttribute('aria-expanded',String(!field.hidden));
    tree ??= taxonGroups(rows,index,ranks);
    const {classes,groups} = tree;
    if (!groups.has(active)) {
      active = classes.sort((a,b)=>b.count-a.count)[0]?.id || 'other';
    }
    tabs.hidden = !classes.length;
    if (!tabs.hidden && !tabs.childElementCount) {
      for (const id of groups.keys()) {
        const tab = button(index.get(id)?.label || 'Other',()=>select(id));
        tab.id = 'taxa-class-' + id;
        tab.setAttribute('role','tab');
        tab.setAttribute('aria-controls',list.id);
        tabs.append(tab);
      }
    }
    for (const tab of tabs.querySelectorAll('button')) {
      const chosen = tab.id === 'taxa-class-' + active;
      tab.tabIndex = chosen ? 0 : -1;
      tab.setAttribute('aria-selected',String(chosen));
    }
    if (tabs.hidden) {
      list.removeAttribute('role');
      list.removeAttribute('aria-labelledby');
    } else {
      list.setAttribute('role','tabpanel');
      list.setAttribute('aria-labelledby','taxa-class-' + active);
    }
    return groups.get(active) || [];
  }
  return {load,display};
}
