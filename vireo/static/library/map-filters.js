// Date and species use the same choices as the sidebar. Source is a rule
// on the whole view, so it is applied before the map takes its first page.
import {button, dismissMenu, entry, node, select} from './controls.js';
import {dateRange, request} from './shared.js';

/** @typedef {Record<string, any>} Data */
/** @typedef {(axis:string,choice:{op:string,id:string|number|number[]}|null,label?:string)=>void} Choose */

// Follow the map's precedence. A reviewed position (including a pin or
// GPX track) overrides camera GPS, which in turn overrides a saved place.
const sources = [
  {name:'Reviewed GPS', rules:[{field:'has_reviewed_gps',op:'is',value:1}]},
  {name:'Camera GPS', rules:[{field:'has_reviewed_gps',op:'is',value:0},{field:'has_gps',op:'is',value:1}]},
  {name:'Saved place', rules:[{field:'has_reviewed_gps',op:'is',value:0},{field:'has_gps',op:'is',value:0},
    {field:'has_coord_location_keyword',op:'is',value:1}]},
];

/** Only replace a group created by this picker. Independent GPS or place
 * rules in a saved view or the Filters panel must keep their meaning.
 * @param {Data} rule */
export function sourceName(rule) {
  if (!rule._map_source || rule.mode !== 'all' || !Array.isArray(rule.rules)) return '';
  return sources.find(s => s.rules.length === rule.rules.length && s.rules.every(({field,op,value},i) => {
    const leaf = rule.rules[i];
    return leaf?.field === field && leaf.op === op && leaf.value === value;
  }))?.name || '';
}

/** @param {Data} view @param {()=>void} change @param {()=>void} relax */
function coordinatePicker(view,change,relax) {
  const picker = select('Coordinate source',[['','All coordinate sources'],...sources.map(s => [s.name,s.name])]);
  picker.title = 'Reviewed GPS includes manual pins and GPX tracks. Camera GPS takes priority over saved places.';
  const rules = view.rules ? [view.rules].flat() : [];
  const current = rules.find(rule => sourceName(rule));
  picker.value = current ? sourceName(current) : '';
  picker.addEventListener('change',() => {
    const source = sources.find(s => s.name === picker.value);
    const next = rules.filter(rule => rule !== current);
    if (source) next.push({mode:'all', _map_source:true, rules:source.rules});
    if (next.length) view.rules = next;
    else delete view.rules;
    if (source) change();
    else relax();
  });
  return picker;
}

/** @param {Data} scope @param {AbortSignal} signal @param {Choose} choose */
function speciesPicker(scope,signal,choose) {
  const menu = node('details');
  const summary = node('summary','Species');
  const panel = node('div','','lv-map-species-picker');
  const find = entry('Find a species');
  find.type = 'search';
  const list = node('div');
  panel.append(find,list);
  menu.append(summary,panel);
  /** @type {Data[]|undefined} */
  let rows;
  function draw() {
    if (!rows) return;
    const query = find.value.trim().toLowerCase();
    const matches = rows.filter(r => [r.label,r.scientific,...r.aliases].some(name => name?.toLowerCase().includes(query)));
    list.replaceChildren();
    list.scrollTop = 0;
    if (scope.view.choices.species) list.append(button('All species',()=>choose('species',null)));
    if (!matches.length) list.append(node('small','No matching species.'));
    // Keep the initial menu small without requiring the user to know a name.
    let offset = 0;
    function more() {
      for (const row of matches.slice(offset, offset + 60)) {
        const pick = button(row.label,()=>choose('species',{id:row.id,op:row.op},row.label));
        pick.title = row.scientific || row.label;
        list.append(pick);
      }
      offset += 60;
      if (matches.length > offset) {
        const next = button('Show more species',()=>{
          more();
          const first = next.nextElementSibling;
          next.remove();
          if (first instanceof HTMLElement) first.focus();
        });
        list.append(next);
      }
    }
    more();
  }
  find.addEventListener('input',draw);
  let loading = false;
  menu.addEventListener('toggle',async()=>{
    if (!menu.open || signal.aborted) return;
    find.focus();
    if (rows || loading) return;
    loading = true;
    list.textContent = 'Loading species…';
    try {
      const data = await request('library/navigation',{...scope,section:'species'},signal);
      if (signal.aborted) return;
      // Include selectable species and the unassigned group. The sidebar
      // still offers the full hierarchy and rank-only branches.
      rows = data.nodes.filter(/** @param {Data} r */ r => r.op !== 'only' &&
        (r.rank === 'species' || r.rank === 'unmatched' || r.op === 'unassigned'));
      rows?.sort((a,b)=>a.label.localeCompare(b.label));
      draw();
    } catch {
      if (!signal.aborted) list.textContent = 'Could not load species. Reopen to retry.';
    } finally { loading = false; }
  });
  return menu;
}

/** @param {HTMLElement} host @param {Data} scope @param {AbortSignal} signal
 * @param {Choose} choose @param {()=>void} change @param {()=>void} relax */
export function mapFilters(host,scope,signal,choose,change,relax) {
  const filters = node('div','','lv-map-filters');
  dateRange(filters,choose,'Date range')(scope.view.choices.dates);
  filters.append(speciesPicker(scope,signal,choose),coordinatePicker(scope.view,change,relax));
  host.append(filters);
  for (const menu of filters.querySelectorAll('details')) dismissMenu(menu,signal);
}
