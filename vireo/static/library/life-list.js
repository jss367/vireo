// Display modes do not add rules to a saved view. The server applies the
// requested ordering before it takes a page, including in the thumbnail grid.
import {button, el, failure, node, results, select} from './controls.js';
import {lifeExplorer, request} from './shared.js';
import {compareSpecies} from './compare-species.js';
import {exportChecklist} from './life-export.js';
import {abaCell, abaControls, abaCountLine, abaEmptyLine, abaFilter, abaSortOptions} from './aba-codes.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {(rule:Data)=>void} Browse */
let mode = new URLSearchParams(location.search).get('mode') === 'explorer' ? 'Explorer' : 'Checklist';
export function lifeMode() { return mode.toLowerCase(); }
let order = 'name';
let names = document.body.dataset.birdNames === 'ebird' ? 'ebird' : 'common';

export function lifeOrdering() {
  return {life_order:order, life_names:names, life_mode:lifeMode(), life_aba:abaFilter()};
}

/** @param {Data} data @param {Data} scope @param {AbortSignal} signal @param {Browse} browse */
function checklist(data,scope,signal,browse) {
  const wrap = node('div','','lv-insight-scroll');
  const table = node('table','','lv-checklist');
  const head = table.createTHead().insertRow();
  const numbered = order === 'first';
  if (numbered) head.append(node('th','No.'));
  const codes = data.aba_checklist?.installed ? data.aba_checklist : null;
  for (const title of ['Species',...(codes ? ['ABA code'] : []),'Photos','First seen','Last seen','Locations']) {
    head.append(node('th',title));
  }
  const body = table.createTBody();
  wrap.append(table);
  const more = button('Show more species',async () => {
    more.disabled = true;
    try {
      const next = await request('library/resolve',{...scope,tool:'life-list',
        size:pageSize,page:page + 1,...lifeOrdering()},signal);
      if (signal.aborted) return;
      page++;
      append(next);
    } finally {
      more.disabled = false;
    }
  });
  let page = 1;
  const pageSize = data.groups.length;
  /** @param {Data} batch */
  function append(batch) {
    for (const group of batch.groups) {
      const row = body.insertRow();
      if (numbered) row.insertCell().textContent = group.life_number;
      const label = row.insertCell();
      label.append(button(group.label,()=>browse({
        field:'species_branch',op:'exact',value:group.identity,label:group.label,workspace_id:null,
      })));
      if (group.scientific_name !== group.label) label.append(node('em',group.scientific_name));
      if (group.ebird_split) {
        label.append(node('div','Review identification · eBird lists ' + group.ebird_split.join(' and ')));
      }
      if (codes) abaCell(row.insertCell(),group,codes);
      row.insertCell().textContent = group.total.toLocaleString();
      row.insertCell().textContent = group.first_seen?.slice(0,10) || 'Unknown';
      row.insertCell().textContent = group.last_seen?.slice(0,10) || 'Unknown';
      row.insertCell().textContent = group.locations?.join(', ') || '—';
    }
    more.hidden = body.rows.length >= batch.card_total || !batch.groups.length;
  }
  append(data);
  results.append(wrap,more);
  if (!pageSize) results.append(node('p',abaEmptyLine()));
}

/** @param {Data} scope @param {AbortSignal} signal @param {Browse} browse */
async function explorer(scope,signal,browse) {
  const panel = node('div','Loading taxonomy…');
  panel.id = 'tab-explorer';
  results.append(panel);
  const {mountExplorer} = await lifeExplorer();
  if (!signal.aborted) await mountExplorer(panel,scope,signal,(identity,label,uncounted) =>
    browse(uncounted ? {field:'life_list_uncounted',op:'is',value:identity,label}
      : {field:'keyword_identity',op:'equals',value:identity,label}));
}

/** @param {Data} data @param {Data} scope @param {AbortSignal} signal @param {Browse} browse @param {()=>void} refresh */
export function lifeControls(data,scope,signal,browse,refresh) {
  const summary = el('toolSummary');
  // The export and the album comparison read the whole checklist, whatever the code filter shows.
  const count = (data.species_total ?? data.card_total).toLocaleString();
  const tools = node('div','','lv-life-tools');
  const modes = node('div','','lv-life-modes');
  for (const view of ['Photos','Checklist','Explorer']) {
    const tab = button(view, () => {
      if (view === 'Photos') return location.assign('/highlights?resume=species');
      if (mode === view) return;
      mode = view;
      refresh();
    });
    tab.setAttribute('aria-pressed', String(view === mode));
    modes.append(tab);
  }
  tools.append(modes);
  if (compareSpecies(tools,scope,lifeOrdering(),signal,browse,refresh)) {
    summary.append(tools);
    return true;
  }
  if (mode !== 'Explorer') {
    const sort = select('Species order',[
      ['name','Name (A–Z)'],['first','Life order (oldest first)'],['latest','Last seen'],['count','Most photos'],
      ...abaSortOptions(data.aba_checklist),
    ]);
    sort.value = order;
    sort.addEventListener('change', () => { order = sort.value; refresh(); });
    const labels = select('Species names',[
      ['common','Common names'],['scientific','Scientific names'],['ebird','eBird (verified matches)'],
    ]);
    labels.value = names;
    labels.addEventListener('change', () => { names = labels.value; refresh(); });
    tools.append(sort,labels,...abaControls(data.aba_checklist,refresh));
  }
  const download = button('Export Life List…',()=>exportChecklist(scope,names,count,signal),'lv-primary');
  download.disabled = !(data.species_total ?? data.card_total);
  tools.append(download);
  summary.append(tools,node('span',mode === 'Explorer' ? count + ' confirmed species in this view' : abaCountLine(data)));
  if (mode === 'Explorer') void explorer(scope,signal,browse).catch(failure);
  else if (mode === 'Checklist') checklist(data,scope,signal,browse);
  return mode !== 'Photos';
}
