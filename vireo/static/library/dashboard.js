// Keep the annual rollup immediately usable while the stage counts load.
import {button, node, results, select} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {(rule:Data)=>void} Browse */

/** @type {[string,string][]} */
const stages = [
  ['thumbnail','Thumbnails'], ['working_copy','Working copies'], ['detected','Subject detected'],
  ['classified','Species prediction'], ['mask','Subject masks'], ['eye','Eye location'],
  ['subject_sharpness','Subject sharpness'], ['bg_sharpness','Background sharpness'],
  ['quality','Quality scores'], ['burst','Burst membership'], ['dino_embedding','Subject embeddings'],
  ['label_embedding','Search embeddings'], ['file_hash','File hashes'], ['phash','Perceptual hashes'],
  ['timestamp','Capture time'], ['exif','Camera metadata'], ['gps','Camera GPS'], ['rating','Star rating'],
];

/** @param {Data[]} rows @param {string} key */
function count(rows,key) {
  return rows.reduce((sum, row) => sum + row[key], 0);
}

/** @param {number} n @param {number} total */
function percent(n,total) {
  return total ? (n / total).toLocaleString(undefined,{style:'percent', maximumFractionDigits:1}) : '—';
}

/** @param {string} label @param {number} n @param {number} total @param {()=>void} [run] */
function bar(label,n,total,run) {
  const row = run ? button('',run,'lv-stat') : node('div','','lv-stat');
  const track = node('span','','lv-meter');
  const ratio = total ? n / total : 0;
  const fill = node('span');
  fill.style.width = (ratio * 100) + '%';
  track.append(fill);
  row.title = label + ' · ' + n.toLocaleString() + ' of ' + total.toLocaleString();
  row.append(node('span',label), track, node('strong',n.toLocaleString()), node('span',percent(n,total)));
  return row;
}

/** @param {Data[]} folders @param {Browse} browse */
function folderBreakdown(folders,browse) {
  const section = node('section','','lv-insight');
  const field = select('Coverage by folder', stages);
  field.value = 'quality';
  const head = node('div','','lv-insight-head');
  head.append(node('h3','By folder'), field);
  const list = node('div');
  section.append(head,node('p','Choose a folder to browse its matching photos. Counts exclude subfolders.'),list);
  let limit = 15;
  function render() {
    list.replaceChildren();
    for (const folder of folders.slice(0, limit)) {
      const name = folder.name || folder.path;
      const row = bar(name, folder[field.value], folder.total, () =>
        browse({field:'direct_folder',op:'exact',value:folder.folder_id,workspace_id:null,label:name}));
      row.title = folder.path + ' · ' + row.title;
      row.setAttribute('aria-label','Browse ' + name + ' · ' + folder.total.toLocaleString() + ' photos');
      list.append(row);
    }
    if (limit < folders.length) list.append(button('More folders', () => { limit += 50; render(); }));
  }
  field.addEventListener('change', render);
  render();
  return section;
}

/** @param {Data} row @param {string} key @param {number} total @param {Browse} browse */
function chartRow(row,key,total,browse) {
  if (key === 'months') {
    const go = /^\d{4}-(0[1-9]|1[0-2])$/.test(row.month)
      ? () => browse({field:'capture_period',op:'under',value:row.month,workspace_id:null}) : undefined;
    const label = go ? new Date(row.month + '-01T00:00:00Z').toLocaleDateString(undefined,
      {month:'short', year:'numeric', timeZone:'UTC'}) : row.month || 'Unknown';
    return bar(label,row.count,total,go);
  }
  if (key === 'hours') return bar(String(row.hour).padStart(2,'0') + ':00', row.count,total);
  if (key === 'quality') {
    const value = row.bucket / 10;
    const label = value < 0 ? 'Unscored' : value.toFixed(1) + (value < 1 ? '–' + (value + .1).toFixed(1) : '+');
    return bar(label,row.count,total);
  }
  if (key === 'ratings') {
    const label = row.rating ? row.rating + (row.rating === 1 ? ' star' : ' stars') : 'Unrated';
    return bar(label,row.count,total,()=>browse({field:'rating',op:'is',value:row.rating || 0}));
  }
  if (key === 'flags') {
    const label = row.flag === 'flagged' ? 'Picked' : row.flag === 'rejected' ? 'Rejected' : 'Unflagged';
    return bar(label,row.count,total,()=>browse({field:'flag',op:'is',value:row.flag || 'none'}));
  }
  const label = row.label || row.name;
  return bar(label,row.total ?? row.photo_count,total,
    ()=>browse({field:'keyword_identity',op:'equals',value:row.identity,label}));
}

/** @param {Data} data @param {number} total @param {Data} scope @param {AbortSignal} signal @param {Browse} browse */
function breakdown(data,total,scope,signal,browse) {
  const section = node('section','','lv-insight lv-distribution');
  const selectBy = select('Photo breakdown',[
    ['months','Capture month'], ['hours','Capture hour'], ['ratings','Star rating'], ['flags','Flag'],
    ['quality','Quality score'], ['species','Top confirmed species'], ['keywords','Top keywords'],
  ]);
  /** @type {Record<string,Data[]>} */
  const series = {
    months:data.photos_by_month.reverse(), hours:data.photos_by_hour, ratings:data.rating_distribution.reverse(),
    flags:data.flag_distribution, quality:data.quality_distribution, keywords:data.top_keywords,
  };
  const head = node('div','','lv-insight-head');
  const chart = node('div','','lv-breakdown');
  head.append(node('h3','Breakdown'),selectBy);
  section.append(head,chart);
  async function draw() {
    const key = selectBy.value;
    if (key === 'species' && !series.species) {
      chart.textContent = 'Counting species…';
      try {
        const page = await request('library/resolve',{...scope,tool:'life-list',life_order:'count',size:30},signal);
        series.species = page.groups;
      } catch (error) {
        if (!signal.aborted && key === selectBy.value) {
          chart.replaceChildren(node('p',error instanceof Error ? error.message : 'Could not load species.'),
            button('Retry',draw));
        }
        return;
      }
    }
    if (signal.aborted || key !== selectBy.value) return;
    chart.replaceChildren();
    for (const row of series[key] || []) chart.append(chartRow(row,key,total,browse));
    if (!chart.childElementCount) chart.append(node('p','No matching data in this view.'));
    chart.scrollTop = 0;
  }
  selectBy.addEventListener('change',draw);
  void draw();
  return section;
}

/** @param {Data[]} folders @param {number} total */
function analysis(folders,total) {
  const panel = node('section','','lv-insight');
  const head = node('div','','lv-insight-head');
  head.append(node('h3','Analysis coverage'),node('span',total.toLocaleString() + ' available'));
  panel.append(head);
  if (!total) {
    panel.append(node('p','No available photos to analyze in this view.'));
    return panel;
  }
  const more = node('details');
  more.append(node('summary','More stages and metadata'));
  for (const [key,label] of stages) {
    const target = ['detected','classified','mask','eye','quality'].includes(key) ? panel : more;
    target.append(bar(label, count(folders,key), total));
  }
  panel.append(more,node('p','Some stages only apply to photos with a subject.'));
  return panel;
}

/** @param {HTMLElement} charts @param {number} inventory @param {HTMLElement} region @param {Data} scope @param {AbortSignal} signal @param {Browse} browse */
async function coverage(charts,inventory,region,scope,signal,browse) {
  charts.textContent = 'Checking analysis coverage…';
  try {
    const data = await request('library/resolve',{...scope,dashboard_coverage:true},signal);
    if (signal.aborted) return;
    const folders = /** @type {Data[]} */ (data.folders);
    const total = count(folders,'total');
    charts.replaceChildren(breakdown(data.charts,inventory,scope,signal,browse),analysis(folders,total));
    if (total) region.replaceChildren(folderBreakdown(folders,browse));
  } catch (error) {
    if (signal.aborted) return;
    charts.replaceChildren(node('p',error instanceof Error ? error.message : 'Could not load coverage.'),
      button('Retry coverage', () => coverage(charts,inventory,region,scope,signal,browse)));
  }
}

/** @param {Data[]} rows @param {Browse} browse */
function yearsTable(rows,browse) {
  const years = node('section','','lv-insight lv-years');
  const scroll = node('div','','lv-insight-scroll');
  const table = node('table');
  const header = table.createTHead().insertRow();
  for (const label of ['Year','Photos','Available','Picks','4+ stars','Place tagged','Identified']) {
    header.append(node('th',label));
  }
  const body = table.createTBody();
  for (const row of rows) {
    const line = body.insertRow();
    line.insertCell().append(row.year === 'Unknown' ? row.year : button(row.year, () =>
      browse({field:'capture_period',op:'under',value:row.year,workspace_id:null})));
    for (const key of ['total','available','picks','rated','places','identified']) {
      line.insertCell().textContent = row[key].toLocaleString();
    }
  }
  scroll.append(table);
  years.append(node('h3','Capture years'),scroll);
  return years;
}

const icons = {
  total:'M6 17V3h15v14z M6 14l5-5 4 4 2-2 4 4 M3 7v14h14 M16 7h.1',
  picks:'M5 21V4Q8 1 12 4T20 4V14Q16 17 12 14T5 14',
  rated:'M12 2l3 6.6 7 .9-5.2 5 1.3 7.2-6.1-3.5-6.1 3.5 1.3-7.2-5.2-5 7-.9Z',
  identified:'M3 21 16 8M6 18v-6l8-8a4.25 4.25 0 0 1 6 6l-3 3h-4l2 2-3 3Z',
  places:'M19 10c0 5-7 12-7 12S5 15 5 10a7 7 0 1 1 14 0M15 10a3 3 0 1 1-6 0 3 3 0 1 1 6 0',
};

/** @param {keyof typeof icons} key @param {string} label @param {number} n @param {number} total @param {()=>void} run */
function metric(key,label,n,total,run) {
  const item = button('',run,'lv-metric');
  const caption = node('span',label);
  const icon = document.createElementNS('http://www.w3.org/2000/svg','svg');
  icon.setAttribute('viewBox','0 0 24 24');
  icon.setAttribute('aria-hidden','true');
  const path = document.createElementNS(icon.namespaceURI,'path');
  path.setAttribute('d',icons[key]);
  icon.append(path);
  caption.prepend(icon);
  item.append(caption,node('strong',n.toLocaleString()));
  if (key !== 'total') item.append(node('span',percent(n,total)));
  item.title = 'Browse ' + n.toLocaleString() + (n === 1 ? ' matching photo' : ' matching photos');
  return item;
}

/** @param {Data} data @param {Browse} browse @param {()=>void} all */
function overview({years,total},browse,all) {
  const panel = node('section','','lv-overview');
  panel.setAttribute('aria-label','Photos in this view');
  const metrics = node('div','','lv-metrics');
  const identified = count(years,'identified'), places = count(years,'places');
  metrics.append(
    metric('total','Photos in this view',total,total,all),
    metric('picks','Picked',count(years,'picks'),total,()=>browse({field:'flag',op:'is',value:'flagged'})),
    metric('rated','4+ stars',count(years,'rated'),total,()=>browse({field:'rating',op:'>=',value:4})),
    metric('identified','With species ID',identified,total,()=>browse({field:'has_species',op:'is',value:true})),
    metric('places','Place tagged',places,total,()=>browse({field:'has_location_keyword',op:'is',value:true})));
  panel.append(metrics);
  const gaps = node('div','','lv-gaps');
  /** @param {number} n @param {string} label @param {string} field */
  function gap(n,label,field) {
    if (!n) return;
    const action = button('',()=>browse({field,op:'is',value:false}));
    action.append(node('strong',n.toLocaleString()),(n === 1 ? ' photo missing ' : ' photos missing ') + label);
    gaps.append(action);
  }
  gap(total-identified,'species identification','has_species');
  gap(total-places,'a place tag','has_location_keyword');
  if (gaps.childElementCount) panel.append(gaps);
  return panel;
}

/** @param {Data[]} samples @param {(id:number)=>string} media @param {(id:number)=>Promise<void>} detail */
function filmstrip(samples,media,detail) {
  const strip = node('div','','lv-filmstrip');
  for (const {id,filename} of samples) {
    const tile = button('',()=>detail(id));
    const image = node('img');
    image.alt = filename;
    image.addEventListener('error',()=>tile.remove());
    image.src = media(id);
    tile.title = filename;
    tile.append(image);
    strip.append(tile);
  }
  return strip;
}

/** @param {Data} data @param {Data} scope @param {AbortSignal} signal @param {Browse} browse
 * @param {(id:number)=>string} media @param {(id:number)=>Promise<void>} detail @param {()=>void} all */
export function showDashboard(data,scope,signal,browse,media,detail,all) {
  results.className = 'lv-dashboard';
  const photos = overview(data,browse,all);
  photos.prepend(filmstrip(data.samples,media,detail));
  const charts = node('div','','lv-insight-grid');
  const folders = node('div');
  const inventory = button('Classification inventory · whole library',()=>location.assign('/dashboard#classInvSection'),'lv-inventory');
  results.append(photos);
  if (data.total) {
    results.append(charts,yearsTable(data.years,browse),folders);
    void coverage(charts,data.total,folders,scope,signal,browse);
  } else {
    results.append(node('p','No photos in this view. Try changing the search or filters.'));
  }
  results.append(inventory);
}
