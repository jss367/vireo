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

/** @param {string} label @param {number} n @param {number} total @param {()=>void} [run] */
function bar(label,n,total,run) {
  const row = run ? button('',run,'lv-stat') : node('div','','lv-stat');
  const track = node('span','','lv-meter');
  const ratio = total ? n / total : 0;
  const fill = node('span');
  fill.style.width = (ratio * 100) + '%';
  track.append(fill);
  row.title = label + ' · ' + n.toLocaleString() + ' of ' + total.toLocaleString();
  const share = total ? ratio.toLocaleString(undefined,{style:'percent', maximumFractionDigits:1}) : '—';
  row.append(node('span',label), track, node('strong',n.toLocaleString()), node('span',share));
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
    return bar(row.month || 'Unknown', row.count,total,go);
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
  const section = node('section','','lv-insight');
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

/** @param {HTMLElement} charts @param {number} inventory @param {HTMLElement} region @param {Data} scope @param {AbortSignal} signal @param {Browse} browse */
async function coverage(charts,inventory,region,scope,signal,browse) {
  region.textContent = 'Checking analysis coverage…';
  try {
    const data = await request('library/resolve',{...scope,dashboard_coverage:true},signal);
    if (signal.aborted) return;
    charts.replaceChildren(breakdown(data.charts,inventory,scope,signal,browse));
    const folders = /** @type {Data[]} */ (data.folders);
    const total = count(folders,'total');
    if (!total) {
      region.textContent = 'No available photos to analyze in this view.';
      return;
    }
    const panel = node('section','','lv-insight');
    panel.append(node('h3','Analysis coverage'),node('p','Results on ' + total.toLocaleString() +
      ' available photos. Some stages only apply to photos with a subject.'));
    const more = node('details');
    more.append(node('summary','More stages and metadata'));
    for (const [key,label] of stages) {
      const target = ['detected','classified','mask','eye','quality'].includes(key) ? panel : more;
      target.append(bar(label, count(folders,key), total));
    }
    panel.append(more);
    region.replaceChildren(panel,folderBreakdown(folders,browse));
  } catch (error) {
    if (signal.aborted) return;
    region.replaceChildren(node('p',error instanceof Error ? error.message : 'Could not load coverage.'),
      button('Retry coverage', () => coverage(charts,inventory,region,scope,signal,browse)));
  }
}

/** @param {Data} data @param {Data} scope @param {AbortSignal} signal @param {Browse} browse */
export function showDashboard(data,scope,signal,browse) {
  const total = data.total;
  const photos = node('section','','lv-insight');
  photos.append(node('h3','Photos in this view'),
    bar('Picked',count(data.years,'picks'),total,()=>browse({field:'flag',op:'is',value:'flagged'})),
    bar('Rated 4 or 5 stars',count(data.years,'rated'),total,()=>browse({field:'rating',op:'>=',value:4})),
    bar('Identified to species',count(data.years,'identified'),total),
    bar('Place tagged',count(data.years,'places'),total,()=>browse({field:'has_location_keyword',op:'is',value:1})),
    bar('Missing a place tag',total-count(data.years,'places'),total,
      ()=>browse({field:'has_location_keyword',op:'is',value:0})));
  const years = node('section','','lv-insight lv-years');
  const table = results.querySelector('table');
  if (table) {
    const scroll = node('div','','lv-insight-scroll');
    scroll.append(table);
    years.append(node('h3','Capture years'),scroll);
  }
  const stages = node('div','','lv-insight-grid');
  const head = node('div','','lv-insight-grid');
  const charts = node('div');
  head.append(photos,charts);
  results.append(head, years, stages);
  void coverage(charts,total,stages,scope,signal,browse);
}
