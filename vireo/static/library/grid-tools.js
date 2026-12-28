import {button,modal,node,panel,panelSignal,select} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {Record<string,number>} Counts */

// Use UTC throughout. These are camera dates, not instants in the computer's time zone.
/** @param {string} year @param {Counts} days @param {(day:string)=>void} choose */
function months(year,days,choose) {
  const grid = node('div','','lv-months');
  const maximum = Object.entries(days).reduce((max,[day,n]) => day.startsWith(year) ? Math.max(max,n) : max,1);
  const date = new Date(year + '-01-01T00:00:00Z');
  while (date.toISOString().startsWith(year)) {
    const month = node('section');
    grid.append(month);
    month.append(node('h3',date.toLocaleString(undefined,{month:'long',timeZone:'UTC'})));
    for (const label of ['Su','Mo','Tu','We','Th','Fr','Sa']) month.append(node('span',label));
    const index = date.getUTCMonth();
    while (date.getUTCMonth() === index) {
      const day = date.toISOString().slice(0,10);
      const count = days[day];
      const label = String(date.getUTCDate());
      const cell = count ? button(label,()=>choose(day)) : node('span',label);
      if (count) {
        cell.dataset.date = day;
        cell.title = day + ' · ' + count.toLocaleString() + (count === 1 ? ' photo' : ' photos');
        cell.setAttribute('aria-label',cell.title);
        cell.style.setProperty('--heat',Math.round(15 + 50 * Math.sqrt(count / maximum)) + '%');
      }
      if (label === '1') cell.style.gridColumnStart = String(date.getUTCDay()+1);
      month.append(cell);
      date.setUTCDate(date.getUTCDate()+1);
    }
  }
  return grid;
}

/** @param {Data} scope @param {(day:string)=>void} choose */
export async function calendar(scope,choose) {
  panel('Calendar heatmap');
  const signal = panelSignal();
  const {days} = await request('library/resolve',{...scope,calendar:true},signal);
  if (signal.aborted) return;
  const years = [...new Set(Object.keys(days).map(day=>day.slice(0,4)))].sort().reverse();
  if (!years.length) return modal.append(node('p','No photos with capture dates in this view.'));
  const year = select('Capture year',years.map(y=>[y,y]));
  const body = node('div');
  const draw = () => body.replaceChildren(months(year.value,days,choose));
  year.addEventListener('change',draw);
  modal.append(year,node('p','Stronger color means more photos. Choose a day to narrow this view.'),body);
  draw();
}

// Match object-fit: contain, including the margins around portraits. The
// browser recomputes this transform when the user resizes the grid.
/** @param {HTMLElement} preview @param {HTMLImageElement} image @param {Data} row */
export function drawDetections(preview,image,row) {
  preview.querySelector('svg')?.remove();
  if (!row.detections?.length || (window.vireoPhotoIsRawJpegPair(row) && window._vireoPairSource(row.id) !== 'raw')) return;
  const ns = 'http://www.w3.org/2000/svg';
  const overlay = document.createElementNS(ns,'svg');
  overlay.setAttribute('viewBox','0 0 ' + image.naturalWidth + ' ' + image.naturalHeight);
  overlay.setAttribute('class','lv-detections');
  for (const box of row.detections) {
    if (![box.x,box.y,box.w,box.h].every(Number.isFinite)) continue;
    const rect = document.createElementNS(ns,'rect');
    for (const [field,value] of Object.entries({x:box.x,y:box.y,width:box.w,height:box.h})) {
      rect.setAttribute(field,value * 100 + '%');
    }
    const title = document.createElementNS(ns,'title');
    title.textContent = (box.category || 'Subject') + (box.confidence == null ? '' : ' ' + Math.round(box.confidence*100) + '%');
    rect.append(title);
    overlay.append(rect);
  }
  preview.append(overlay);
}

/** @param {(id:number)=>void} open */
export async function smartCollections(open) {
  panel('Manage smart collections');
  const signal = panelSignal();
  const rows = await request('collections',undefined,signal);
  if (signal.aborted) return;
  const find = node('input');
  find.type = 'search';
  find.placeholder = 'Find a smart collection';
  find.setAttribute('aria-label',find.placeholder);
  const list = node('div');
  const more = node('a','All collections and advanced tools…');
  more.href = '/browse?panel=collections#collectionList';
  modal.append(find,list,more);
  function draw() {
    list.replaceChildren();
    for (const row of rows) {
      if (row.can_add_photos || !row.name.toLowerCase().includes(find.value.trim().toLowerCase())) continue;
      const group = node('section');
      group.setAttribute('aria-label',row.name);
      const actions = node('div','','lv-tools');
      group.append(node('strong',row.name),actions);
      if (row.count_error) actions.append(node('span','Rules unavailable'));
      else actions.append(button('Browse photos',()=>open(row.id)));
      // The existing rule editor only understands metadata. Do not let a
      // metadata-only save silently remove the visual clause.
      if (row.has_visual) actions.append(node('small','Includes a visual search'));
      else actions.append(button('Edit rules…',()=>location.assign('/browse?panel=collections&edit_rules=' + row.id)));
      list.append(group);
    }
    if (!list.childElementCount) list.append(node('p',find.value ? 'No matches.' : 'No smart collections.'));
  }
  find.addEventListener('input',draw);
  draw();
  find.focus();
}
