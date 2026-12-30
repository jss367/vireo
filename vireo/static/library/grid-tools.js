import {button,dialog,dismissMenu,el,failure,modal,node,panel,panelSignal,select} from './controls.js';
import {auditLegend,markAudit,openRuleEditor,request} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {Record<string,number>} Counts */

// Use UTC throughout. These are camera dates, not instants in the computer's time zone.
/** @param {string} year @param {Counts} days @param {Data} audits @param {(day:string)=>void} choose */
function months(year,days,audits,choose) {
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
        markAudit(cell,day,count,audits[day]);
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
  const {days,audits} = await request('library/resolve',{...scope,calendar:true},signal);
  if (signal.aborted) return;
  const years = [...new Set(Object.keys(days).map(day=>day.slice(0,4)))].sort().reverse();
  if (!years.length) return modal.append(node('p','No photos with capture dates in this view.'));
  const year = select('Capture year',years.map(y=>[y,y]));
  const body = node('div');
  const draw = () => body.replaceChildren(months(year.value,days,audits,choose));
  year.addEventListener('change',draw);
  modal.append(year,node('p','Stronger color means more photos. Choose a day to narrow this view.'),auditLegend(),body);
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
export async function smartCollections(open, query = '', focusId = 0, includeFixed = false) {
  panel('Manage smart collections');
  const signal = panelSignal();
  const rows = await request('collections',undefined,signal);
  if (signal.aborted) return;
  const find = node('input');
  find.type = 'search';
  find.placeholder = 'Find a smart collection';
  find.setAttribute('aria-label',find.placeholder);
  const list = node('div');
  find.value = query;
  const all = node('input');
  all.type = 'checkbox';
  const label = node('label');
  label.append(all,' Include fixed collections');
  /** @param {BrowseCollection|null} row */
  function edit(row) {
    dialog.close();
    void openRuleEditor(row,document.getElementById('manageCollections'),saved=>{
      smartCollections(open,saved ? '' : find.value,row?.id,all.checked).catch(failure);
    }).catch(failure);
  }
  modal.append(find,button('New smart collection…',()=>edit(null)),label,list);
  function draw() {
    list.replaceChildren();
    for (const row of rows) {
      if ((!all.checked && row.can_add_photos) || !row.name.toLowerCase().includes(find.value.trim().toLowerCase())) continue;
      const group = node('section');
      group.setAttribute('aria-label',row.name);
      const actions = node('div','','lv-tools');
      group.append(node('strong',row.name),actions);
      if (row.count_error) actions.append(node('span','Rules unavailable'));
      else {
        if (typeof row.photo_count === 'number') actions.append(node('small',row.photo_count.toLocaleString() +
          (row.photo_count === 1 ? ' photo' : ' photos')));
        actions.append(button('Browse photos',()=>open(row.id)));
      }
      if (row.has_visual) actions.append(node('small','Includes a visual search'));
      if (!row.count_error && !row.has_visual && !row.visual_json) {
        const locations = node('details');
        locations.append(node('summary','Location tools'),
          button('Name locations from GPS',()=>reviewLocations(row.id,false)),
          button('Group missing GPS by time',()=>reviewLocations(row.id,true)));
        group.append(locations);
      }
      if (!row.can_add_photos) {
        const editButton = button('Edit rules…',()=>edit(row));
        editButton.dataset.collection = row.id;
        actions.append(editButton);
      }
      actions.append(button('Rename…',()=>rename(row)),button('Duplicate',async()=>{
        await request('collections/' + row.id + '/duplicate',{});
        if (!signal.aborted) await smartCollections(open,find.value,0,all.checked);
      }),button('Delete…',()=>remove(row)));
      list.append(group);
    }
    if (!list.childElementCount) list.append(node('p',find.value ? 'No matches.' : 'No smart collections.'));
  }
  /** @param {BrowseCollection} row */
  function rename(row) {
    const name = node('input');
    name.value = row.name;
    name.setAttribute('aria-label','Collection name');
    const save = button('Rename',async()=>{
      if (!name.value.trim()) return name.focus();
      await window.safeFetch('/api/collections/' + row.id,{method:'PUT',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({name:name.value.trim()})});
      if (!signal.aborted) await smartCollections(open,'',row.id,all.checked);
    });
    modal.replaceChildren(node('h2','Rename collection'),name,save,button('Cancel',back));
    name.select();
  }
  function back() { return smartCollections(open,find.value,0,all.checked); }
  /** @param {BrowseCollection} row */
  function remove(row) {
    const cancel = button('Cancel',back);
    modal.replaceChildren(node('h2','Delete “' + row.name + '”?'),node('p','Photos and files will stay in your library.'),
      cancel,button('Delete collection',async()=>{
        await window.safeFetch('/api/collections/' + row.id,{method:'DELETE'});
        if (!signal.aborted) await back();
      }));
    cancel.focus();
  }
  all.checked = includeFixed;
  all.addEventListener('change',draw);
  find.addEventListener('input',draw);
  draw();
  const opener = list.querySelector('[data-collection="' + focusId + '"]');
  if (opener instanceof HTMLElement) opener.focus();
  else find.focus();
}

/** @param {number} id @param {boolean} time */
function reviewLocations(id,time) {
  try { sessionStorage.setItem('vireoLocationReviewReturn',location.href); }
  catch { /* Location review still uses the collection from the URL. */ }
  location.assign('/locations/review?collection_id=' + id + (time ? '&mode=time' : ''));
}

// Keep one set of inputs, including their persisted values and listeners.
// Only Browse needs the full row. In a preview grid the task comes first.
const options = /** @type {HTMLDetailsElement} */ (el('gridOptions'));
dismissMenu(options);
/** @param {string} tool @param {boolean} photos */
export function gridControls(tool,photos) {
  const settings = el('gridSettings');
  const size = el('sizeLabel');
  const order = [el('viewSort'),el('viewGroup'),el('stackLabel')];
  const browse = tool === 'browse';
  if (browse && settings.contains(size)) {
    el('saveView').before(size);
    options.before(...order);
  } else if (!browse && !settings.contains(size)) settings.append(size,...order);
  size.hidden = !photos && tool !== 'keywords';
  for (const field of order) field.hidden = !photos;
  options.hidden = browse || size.hidden;
  if (options.hidden) options.open = false;
}
