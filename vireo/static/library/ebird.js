// Cornell reads stay separate from the local Library export and upload marks.
import {button, dialog, dialogGeneration, entry, modal, node, panel, panelSignal, results, select} from './controls.js';
import {jobSettings} from './job-settings.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {(rule:Data)=>void} Browse */
/** @type {Record<string,string>} */
const labels = {
  ready:'Matched', review:'Needs review', unavailable:'No eligible photo in range',
  missing:'No match in this view', local:'No checklist match', split:'Check taxonomy',
  other:'Not matched to a species', marked:'Marked uploaded',
};

/** @param {string} text @param {string} href */
function link(text, href) {
  const a = node('a',text);
  a.href = href;
  a.target = '_blank';
  a.rel = 'noopener noreferrer';
  return a;
}

/** @param {Data} source @param {AbortSignal} signal @param {Browse} browse */
export function ebirdChecklist(source,signal,browse) {
  const form = node('div','','lv-life-tools lv-ebird');
  const id = entry('Checklist URL or S number');
  const key = entry('Personal eBird API key');
  key.type = 'password';
  key.autocomplete = 'off';
  const radius = entry('Radius in kilometers','3');
  radius.type = 'number';
  radius.min = '1';
  radius.max = '100';
  const run = button('Compare checklist',compare,'lv-primary');
  const status = node('p');
  status.setAttribute('role','status');
  const list = node('section');
  const help = node('p','Paste one checklist from your trip. Vireo sends only your API key and eBird lookup identifiers to Cornell. The key is not saved. ');
  help.append(link('Get an API key','https://ebird.org/api/keygen'));
  form.append(id,key,node('span','Radius'),radius,'km',run);
  results.replaceChildren(form,help,status,list);
  let sequence = 0;
  for (const field of [id,key,radius]) field.addEventListener('input', () => {
    sequence++;
    run.disabled = false;
    status.textContent = '';
    list.replaceChildren();
  });
  async function compare() {
    if (run.disabled || signal.aborted) return;
    if (!id.value.trim() || !key.value.trim() || !radius.value || !radius.validity.valid) {
      status.textContent = 'Enter a checklist, your API key and a radius of 1 to 100 km.';
      return;
    }
    const current = ++sequence;
    run.disabled = true;
    status.textContent = 'Reading observations and comparing photos in this view…';
    list.replaceChildren();
    try {
      const data = await request('ebird/compare',{
        library_source:source,checklist:id.value.trim(),radius:Number(radius.value),
      },signal,{'X-eBirdApiToken':key.value.trim()});
      if (signal.aborted || current !== sequence) return;
      const visit = data.timed ? data.start.replace('T',' ') + ' to ' + data.end.replace('T',' ') :
        data.start.slice(0,10) + ' · Whole day, check times';
      const area = data.located ? 'Within ' + data.radius + ' km or no photo GPS' : 'Checklist location unavailable, check all locations';
      status.replaceChildren(link(data.checklist,'https://ebird.org/checklist/' + data.checklist), ' · ' + data.place +
        ' · ' + visit + ' (local) · ' + area);
      show(list,data,source,signal,browse);
    } catch (error) {
      if (!signal.aborted && current === sequence) status.textContent = error instanceof Error ? error.message : 'Comparison failed.';
    } finally {
      if (current === sequence) run.disabled = false;
    }
  }
}

/** @param {Data} row */
function selectable(row) {
  return !row.mark && (row.state === 'ready' || row.state === 'review');
}

/** @param {Data} row @param {Data} data @param {Browse} browse @param {HTMLTableRowElement} line */
function describe(row,data,browse,line) {
  const name = line.insertCell();
  if (row.identity) name.append(button(row.label,()=>browse({
    field:'species_branch',op:'exact',value:row.identity,label:row.label,workspace_id:null,
  })));
  else name.textContent = row.label;
  if (row.scientific_name) name.append(node('em',row.scientific_name));
  const state = line.insertCell();
  state.textContent = labels[row.mark ? 'marked' : row.state] ?? row.state;
  if (row.mark) state.append(node('small',row.mark_filename));
  if (row.state === 'review' && !row.mark) {
    const reasons = [!data.timed && 'Whole day',row.meters == null && 'No distance',row.tied && 'Tied'];
    state.append(node('small',reasons.filter(Boolean).join(' · ')));
  }
  const photo = line.insertCell();
  if (!row.photo_id) return;
  const image = node('img');
  image.loading = 'lazy';
  image.alt = '';
  image.src = '/api/library/media/' + data.catalog + '/' + row.photo_id + '/thumbnail';
  const distance = row.meters == null ? 'Distance unknown' : row.meters + ' m';
  const open = button('',()=>{
    panel(row.label + ' · ' + row.filename);
    const large = node('img','','lv-ebird-preview');
    large.alt = row.filename;
    large.src = '/api/library/media/' + data.catalog + '/' + row.photo_id + '/preview?size=1920';
    modal.append(large,node('p',row.timestamp.replace('T',' ') + ' · ' + distance));
  });
  open.setAttribute('aria-label','Preview ' + row.filename);
  open.append(image);
  photo.append(open,node('span',row.filename + ' · ' + row.timestamp.slice(11,19) + ' · ' + distance));
}

/** @param {HTMLElement} list @param {Data} data @param {Data} source @param {AbortSignal} signal @param {Browse} browse */
function show(list,data,source,signal,browse) {
  const rows = /** @type {Data[]} */ (data.rows);
  const selected = new Set();
  const used = new Set(rows.filter(r=>r.mark).map(r=>r.mark_photo_id));
  /** @param {Data} row */
  function available(row) {
    return selectable(row) && !used.has(row.photo_id);
  }
  const pending = new Set();
  const tools = node('div','','lv-life-tools');
  const filter = select('eBird comparison status',[['','All entries'],...Object.entries(labels)]);
  const sheet = node('div','','lv-insight-scroll');
  const info = {catalog:data.catalog,checklist:data.checklist};
  const review = button('Review export…',()=>reviewExport(source,info,rows.filter(r=>selected.has(r))),'lv-primary');
  const toggle = button('Select matched',() => {
    const ready = rows.filter(row=>row.state === 'ready' && available(row) && visible(row));
    const clear = selected.size > 0;
    selected.clear();
    if (!clear) for (const row of ready) choose(row);
    draw();
  });
  const note = node('p','Check the birds, times and locations before exporting. One photo can represent only one primary species. Upload marks are local and apply to this checklist.');
  /** @param {Data} row */
  function visible(row) {
    return !filter.value || filter.value === (row.mark ? 'marked' : row.state);
  }
  function update() {
    review.disabled = !selected.size || pending.size > 0;
    toggle.disabled = !selected.size && !rows.some(r=>visible(r) && available(r) && r.state === 'ready');
    review.textContent = selected.size ? 'Review ' + selected.size + ' selected…' : 'Review export…';
    toggle.textContent = selected.size ? 'Clear selection' : 'Select matched';
  }
  /** @param {Data} row */
  function choose(row) {
    if (![...selected].some(other=>other.photo_id === row.photo_id)) selected.add(row);
  }
  for (const row of rows) if (available(row) && row.state === 'ready') choose(row);
  function draw() {
    const table = node('table','','lv-checklist lv-album lv-ebird-table');
    const head = table.createTHead().insertRow();
    for (const title of ['Export','Species','Comparison','Suggested photo','Upload history']) head.append(node('th',title));
    const body = table.createTBody();
    const boxes = new Map();
    for (const row of rows) {
      if (!visible(row)) continue;
      const line = body.insertRow();
      const pick = line.insertCell();
      if (available(row)) {
        const box = node('input');
        box.type = 'checkbox';
        boxes.set(row,box);
        box.checked = selected.has(row);
        box.setAttribute('aria-label','Export ' + row.label);
        box.addEventListener('change',()=>{
          if (box.checked) {
            for (const other of selected) if (other.photo_id === row.photo_id) selected.delete(other);
            selected.add(row);
          } else selected.delete(row);
          for (const [item,field] of boxes) field.checked = selected.has(item);
          update();
        });
        pick.append(box);
      } else if (selectable(row)) pick.textContent = 'Photo already marked';
      describe(row,data,browse,line);
      const history = line.insertCell();
      if (row.mark || available(row)) {
        const mark = button(row.mark ? 'Clear mark' : 'Mark uploaded',async () => {
          if (mark.disabled || !mark.isConnected) return;
          pending.add(row);
          mark.disabled = true;
          update();
          try {
            const result = await request('ebird/mark',{...info,row},signal);
            if (result.mark) {
              row.mark_photo_id = row.photo_id;
              row.mark_filename = row.filename;
              used.add(row.photo_id);
              for (const item of selected) if (item.photo_id === row.photo_id) selected.delete(item);
            } else used.delete(row.mark_photo_id);
            row.mark = result.mark;
          } finally {
            pending.delete(row);
            if (!signal.aborted && sheet.isConnected) draw();
          }
        });
        mark.disabled = pending.has(row);
        history.append(mark);
      }
    }
    sheet.replaceChildren(body.rows.length ? table : node('p','No entries in this category.'));
    update();
  }
  filter.addEventListener('change',()=>{ selected.clear(); draw(); });
  tools.append(node('strong',rows.filter(r=>r.code).length + ' eBird entries'),filter,toggle,review);
  list.append(tools,note,sheet);
  draw();
}

/** @param {Data} source @param {Data} info @param {Data[]} photos */
async function reviewExport(source,info,photos) {
  if (!photos.length) return;
  const seq = panel('Review eBird JPEGs');
  const targets = {...source,action:'export',selection:photos.map(row=>row.photo_id)};
  const data = await request('library/preview',targets,panelSignal());
  if (seq !== dialogGeneration || !dialog.open) return;
  if (data.blocked || !data.token || data.count !== photos.length) throw new Error('Refresh the checklist before exporting.');
  modal.append(node('p',info.checklist + ' · Local JPEGs only. Quality may be lowered to stay under 20 MB. Review location metadata before sharing.'),
    node('p',photos.map(p=>p.label).join(' · ')));
  return jobSettings('export',data,undefined,targets,{ebird:{...info,photos}});
}
