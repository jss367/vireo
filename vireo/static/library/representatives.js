// One catalog-wide inbox, independent of temporary filters in this window.
import {button, dialog, el, entry, failure, modal, node, panel, panelSignal} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */
const base = 'representatives';
/** @param {Data} row */
const ref = row => ({key:row.key,token:row.token});

/** @param {Data} row @param {string} role @param {string} mode */
function picture(row,role,mode) {
  const photo = row[role];
  const figure = node('figure');
  const caption = node('figcaption',role === 'current' ? 'Current' : 'Proposed');
  caption.append(node('span',photo.filename + ' · ' + (photo.date?.slice(0,10) || 'Date unknown')));
  const image = node('img');
  image.alt = row.species + ' · ' + photo.filename;
  const holder = node('div','','rep-frame');
  holder.append(image);
  const src = '/photos/' + photo.id;
  if (mode === 'Focus') {
    holder.classList.add('rep-focus');
    image.src = src + '/focus-crop?source=original&size=768&center=' + photo.center.join(',');
  } else if (mode === 'Original') {
    image.src = src + '/edit-preview?size=1920&recipe=%7B%7D';
  } else {
    image.src = '/api/' + base + '/' + row.key + '/' + row.token + '/' + role;
  }
  const note = node('small',mode === 'Focus' ? (photo.eye ? 'Estimated eye · original pixels' :
    'Subject center · eye unavailable') : mode === 'Original' ? 'Unedited frame' :
    (photo.automatic ? 'Suggested edit' : 'Current rendering'));
  image.addEventListener('error',() => { note.textContent = 'Preview unavailable. Check the original and run the comparison again.'; });
  figure.append(caption,holder,note);
  return figure;
}

/** @param {Data} row @param {HTMLElement} container */
function compare(row,container) {
  const controls = node('div','','lv-tools');
  const images = node('div','','rep-pair');
  const modes = ['Website','Original','Focus'];
  /** @type {Map<string, HTMLElement[]>} */
  const pairs = new Map();
  /** @param {string} mode */
  function show(mode) {
    const pair = pairs.get(mode) || [picture(row,'current',mode),picture(row,'proposed',mode)];
    pairs.set(mode,pair);
    images.replaceChildren(...pair);
    for (const img of images.querySelectorAll('img')) img.style.transform = '';
    for (const item of controls.querySelectorAll('button')) item.setAttribute('aria-pressed',String(item.textContent === mode));
    zoom.disabled = mode === 'Focus';
    zoom.value = '1';
  }
  const zoom = node('input');
  zoom.type = 'range';
  zoom.min = '1';
  zoom.max = '4';
  zoom.step = '0.1';
  zoom.setAttribute('aria-label','Zoom both photographs');
  const label = node('label','Zoom');
  label.append(zoom);
  zoom.addEventListener('input',() => {
    for (const img of images.querySelectorAll('img')) img.style.transform = 'scale(' + zoom.value + ')';
  });
  images.addEventListener('pointermove',event => {
    const frame = event.target instanceof Element ? event.target.closest('.rep-frame') : null;
    if (!frame || zoom.disabled) return;
    const box = frame.getBoundingClientRect();
    const center = (event.clientX-box.left)/box.width*100 + '% ' + (event.clientY-box.top)/box.height*100 + '%';
    for (const img of images.querySelectorAll('img')) img.style.transformOrigin = center;
  });
  controls.append(...modes.map(mode => button(mode,()=>show(mode))),label);
  show('Website');
  container.append(controls,images);
  return Promise.all([...images.querySelectorAll('img')].map(img=>img.decode()));
}

/** @param {Data} row @param {string} action */
async function decide(row,action) {
  const signal = panelSignal();
  modal.inert = true;
  try {
    await request(base+'/decide',{...ref(row),action});
    document.dispatchEvent(new Event('representatives:changed'));
    if (action === 'use' || action === 'keep') document.dispatchEvent(new Event('photo:metadatachanged'));
    if (!signal.aborted) await openReview();
  } finally {
    modal.inert = false;
  }
}

/** @param {Data[]} rows @param {HTMLElement} container */
function proposals(rows,container) {
  if (!rows.length) {
    container.append(node('p','No suggested replacements to review.'));
    return;
  }
  const picker = node('select');
  picker.setAttribute('aria-label','Species with recommendations');
  rows.forEach((r,i)=>{
    const label = r.species + ' · ' + r.proposed.filename;
    const alternate = i > 0 && rows[i-1]?.key === r.key;
    picker.add(new Option(label + (alternate ? ' (alternative)' : ''),String(i)));
  });
  const body = node('div');
  function draw() {
    const row = rows[picker.selectedIndex];
    if (!row) return;
    body.replaceChildren(node('h3',row.species));
    const rivals = rows.filter(candidate=>candidate.key === row.key);
    if (rivals.length > 1) {
      const switcher = node('div','','lv-tools');
      rivals.forEach((candidate,i)=>{
        const control = button((i ? 'Alternative' : 'Top choice') + ' · ' + candidate.proposed.filename,()=>{
          picker.selectedIndex = rows.indexOf(candidate);
          draw();
        });
        control.setAttribute('aria-pressed',String(row === candidate));
        switcher.append(control);
      });
      body.append(switcher);
    }
    body.append(node('p','The proposed photo has ' + row.reasons.join(', ') + '.' +
      (row.tradeoffs.length ? ' The current one has ' + row.tradeoffs.join(', ') + '.' : '')));
    const use = button('Use new photo',()=>decide(row,'use'),'lv-primary');
    const keep = button('Keep current',()=>decide(row,'keep'));
    use.disabled = keep.disabled = true;
    const ready = compare(row,body);
    ready.then(()=>{ use.disabled = keep.disabled = false; }).catch(()=>{
      if (use.isConnected) failure(new Error('Unable to load both website previews. Recheck the species.'));
    });
    const actions = node('div','','lv-tools');
    actions.append(use,keep,button('Check again',()=>start(row.species)),
      button('Dismiss species for now',()=>decide(row,'dismiss')));
    body.append(actions,node('small','Compared ' + row.checked + ' finalists from ' + row.total +
      ' available photos. ' + row.missed + ' could not be assessed. Choosing a photo updates Highlights. Website sharing is separate.'));
  }
  picker.addEventListener('change',draw);
  container.append(picker,body);
  draw();
}

/** @param {Data} data @param {HTMLElement} container */
function website(data,container) {
  if (data.staged) container.append(node('p','Last local website batch · ' + data.staged.path));
  else container.append(node('small','Website updates folder · ' + data.destination));
  if (!data.approved.length) return;
  const area = node('section','','rep-website');
  area.append(node('h3','Approved changes for the website'));
  /** @type {Map<HTMLInputElement,Data>} */
  const choices = new Map();
  for (const row of data.approved) {
    const line = node('div','','lv-tools');
    const check = node('input');
    check.type = 'checkbox';
    choices.set(check,row);
    const label = node('label');
    label.append(check,document.createTextNode(row.species + ' · ' + row.proposed.filename));
    line.append(label,button('Remove from batch',()=>decide(row,'discard')));
    area.append(line);
  }
  area.append(node('p','Choose up to 25 replacements. Vireo writes species names, photo IDs and JPEGs without embedded metadata to ' +
    data.destination + '. A connected website importer can send this batch for publication.'));
  area.append(button('Prepare selected website changes',async () => {
    const items = [...choices].filter(([check])=>check.checked).map(([,row])=>ref(row));
    const job = await request(base+'/stage',{items});
    await openReview(job.job_id);
  }));
  container.append(area);
}

/** @param {string} [species] */
async function start(species) {
  const job = await request(base+'/review', species ? {species} : {});
  await openReview(job.job_id);
}

/** @param {string} species @param {boolean} exclude */
async function setExclusion(species,exclude) {
  await request(base+'/exclusion',{species,exclude});
  await openReview();
}

/** @param {string} [watch] */
async function openReview(watch) {
  panel('Species photo review');
  const signal = panelSignal();
  const container = node('div','Loading recommendations…','lv-large rep-review');
  modal.append(container);
  const data = await request(base,undefined,signal);
  if (signal.aborted) return;
  const automatic = node('input');
  automatic.type = 'checkbox';
  automatic.checked = data.automatic;
  automatic.addEventListener('change',async () => {
    automatic.disabled = true;
    try { await request(base+'/automatic',{enabled:automatic.checked}); }
    catch (error) { automatic.checked = !automatic.checked; failure(error); }
    finally { automatic.disabled = false; }
  });
  const label = node('label');
  label.append(automatic,document.createTextNode('Compare affected species after Process and identification'));
  const tools = node('div','','lv-tools');
  const status = node('p');
  const name = entry('Species name');
  const single = button('Check species',()=>start(name.value.trim()));
  const exclude = button('Exclude from website',()=>setExclusion(name.value.trim(),true));
  single.disabled = exclude.disabled = true;
  name.addEventListener('input',()=>{ single.disabled = exclude.disabled = !name.value.trim(); });
  const check = button('Check whole library',()=>start());
  tools.append(name,single,exclude,check,label);
  container.replaceChildren(tools,node('small','Uses confirmed species, available originals and installed eye models. ' +
    'A full review can take hours. Vireo saves each species as it finishes. Check the whole library again to ' +
    'resume after an interruption. You can close this dialog and follow progress in Jobs.'),status);
  const last = data.last;
  if (last && !last.species) status.textContent = 'No confirmed species matched the last check.';
  else if (last) status.textContent = 'Last check · ' + last.species + ' species · ' + last.compared +
    ' finalists compared · ' + last.unavailable + ' unavailable or inconclusive';
  if (last?.reused) status.textContent += ' · Reused results for ' + last.reused + ' unchanged species';
  if (data.examples) container.append(node('small',data.examples === 1 ?
    'Ranking uses one recorded comparison.' : 'Ranking uses ' + data.examples + ' recorded comparisons.'));
  for (const species of data.excluded || []) {
    const line = node('div','','lv-tools');
    line.append(node('small',species + ' is excluded from website exports.'),
      button('Include again',()=>setExclusion(species,false)));
    container.append(line);
  }
  proposals(data.pending,container);
  website(data,container);
  const jobId = watch || data.active[0];
  if (!jobId) return;
  check.disabled = single.disabled = name.disabled = true;
  async function poll() {
    const job = await request('jobs/'+jobId,undefined,signal);
    if (signal.aborted) return;
    if (['completed','failed','cancelled'].includes(job.status)) {
      document.dispatchEvent(new Event('representatives:changed'));
      await openReview();
      if (job.status !== 'completed') failure(new Error(job.errors?.[0] || 'Check Jobs for details.'));
      return;
    }
    const { phase, current, total, current_file: file } = job.progress || {};
    const count = total ? ' · ' + current + ' of ' + total : '';
    status.textContent = (phase || 'Working…') + count + (file ? ' · ' + file : '');
    setTimeout(()=>poll().catch(failure),2500);
  }
  await poll();
}

export function bindRepresentatives() {
  const control = el('reviewRepresentatives');
  control.addEventListener('click',()=>{
    control.closest('details')?.removeAttribute('open');
    openReview().catch(failure);
  });
  if (!dialog.open && new URLSearchParams(location.search).get('panel') === 'representatives') control.click();
}
