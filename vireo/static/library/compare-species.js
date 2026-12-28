// The destination changes how we read the checklist. It never changes the Library view.
import {button, dialog, dialogGeneration, failure, modal, node, panel, panelSignal, results, select} from './controls.js';
import {ebirdChecklist} from './ebird.js';
import {jobSettings} from './job-settings.js';
import {request, showComparison} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {(rule:Data)=>void} Browse */
let destination = '';
let lastConnection = '';
let lastAlbum = '';

/** @param {HTMLElement} tools @param {Data} source @param {Data} ordering @param {AbortSignal} signal
 * @param {Browse} browse @param {()=>void} refresh */
export function compareSpecies(tools, source, ordering, signal, browse, refresh) {
  const picker = select('Compare species with', [
    ...(!destination ? [['','Compare species with…']] : []), ['inaturalist','iNaturalist'], ['google','Google Photos'], ['ebird','eBird'],
  ]);
  picker.value = destination;
  picker.addEventListener('change', () => { destination = picker.value; refresh(); });
  if (!destination) {
    tools.append(picker);
    return false;
  }
  tools.replaceChildren(button('Back to Highlights', () => { destination = ''; refresh(); }),node('span','Compare with'),picker);
  if (destination === 'inaturalist') showComparison(results,source,signal,'photos in this view');
  else if (destination === 'ebird') ebirdChecklist(structuredClone(source),signal,browse);
  else void albums(structuredClone(source),ordering,signal,browse).catch(failure);
  return true;
}

/** @param {string} text */
function settings(text) {
  const link = node('a',text);
  link.href = '/settings?category=integrations#google-photos';
  return link;
}

/** @param {Data} source @param {Data} ordering @param {AbortSignal} signal @param {Browse} browse */
async function albums(source, ordering, signal, browse) {
  const status = node('p','Checking Google Photos…');
  status.setAttribute('role','status');
  results.append(status);
  const account = await request('google-photos?comparison=1',undefined,signal);
  if (signal.aborted) return;
  if (!account.connected) {
    status.replaceChildren(settings('Connect Google Photos in Settings'), ' to compare your species with an album.');
    return;
  }
  const titles = /** @type {string[]} */ (account.albums);
  if (!titles.length) {
    status.textContent = 'No Vireo albums for ' + account.account + '. Create one in Export → Google Photos first.';
    return;
  }
  const album = select('Google Photos album',[['','Choose an album…'],...titles.map(title => [title,title])]);
  const refresh = button('Refresh',read);
  const controls = node('div','','lv-life-tools');
  controls.append(node('strong',account.account),album,refresh);
  const list = node('section');
  results.replaceChildren(controls,status,list);
  if (account.connection === lastConnection && titles.includes(lastAlbum)) album.value = lastAlbum;
  let sequence = 0;
  async function read() {
    const id = ++sequence;
    const title = album.value;
    lastConnection = account.connection;
    lastAlbum = title;
    refresh.disabled = true;
    list.replaceChildren();
    if (!title) {
      status.textContent = 'Choose an album created by Vireo to compare confirmed species in this view.';
      return;
    }
    status.textContent = account.album_access ? 'Checking album membership…' : 'Checking upload history…';
    const body = {...ordering, library_source:source, connection:account.connection, album:title};
    try {
      const data = await request('google-photos/compare',body,signal);
      if (signal.aborted || id !== sequence) return;
      status.textContent = data.live ? 'Checked against current album membership. Only photos linked to this catalog count.' :
        'Based on upload history. Changes made in Google Photos are not reflected. ';
      if (!data.live) status.append(settings('Enable album access'));
      if (data.unmatched) status.append(' ' + data.unmatched + ' album items could not be matched to this catalog.');
      render(list,data,{...body,revision:data.revision},browse);
    } catch (error) {
      if (signal.aborted || id !== sequence) return;
      status.textContent = error instanceof Error ? error.message : 'Could not compare this album.';
    } finally {
      if (id === sequence) refresh.disabled = !album.value;
    }
  }
  album.addEventListener('change',read);
  await read();
}

/** @param {Data[]} rows @param {string} filter */
function suggestions(rows, filter) {
  const visible = rows.filter(row => !filter || row.state === filter);
  const eligible = visible.filter(row => row.photo_id && ['missing','better'].includes(row.state));
  return {visible,eligible};
}

/** @param {HTMLElement} list @param {Data} data @param {Data} comparison @param {Browse} browse */
function render(list, data, comparison, browse) {
  const rows = /** @type {Data[]} */ (data.rows);
  if (!rows.length) {
    list.append(node('p','No confirmed species in this view.'));
    return;
  }
  const labels = /** @type {Record<string,string>} */ ({
    missing:'Missing', better:'Better photo available', uploaded:'Uploaded', unconfirmed:'Unconfirmed',
  });
  const counts = Object.entries(labels).map(([key,label]) =>
    [key,label + ' (' + rows.filter(row => row.state === key).length + ')']);
  const filter = select('Album coverage',[...counts,['','All species (' + rows.length + ')']]);
  const tools = node('div','','lv-life-tools');
  const sheet = node('div','','lv-insight-scroll');
  const selected = new Set();
  const missing = rows.filter(row => row.state === 'missing').length;
  const review = button('Review photos…',() => reviewPhotos([...selected],comparison),'lv-primary');
  const all = node('input');
  all.type = 'checkbox';
  all.setAttribute('aria-label','Select all available suggestions');
  const update = () => {
    const {eligible} = suggestions(rows,filter.value);
    const ids = new Set(eligible.map(row => row.photo_id));
    all.disabled = !ids.size;
    all.checked = !!ids.size && ids.size === selected.size;
    all.indeterminate = !!selected.size && !all.checked;
    review.disabled = !selected.size;
    review.textContent = selected.size ? 'Review ' + selected.size + (selected.size === 1 ? ' photo…' : ' photos…') : 'Review photos…';
  };
  function draw(reset = true) {
    const {visible,eligible} = suggestions(rows,filter.value);
    if (reset) {
      selected.clear();
      for (const row of eligible) if (row.state === 'missing') selected.add(row.photo_id);
    }
    const table = node('table','','lv-checklist lv-album');
    const head = table.createTHead().insertRow();
    const pick = node('th');
    pick.append(all);
    head.append(pick,node('th','Species'),node('th','Album status'),node('th','Best available photo'));
    const body = table.createTBody();
    const boxes = new Map();
    for (const row of visible) {
      const line = body.insertRow();
      const cell = line.insertCell();
      if (row.photo_id && ['missing','better'].includes(row.state)) {
        const checkbox = node('input');
        checkbox.type = 'checkbox';
        checkbox.checked = selected.has(row.photo_id);
        checkbox.setAttribute('aria-label','Select ' + row.label);
        const linked = boxes.get(row.photo_id) || [];
        linked.push(checkbox);
        boxes.set(row.photo_id,linked);
        checkbox.addEventListener('change',() => {
          if (checkbox.checked) selected.add(row.photo_id);
          else selected.delete(row.photo_id);
          for (const other of linked) other.checked = checkbox.checked;
          update();
        });
        cell.append(checkbox);
      }
      const name = line.insertCell();
      name.append(button(row.label,()=>browse({field:'species_branch',op:'exact',value:row.identity,label:row.label,workspace_id:null})));
      if (row.label !== row.scientific_name) name.append(node('em',row.scientific_name));
      line.insertCell().textContent = labels[row.state] ?? row.state;
      const photo = line.insertCell();
      if (row.photo_id) {
        const image = node('img');
        image.loading = 'lazy';
        image.alt = '';
        image.src = '/api/library/media/' + data.catalog + '/' + row.photo_id + '/thumbnail';
        photo.append(image,row.filename);
      } else photo.textContent = 'No online, non-rejected photo';
    }
    sheet.replaceChildren(visible.length ? table : node('p','No species in this category.'));
    update();
  }
  all.addEventListener('change',() => {
    selected.clear();
    if (all.checked) for (const row of suggestions(rows,filter.value).eligible) selected.add(row.photo_id);
    draw(false);
  });
  filter.addEventListener('change',() => draw());
  tools.append(node('strong',missing + ' of ' + rows.length + ' species missing'),filter,review);
  list.append(tools,sheet);
  draw();
}

/** @param {number[]} ids @param {Data} comparison */
async function reviewPhotos(ids, comparison) {
  if (!ids.length) return;
  const seq = panel('Review photos for Google Photos');
  const targets = {...comparison.library_source,action:'export',selection:ids};
  const data = await request('library/preview',targets,panelSignal());
  if (seq !== dialogGeneration || !dialog.open) return;
  if (data.blocked || !data.token || data.count !== ids.length) {
    throw new Error('Some suggestions are unavailable or have changed. Refresh the comparison.');
  }
  modal.append(node('p',data.count + ' selected · ' + comparison.album + ' · Suggested edits leave saved edits unchanged.'));
  return jobSettings('export',data,undefined,targets,comparison);
}
