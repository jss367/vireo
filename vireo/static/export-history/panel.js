// File actions address a catalog entry. Only Locate supplies a new path,
// which the server verifies against the original file's checksum.
/** @typedef {{publication?:string, automatic?:boolean, destination:string, export_to_subfolder:boolean, subfolder_name:string,
 *   format:string, max_size:number|null, quality:number, naming_template:string,
 *   metadata_fields:string[], reveal_after_export:boolean}} ExportSettings */
/** @typedef {{id:string, path:string, original_path:string, width:number, height:number,
 *   version:{id:string,name:string}|null, version_revision?:string, preset:string|null,
 *   exported_at:string, settings:ExportSettings, file_status:string, edit_status:string}} ExportRecord */
/** @typedef {{isVireoDesktop?:()=>boolean, pickFile?:(opts:{title:string,
 *   filters:{name:string, extensions:string[]}[]})=>Promise<string|null>}} NativePicker */
/** @typedef {(row:ExportRecord)=>unknown} Repeat */

/** @template {keyof HTMLElementTagNameMap} T @param {T} tag @param {string} text */
function node(tag, text = '') {
  const element = document.createElement(tag);
  element.textContent = text;
  return element;
}

/** @param {string} path @param {Record<string,string>} [body] */
async function request(path, body) {
  const response = await fetch(path, body && {
    method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body),
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Export history is unavailable.');
  return data;
}

/** @param {string} label @param {HTMLElement} message @param {()=>unknown} run */
function action(label, message, run) {
  const button = node('button', label);
  button.type = 'button';
  button.addEventListener('click', async () => {
    button.disabled = true;
    message.textContent = '';
    try {
      await run();
    } catch (error) {
      message.textContent = error instanceof Error ? error.message : 'Could not complete this action.';
    } finally {
      button.disabled = false;
    }
  });
  return button;
}

/** @param {HTMLElement} item @param {HTMLElement} message @param {(path:string)=>Promise<void>} relink */
function locate(item, message, relink) {
  const picker = /** @type {NativePicker} */ (window);
  if (picker.isVireoDesktop?.() && picker.pickFile) {
    return action('Locate…', message, async () => {
      const path = await picker.pickFile?.({title:'Locate exported image',
        filters:[{name:'Exported image',extensions:['jpg','jpeg','png','tif','tiff']}]});
      if (path && item.isConnected) await relink(path);
    });
  }
  const controls = node('div');
  controls.className = 'eh-actions';
  const field = node('input');
  field.placeholder = 'Full path to moved file';
  field.setAttribute('aria-label',field.placeholder);
  controls.hidden = true;
  controls.append(field, action('Verify and relink', message, () => relink(field.value)));
  item.append(controls);
  return action('Locate…', message, () => {
    controls.hidden = !controls.hidden;
    if (!controls.hidden) field.focus();
  });
}

/** @param {ExportRecord} row */
function description(row) {
  const {format, quality, metadata_fields:fields} = row.settings;
  const type = format === 'jpg' ? 'JPEG ' + quality : format.toUpperCase();
  const label = [row.settings.publication || row.preset, row.settings.automatic ? 'Automatic edit' :
    row.version?.name || 'Original', type, row.width + ' × ' + row.height];
  const info = node('div', label.filter(Boolean).join(' · '));
  const date = node('time', window.VireoTime.dateTime(new Date(row.exported_at)));
  date.dateTime = row.exported_at;
  const status = row.settings.automatic ? 'Prepared for this publication' : row.edit_status === 'changed' ? 'Edit changed since export' :
    row.edit_status === 'version_missing' ? 'Version removed' : 'Matches saved edit';
  const line = node('div');
  line.append(date, ' · ', node(row.edit_status === 'current' ? 'span' : 'strong', status));
  const metadata = fields.map(f => f === 'export_id' ? 'export ID' : f.replaceAll('_',' ')).join(', ');
  const details = node('div');
  details.append(info, line, node('div',metadata ? 'Metadata selected · ' + metadata : 'No metadata selected'));
  if (fields.includes('export_id')) details.append(node('div','Export ID · ' + row.id));
  if (row.file_status !== 'present') details.append(node('strong',
    row.file_status === 'changed' ? 'File replaced or modified' : 'File unavailable or drive offline'));
  return details;
}

/** @param {string} base @param {ExportRecord} row @param {Repeat|undefined} repeat @param {()=>Promise<void>} refresh */
function record(base, row, repeat, refresh) {
  const item = node('article');
  const path = node('div', row.path);
  path.className = 'eh-path';
  const actions = node('div');
  actions.className = 'eh-actions';
  const message = node('div');
  message.setAttribute('role','status');
  const url = base + '/' + encodeURIComponent(row.id);
  item.append(path, description(row), actions);
  const revealLabel = /** @type {{VIREO_REVEAL_LABEL?:string}} */ (window).VIREO_REVEAL_LABEL || 'Show in folder';
  for (const [label, key] of /** @type {const} */ ([['Open','open'],[revealLabel,'reveal']])) {
    const button = action(label, message, () => request(url + '/' + key, {}));
    button.disabled = row.file_status !== 'present';
    actions.append(button);
  }
  actions.append(locate(item, message, async path => {
    await request(url + '/relink', {previous_path:row.path, path});
    await refresh();
  }));
  if (repeat && !row.settings.publication && row.edit_status !== 'version_missing') {
    const button = action('Re-export…', message, () => repeat(row));
    button.title = 'Review these settings with the latest saved edit. Existing files are kept.';
    actions.append(button);
  }
  item.append(message);
  return item;
}

/** @typedef {{status:string, destination:string, created_at:string, details:{
 * checklist?:string, species?:string, album?:string, filename?:string, folder?:string, recipe?:unknown, observation_id?:number, views?:{filename:string, status:string}[], image?:string, automatic?:boolean}}} Publication */
/** @param {Publication} row */
function publication(row) {
  const item = node('article');
  const details = row.details;
  const labels = /** @type {Record<string,string>} */ ({
    review:'Uploaded for review · Observation unconfirmed', attached:'Attached', unconfirmed:'Check upload on iNaturalist',
    unsent:'Not sent',
  });
  const inat = row.destination === 'iNaturalist';
  const site = row.destination === 'Website';
  const status = inat ? labels[row.status] : site && row.status === 'published' ? 'Built locally' : row.status;
  const label = node('div', row.destination + ' · ' + (status || row.status));
  label.className = 'eh-path';
  item.append(label, node('time',window.VireoTime.dateTime(new Date(row.created_at))));
  if ('recipe' in details) item.append(details.automatic ? ' · Automatic edit' : details.recipe ? ' · Saved edit' : ' · Original');
  if (row.destination === 'eBird') item.append(node('div',details.checklist + ' · ' + details.species));
  if (row.destination === 'Google Photos') {
    item.append(node('div', (details.album || 'Library only') + ' · ' + details.filename));
    if (row.status === 'unconfirmed') item.append(node('strong','Check Google Photos before retrying.'));
  }
  const folder = details.folder;
  if (site && folder && details.image) {
    const settings = node('button','Review current site settings…');
    settings.type = 'button';
    settings.addEventListener('click', () => {
      sessionStorage.setItem('vireo.reviewSite', folder);
      location.assign('/website#publication');
    });
    item.append(node('div',folder + '/' + details.image), settings);
  }
  if (inat && details.views && details.views.length > 1) {
    for (const view of details.views) item.append(node('div',view.filename + ' · ' + labels[view.status]));
  }
  if (inat && details.observation_id && Number.isSafeInteger(Number(details.observation_id))) {
    const link = node('a','Open observation');
    link.href = 'https://www.inaturalist.org/observations/' + Number(details.observation_id);
    link.target = '_blank';
    link.rel = 'noopener';
    link.addEventListener('click', event => {
      const desktop = /** @type {NativePicker & {openExternalWithRecovery?:(url:string)=>unknown}} */ (window);
      if (!desktop.isVireoDesktop?.() || !desktop.openExternalWithRecovery) return;
      event.preventDefault();
      void desktop.openExternalWithRecovery(link.href);
    });
    item.append(node('br'), link);
  }
  return item;
}

/** @param {number} photoId @param {Repeat} [repeat] @param {string} [popoverId] */
export function exportHistory(photoId, repeat, popoverId) {
  const root = node(popoverId ? 'div' : 'details');
  root.className = 'export-history';
  if (popoverId) {
    root.id = popoverId;
    root.popover = 'auto';
    root.setAttribute('role', 'region');
    root.setAttribute('aria-label', 'Publication history');
  }
  const heading = node(popoverId ? 'h3' : 'summary', 'Publication history');
  const list = node('div');
  root.append(heading, list);
  const base = '/api/photos/' + photoId + '/exports';
  let generation = 0;
  async function refresh() {
    const active = ++generation;
    list.replaceChildren(node('span','Loading exports…'));
    try {
      const data = await request(base);
      if (!root.isConnected || active !== generation) return;
      /** @type {ExportRecord[]} */
      const rows = data.exports;
      const events = /** @type {Publication[]} */ (data.publications || []);
      const count = rows.length + events.length;
      heading.textContent = 'Publication history (' + count + ')';
      const tools = node('div');
      tools.className = 'eh-actions';
      // History-level actions report into their own status line; clearing
      // `list` here would wipe every record and these controls.
      const status = node('div');
      status.setAttribute('role','status');
      tools.append(action('Refresh',status,refresh));
      const timeline = [...rows.map(row => ({at:row.exported_at, element:record(base,row,repeat,refresh)})),
        ...events.map(row => ({at:row.created_at, element:publication(row)}))];
      list.replaceChildren(...timeline.sort((a,b) => Date.parse(b.at) - Date.parse(a.at)).map(row => row.element));
      if (!count) list.append(node('span','No recorded publications for this photo.'));
      if (count) {
        // Fetch through the browser transport so a library review scope
        // (X-Vireo-Review) still applies; a plain link navigation cannot carry it.
        tools.append(action('Download history (JSON)', status, async () => {
          const body = await request(base + '?download=1');
          const href = URL.createObjectURL(new Blob([JSON.stringify(body, null, 2)], {type:'application/json'}));
          const link = node('a');
          link.download = 'photo-' + photoId + '-exports.json';
          link.href = href;
          link.hidden = true;
          document.body.append(link);
          link.click();
          link.remove();
          setTimeout(() => URL.revokeObjectURL(href), 0);
        }));
      }
      list.append(tools, status);
    } catch (error) {
      if (active === generation) list.textContent = error instanceof Error ? error.message : 'Could not load exports.';
    }
  }
  function refreshIfOpen() {
    if (root instanceof HTMLDetailsElement ? root.open : root.matches(':popover-open')) void refresh();
  }
  root.addEventListener('toggle', refreshIfOpen);
  root.addEventListener('vireo:exports-changed', refreshIfOpen);
  return root;
}
