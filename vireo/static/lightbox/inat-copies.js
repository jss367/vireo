import {safeFetch, showToast} from '../navbar-shared-helpers.js';

/** @typedef {{name:string,settings:{destination:string,format:string,max_size?:number,quality?:number,
 * export_to_subfolder?:boolean,subfolder_name?:string,metadata_fields?:string[]}}} Preset */
/** @typedef {{copies?:{id?:string,photo_id?:number,path:string}[], warnings?:string[]}} CopyResult */
const key = 'vireo.inat.copies';
/** @type {Preset[]} */ let presets = [];

/** @param {()=>Promise<string|null|undefined>} pick */
export async function addCopies(pick) {
  const host = document.createElement('div');
  host.id = 'inatCopies';
  host.innerHTML = '<label><input type="checkbox"> Save local copies <span></span></label>' +
    '<select hidden aria-label="Local copy format"><option value="">Exact upload JPEG</option></select>' +
    '<button type="button" class="inat-link" hidden>Choose folder…</button><div aria-live="polite"></div>';
  document.getElementById('inatSingleOptions')?.before(host);
  const enabled = /** @type {HTMLInputElement} */ (host.querySelector('input'));
  const selector = /** @type {HTMLSelectElement} */ (host.querySelector('select'));
  const browse = /** @type {HTMLButtonElement} */ (host.querySelector('button'));
  const hint = /** @type {HTMLElement} */ (host.querySelector('div'));
  presets = [];
  const stored = localStorage.getItem(key);
  const remembered = stored !== null && localStorage.getItem(key + '.preset');
  if (remembered) {
    selector.add(new Option(remembered + ' (checking…)', remembered));
    selector.value = remembered;
  }
  enabled.checked = stored !== null;
  host.dataset.folder = stored || '';
  function refresh() {
    const preset = presets.find(p => p.name === selector.value);
    const s = preset?.settings;
    selector.hidden = !enabled.checked;
    browse.hidden = !enabled.checked || !!selector.value;
    hint.hidden = !enabled.checked;
    if (selector.value && !preset) {
      hint.textContent = 'Waiting for the saved preset. Choose a different format if it is unavailable.';
      return;
    }
    hint.textContent = s ? [s.destination + (s.export_to_subfolder ? '/' + s.subfolder_name : ''),
      s.format.toUpperCase(), s.max_size ? s.max_size + ' px' : 'Full size',
      s.metadata_fields?.length ? 'Metadata · ' + s.metadata_fields.join(', ') : 'No metadata selected',
    ].join(' · ') : (host.dataset.folder || 'Choose a folder before uploading.');
  }
  enabled.onchange = () => {
    if (enabled.checked) {
      localStorage.setItem(key, host.dataset.folder || '');
      localStorage.setItem(key + '.preset', selector.value);
    } else {
      localStorage.removeItem(key);
      localStorage.removeItem(key + '.preset');
    }
    refresh();
  };
  selector.onchange = () => {
    localStorage.setItem(key + '.preset', selector.value);
    refresh();
  };
  browse.onclick = async () => {
    const folder = await pick();
    if (!host.isConnected || !folder) return;
    host.dataset.folder = folder;
    localStorage.setItem(key, folder);
    refresh();
  };
  refresh();
  try {
    const response = /** @type {{presets:Preset[]}} */ (await safeFetch('/api/export/presets', {}, {toast:false}));
    if (!host.isConnected) return;
    const selected = selector.value;
    presets = response.presets.filter(p => p.settings.destination);
    selector.length = 1;
    for (const p of presets) selector.add(new Option('Export with ' + p.name, p.name));
    if (selected && !presets.some(p => p.name === selected)) {
      selector.add(new Option(selected + ' (unavailable)', selected));
    }
    selector.value = selected;
    const base = presets.find(p => p.name === 'Main')?.settings.destination;
    if (!host.dataset.folder && base) host.dataset.folder = base.replace(/[\\/]+$/, '') + '/iNaturalist';
    refresh();
  } catch {
    // The folder picker is usable even when preset lookup fails.
  }
}

export function copySettings() {
  const host = document.getElementById('inatCopies');
  if (!host?.querySelector('input:checked')) return {};
  const name = host.querySelector('select')?.value;
  const preset = name && presets.find(p => p.name === name);
  if (preset) return {copy_preset:preset};
  return {copy_destination:name ? '' : host.dataset.folder || ''};
}

/** @param {HTMLElement} host @param {CopyResult} result */
export function showCopies(host, result) {
  for (const copy of result.copies || []) {
    const row = document.createElement('div');
    row.className = 'inat-copy-result';
    row.textContent = 'Saved ' + copy.path;
    if (copy.id && copy.photo_id) {
      const button = document.createElement('button');
      button.className = 'inat-link';
      button.textContent = window.VIREO_REVEAL_LABEL || 'Show in folder';
      button.onclick = async () => {
        try {
          await safeFetch('/api/photos/' + copy.photo_id + '/exports/' + copy.id + '/reveal', {method:'POST'});
        } catch { showToast('Could not reveal the saved copy.', 'error'); }
      };
      row.append(' ',button);
    }
    host.append(row);
  }
  for (const warning of result.warnings || []) host.append(document.createTextNode(warning));
}
