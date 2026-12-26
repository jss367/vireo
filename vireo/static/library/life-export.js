// Export the full filtered checklist in life order, independent of the visible page.
import {button, dialog, modal, node, panel, panelSignal, select} from './controls.js';
import {LIFE_LIST_EXPORT_COLUMNS} from './shared.js';

/** @param {string} label @param {boolean} checked */
function check(label,checked) {
  const wrap = node('label');
  const field = node('input');
  field.type = 'checkbox';
  field.checked = checked;
  wrap.append(field, ' ' + label);
  return {wrap,field};
}

/** @param {Record<string,any>} scope @param {string} names @param {string} count @param {AbortSignal} signal */
export function exportChecklist(scope,names,count,signal) {
  panel('Export Life List');
  const current = panelSignal();
  const format = select('File format',[
    ['csv','CSV'],['json','JSON'],['txt','Text checklist'],['files','Filename list'],
  ]);
  const detail = select('Rows',[['species','One row per species'],['photos','One row per photo']]);
  const photos = select('Photos to include',[['best','Cover photo only'],['all','All photos']]);
  const places = check('Include location names',false);
  const controls = node('div','','lv-life-tools');
  const columns = node('fieldset','','lv-life-fields');
  /** @type {Map<string,HTMLInputElement>} */
  const fields = new Map();
  function update() {
    const csv = format.value === 'csv';
    detail.hidden = columns.hidden = !csv;
    photos.hidden = !(csv && detail.value === 'photos' || ['json','files'].includes(format.value));
    places.wrap.hidden = csv || format.value === 'files';
    columns.replaceChildren(node('legend','CSV columns'));
    fields.clear();
    for (const [key,label] of LIFE_LIST_EXPORT_COLUMNS[detail.value === 'photos' ? 'photos' : 'species']) {
      const {wrap,field} = check(label,key !== 'locations');
      columns.append(wrap);
      fields.set(key,field);
    }
  }
  format.addEventListener('change',update);
  detail.addEventListener('change',update);
  update();
  const save = button('Download',async () => {
    const csv = format.value === 'csv';
    const include = csv ? fields.get('locations')?.checked : places.field.checked && !places.wrap.hidden;
    const params = new URLSearchParams({
      format:format.value, detail:detail.value, photos:photos.value, include_locations:include ? '1' : '0',
    });
    if (csv) {
      const selected = Array.from(fields).filter(([,field])=>field.checked).map(([key])=>key);
      if (!selected.length) throw new Error('Choose at least one CSV column.');
      params.set('columns',selected.join(','));
    }
    const suffix = format.value === 'files' ? 'txt' : format.value;
    save.disabled = true;
    try {
      const response = await fetch('/api/life-list/export?' + params, {
        method:'POST',headers:{'Content-Type':'application/json'},signal:current,
        body:JSON.stringify({library_source:scope,life_names:names}),
      });
      if (!response.ok) throw new Error((await response.json()).error || 'Could not export Life List.');
      const file = await response.blob();
      if (signal.aborted || current.aborted) return;
      const url = URL.createObjectURL(file);
      const link = node('a');
      link.href = url;
      link.download = 'life-list.' + suffix;
      link.click();
      setTimeout(()=>URL.revokeObjectURL(url),60000);
      dialog.close();
    } finally {
      save.disabled = false;
    }
  },'lv-primary');
  controls.append(format,detail,photos);
  modal.append(node('p', count + ' species in this view, numbered by first sighting.'),
    controls,columns,places.wrap,save);
}
