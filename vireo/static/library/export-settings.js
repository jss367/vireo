// Use the same form, saved preset store and serializer as photo export in
// Browse. Library adds a preflight and a fixed set of photo IDs.
import {el, input, node, failure} from './controls.js';
import {browseForFolder, exportPresets, request} from './shared.js';

/** @typedef {Record<string, any>} Data */

export function selectedExportMetadataFields() {
  return Array.from(document.querySelectorAll(/** @type {'input'} */ ('#exportOverlay .export-metadata-option input:checked')))
    .map(input => input.value);
}

export function updateExportFormatControls() {
  const jpeg = input('exportFormat').value === 'jpg';
  el('exportQualityLabel').style.display = jpeg ? 'block' : 'none';
  el('exportQualityRow').style.display = jpeg ? 'flex' : 'none';
}

/** @param {string} preset */
export function applyExportPreset(preset) {
  exportPresets.applyBuiltin(preset);
  updateExportFormatControls();
}

export function markExportCustom() {
  input('exportPreset').value = 'custom';
}

/** @param {AbortSignal} signal @param {Data} [previous] */
export async function configureExport(signal,previous) {
  const overlay = el('exportOverlay');
  input('folderPreparation').value = '';
  input('folderPreparation').disabled = !!previous?.version;
  overlay.classList.add('open');
  signal.addEventListener('abort',() => overlay.classList.remove('open'),{once:true});
  el('exportQuality').addEventListener('input',() => {
    el('exportQualityVal').textContent = input('exportQuality').value;
  },{signal});
  el('exportResize').addEventListener('change',() => {
    el('exportResizeCustom').style.display = input('exportResize').value === 'custom' ? 'block' : 'none';
  },{signal});
  el('exportFormat').addEventListener('change',updateExportFormatControls,{signal});
  el('browseExportDestination').addEventListener('click',() => {
    browseForFolder(input('exportDest'),'Select export folder').catch(failure);
  },{signal});
  for (const field of overlay.querySelectorAll('[data-browse-arg]')) {
    field.addEventListener('click',() => {
      const template = input('exportTemplate');
      template.setRangeText(field.getAttribute('data-browse-arg') || '',template.selectionStart || 0,
        template.selectionEnd || 0,'end');
      template.dispatchEvent(new Event('input',{bubbles:true}));
      template.focus();
    },{signal});
  }

  input('exportPreset').value = 'original-jpg';
  exportPresets.applySettings({},false);
  await exportPresets.modalOpened(previous,'Main');
  if (!signal.aborted && input('exportSubmitBtn').disabled) {
    throw new Error('Could not load export presets. Close the dialog and try again.');
  }
}

/** @param {Data} body @param {HTMLElement} loading @param {AbortSignal} signal
 * @returns {Promise<Data|null>} */
export async function prepareExport(body,loading,signal) {
  const mode = input('folderPreparation').value;
  if (!mode) return null;
  loading.textContent = 'Preparing photos for review. Follow progress or cancel in Jobs.';
  const job = await request('jobs/prepare-export',{mode, library_manifest:body.library_manifest},signal);
  return new Promise((resolve,reject) => {
    if (signal.aborted) return resolve(null);
    const stream = /** @type {EventSource} */ (window.safeEventSource('/api/jobs/' + job.job_id + '/stream',{
      onComplete:done => {
        if (done.status !== 'completed' || !done.result?.selected) {
          reject(new Error(done.errors?.[0] || 'Preparation stopped. Review the selection again.'));
          return;
        }
        body.prepared_views = done.result.selected;
        resolve(done.result);
      },
      onError:() => reject(new Error('Lost contact during preparation. Check Jobs.')),
    }));
    signal.addEventListener('abort',() => { stream.close(); resolve(null); },{once:true});
  });
}

/** @param {number} count */
export function exportBody(count) {
  const resize = input('exportResizeCustom');
  if (input('exportResize').value === 'custom' && (!resize.value || !resize.validity.valid)) {
    throw new Error('Enter a whole number from 100 to 20,000 pixels for the long edge.');
  }
  return {
    ...exportPresets.collectSettings(),preset_name:exportPresets.selectedSavedName(),
    ...(count <= 500 ? {list_files:true} : {}),
  };
}

/**
 * Preview the exact manifest without starting a preparation job. A delayed
 * response must never overwrite the result for a later preset or template.
 * @param {HTMLElement} editor @param {AbortSignal} signal @param {number} count
 * @param {()=>Promise<string>} manifest
 */
export function liveExportSummary(editor,signal,count,manifest) {
  const summary = node('div','','lv-output-preview');
  summary.setAttribute('role','status');
  editor.prepend(summary);
  let timer = 0;
  let revision = 0;
  let controller = new AbortController();
  function cancel() {
    ++revision;
    controller.abort();
    clearTimeout(timer);
  }
  function update() {
    if (signal.aborted || editor.inert || editor.hidden) return;
    cancel();
    const current = revision;
    summary.textContent = 'Checking output…';
    if (input('folderPreparation').value) {
      summary.textContent = 'Check export to prepare the photos and review final names and metadata.';
      return;
    }
    timer = window.setTimeout(async()=>{
      controller = new AbortController();
      const check = controller.signal;
      try {
        /** @type {Data} */
        const settings = exportBody(count);
        const token = await manifest();
        if (check.aborted) return;
        const plan = await request('jobs/export/preflight',{...settings,library_manifest:token,list_files:false,preview_only:true},check);
        if (signal.aborted || current !== revision) return;
        const info = plan.location_summary;
        const included = settings.metadata_fields.includes('location');
        const changes = plan.rename_count === 1 ? '1 name change' : plan.rename_count + ' name changes';
        summary.replaceChildren(node('strong','Output preview · ' + changes),
          node('span',plan.first_output_path || 'No output files'),
          node('span',info.gps_count + ' with GPS' + placePointText(info) + ' · ' + info.place_count + ' with places · ' +
            (included ? 'Location included' : 'Location omitted')));
      } catch (error) {
        if (current === revision && !signal.aborted && !check.aborted) {
          summary.textContent = error instanceof Error ? error.message : 'Check export to review output.';
        }
      }
    },350);
  }
  for (const event of ['change','input','vireo:job-settings-saved']) editor.addEventListener(event,update,{signal});
  signal.addEventListener('abort',()=>{ cancel(); summary.remove(); },{once:true});
  update();
  return {cancel,update};
}

/** How many positions are a place's map point. @param {Data} info */
function placePointText(info) {
  if (!info.approximate_count) return '';
  const unknown = info.unknown_accuracy_count;
  return ' · ' + info.approximate_count + ' at their place’s map point' +
    (unknown ? ' (' + unknown + ' with no accuracy radius set)' : '');
}

/** @param {HTMLElement} review @param {Data} plan @param {Data} body */
export function renderExportPlan(review,plan,body) {
  const info = plan.location_summary;
  const image = [body.format.toUpperCase(),body.format === 'jpg' && 'Quality ' + body.quality,
    body.max_size ? body.max_size + ' px long edge' : 'Full size'].filter(Boolean).join(' · ');
  const destination = body.destination || 'Beside each original';
  const path = [destination,body.export_to_subfolder && body.subfolder_name,body.naming_template]
    .filter(Boolean).join(' / ');
  review.append(node('p',image),node('p',path),
    node('p',info.photo_count + (info.photo_count === 1 ? ' file' : ' files') + ' · ' + plan.rename_count + ' renamed'),
    node('p','Metadata · ' + plan.metadata.description));
  review.append(node('p',info.gps_count + ' with GPS available' + placePointText(info) + ' · ' + info.place_count + ' with places available · ' +
    (body.metadata_fields.includes('location') ? 'Location included' : 'Location omitted')));
  if (plan.rename_count) {
    const renames = node('ul');
    for (const file of plan.renames) renames.append(node('li',file.requested_name + ' → ' + file.export_name));
    review.append(node('p','Existing files will be kept.' + (plan.truncated ? ' Showing the first 20 name changes.' : '')),renames);
  }
  const paths = plan.files?.map(/** @param {Data} file */ file => file.path) || plan.destination_folders;
  if (paths?.length) {
    const details = node('details');
    const label = plan.files ? 'Output files' : (plan.destination_folder_count > paths.length ?
      'First ' + paths.length + ' destination folders' : 'Destination folders');
    const list = node('ul');
    for (const path of paths) list.append(node('li',path));
    details.append(node('summary',label),list);
    review.append(details);
  }
  return info.photo_count > 0;
}
