// Both jobs are bound to the Library preview's manifest. Keep the same form
// and selection when going back, and launch only the last reviewed request.
import {button, dialog, el, failure, input, modal, node, panel, panelSignal} from './controls.js';
import {configureExport, exportBody, liveExportSummary, prepareExport, renderExportPlan} from './export-settings.js';
import {configureProcess, processBody, renderProcessPlan} from './process-settings.js';
import {bindGoogleUpload, exportPresets, request} from './shared.js';

/** @typedef {Record<string,any>} Data */

function submitted(title = 'Job submitted') {
  panel(title);
  const link = node('a','Follow progress in Jobs');
  link.href = '/jobs';
  modal.append(link);
}

// Saving an export preset, editing extraction defaults or deleting the
// default process can invalidate the settings pinned in a preview. Recheck
// after an explicit save only, before planning. Never retry a job submission.
/** @param {HTMLElement} editor @param {Data} data @param {Data} targets @param {AbortSignal} signal */
function targetManifest(editor,data,targets,signal) {
  let pending = false;
  let token = data.token;
  let extraction = data.context?.extraction;
  editor.addEventListener('vireo:job-settings-saved',event => {
    pending = true;
    if (event instanceof CustomEvent) extraction = event.detail;
  },{signal});
  return async () => {
    if (!pending) return token;
    const next = await request('library/preview',targets,signal);
    if (!next.token || !next.targets || next.targets !== data.targets || next.offline !== data.offline) {
      throw new Error('Photos changed. Close this dialog and preview the selection again.');
    }
    if (next.context.other !== data.context.other || (extraction && Object.keys(extraction)
      .some(key => extraction[key] !== next.context.extraction[key]))) {
      throw new Error('Other settings changed. Close this dialog and preview the selection again.');
    }
    token = next.token;
    pending = false;
    return token;
  };
}

/** The checklist has already chosen one frame per species.
 * @param {HTMLElement} editor @param {HTMLInputElement} check @param {AbortSignal} signal */
function configureAlbumReview(editor,check,signal) {
  const preparation = input('folderPreparation');
  preparation.value = 'edit';
  const alternatives = editor.querySelectorAll(/** @type {'option'} */ ('#folderPreparation option[value=species], #folderPreparation option[value=best]'));
  for (const option of alternatives) option.disabled = true;
  check.hidden = true;
  editor.classList.add('lv-album-export');
  signal.addEventListener('abort',() => {
    check.hidden = false;
    for (const option of alternatives) option.disabled = false;
    editor.classList.remove('lv-album-export');
  },{once:true});
}

/** Keep the user's Main metadata and destination without changing the saved preset.
 * @param {Data} info @param {AbortSignal} signal */
function configureEbird(info,signal) {
  exportPresets.applySettings({...exportPresets.collectSettings(),format:'jpg',
    naming_template:'{species} - {original}',export_to_subfolder:true,subfolder_name:info.checklist,
    reveal_after_export:true},false);
  input('exportPreset').value = 'custom';
  const controls = ['exportFormat','exportPreset','exportPresetSaveBtn','exportPresetDeleteBtn'].map(input);
  const disabled = controls.map(field=>field.disabled);
  for (const field of controls) field.disabled = true;
  el('googleExport').hidden = true;
  input('folderPreparation').disabled = true;
  signal.addEventListener('abort',()=>{
    el('googleExport').hidden = false;
    input('folderPreparation').disabled = false;
    controls.forEach((field,i)=>{field.disabled = !!disabled[i];});
  },{once:true});
}

/** @param {Data} info */
function ebirdNext(info) {
  const a = node('a','Open checklist ' + info.checklist);
  a.target = '_blank';
  a.rel = 'noopener noreferrer';
  a.href = 'https://ebird.org/checklist/' + info.checklist;
  modal.append(node('p','When the export finishes, choose Add Media or Manage Media on your checklist. Drag each JPEG onto its species, then mark it uploaded in Vireo.'),a);
}

/** @param {number} count @param {()=>Promise<string>} manifest @param {HTMLElement} loading
 * @param {AbortSignal} signal @param {Data|undefined} comparison */
function bindAlbum(count,manifest,loading,signal,comparison) {
  bindGoogleUpload(async () => {
    /** @type {Data} */
    const body = {...exportBody(count),library_manifest:await manifest()};
    if (comparison) Object.assign(body,{comparison, album:comparison.album});
    const prepared = await prepareExport(body,loading,signal);
    if (prepared) body.preparationNotes = [
      prepared.automatic + ' automatic edits · ' + prepared.skipped + ' photos omitted after comparison.',
      ...prepared.review,
    ];
    return body;
  }, () => submitted('Google Photos upload submitted'),signal);
}

// Process has one form. The grid owns it until a preview borrows it for
// a fixed target set. Closing the preview restores all unsaved stage choices.
/** @param {HTMLElement} host @param {AbortSignal} signal
 * @param {HTMLButtonElement} previewButton @param {()=>Promise<unknown>} preview */
export function processWorkspace(host,signal,previewButton,preview) {
  const editor = el('libraryProcessEditor');
  editor.hidden = false;
  editor.inert = true;
  host.append(editor);
  const check = el('libraryReviewPlan');
  check.addEventListener('click',()=>{
    if (host.contains(editor) && !editor.inert) void preview().catch(failure);
  },{signal});
  signal.addEventListener('abort',()=>{
    if (host.contains(editor)) el('libraryJobForms').append(editor);
    editor.inert = false;
  },{once:true});
  async function load() {
    try {
      await configureProcess(signal);
      if (signal.aborted) return;
      editor.inert = false;
      previewButton.disabled = false;
    } catch (error) {
      if (signal.aborted) return;
      const reason = error instanceof Error ? error.message : String(error);
      const message = node('p','Could not load process settings. ' + reason + ' ');
      message.setAttribute('role','alert');
      message.append(button('Retry',()=>{
        message.remove();
        void load();
      }));
      host.insertBefore(message,editor);
    }
  }
  void load();
}

/**
 * @param {HTMLElement} editor @param {false|Element|null} workspace @param {AbortSignal} signal
 * @param {string} action @param {Data|undefined} previous @param {Data|undefined} comparison
 */
function mountEditor(editor,workspace,signal,action,previous,comparison) {
  const ebird = comparison?.ebird;
  const heading = modal.querySelector('h2');
  if (heading) heading.textContent = ebird ? 'Review eBird JPEGs' : comparison ? 'Review photos for Google Photos' : 'Review targets · ' + (action === 'process' ? 'Process' : 'Export');
  if (previous) modal.append(node('p','Re-export ' + (previous.version?.name || 'the original') + ' with its latest saved edit.'));
  const loading = node('p','Loading settings…');
  loading.setAttribute('role','status');
  modal.append(loading);
  editor.hidden = false;
  signal.addEventListener('abort',() => {
    (workspace && workspace.isConnected ? workspace : el('libraryJobForms')).append(editor);
    editor.inert = false;
    editor.hidden = false;
  },{once:true});
  return loading;
}

/** @param {string} action @param {Data} data @param {Data|undefined} previous @param {Data} targets @param {Data} [comparison] */
export async function jobSettings(action,data,previous,targets,comparison,reviewNow=false) {
  const signal = panelSignal();
  const process = action === 'process';
  const editor = el(process ? 'libraryProcessEditor' : 'libraryExportEditor');
  const workspace = process && editor.closest('#processWorkspace');
  if (workspace && editor.inert) {
    modal.append(node('p','Wait for process settings to finish loading, then try again.'));
    return;
  }
  const check = input(process ? 'libraryReviewPlan' : 'exportSubmitBtn');
  const ebird = comparison?.ebird;
  const loading = mountEditor(editor,workspace,signal,action,previous,comparison);
  try {
    if (!process) await configureExport(signal,previous);
    else if (!workspace) await configureProcess(signal);
  } catch (error) {
    if (!signal.aborted) failure(error);
    return;
  } finally {
    loading.remove();
  }
  if (signal.aborted || !dialog.open) return;
  if (ebird) configureEbird(ebird,signal);
  else if (comparison) configureAlbumReview(editor,check,signal);
  modal.append(editor);
  const manifest = targetManifest(editor,data,targets,signal);
  const live = !process && !comparison && !previous ? liveExportSummary(editor,signal,data.count,manifest) : null;
  if (!process && !ebird) bindAlbum(data.count,manifest,loading,signal,comparison);
  async function reviewSettings() {
    if (editor.inert || editor.hidden || signal.aborted) return;
    live?.cancel();
    el('dialogError').replaceChildren();
    editor.inert = true;
    loading.textContent = process ? 'Checking process…' : 'Checking export…';
    modal.append(loading);
    try {
      /** @type {Data} */
      const body = {...(process ? processBody() : exportBody(data.count)),library_manifest:await manifest()};
      if (ebird) body.ebird = ebird;
      const preparation = process ? null : await prepareExport(body,loading,signal);
      if (signal.aborted) return;
      const plan = process ? await request('pipeline/plan',{...body,describe_run:true},signal) :
        await request('jobs/export/preflight',body,signal);
      if (signal.aborted || !dialog.open) return;
      if (process) body.expected_run = plan.run;
      const review = node('section','','lv-job-review');
      if (preparation) {
        review.append(node('p',preparation.automatic + ' automatic edits · ' + preparation.skipped +
          ' photos omitted after comparison. Your saved edits are unchanged.'));
        for (const message of preparation.review) review.append(node('p',message));
      }
      const ready = process ? renderProcessPlan(review,plan) : renderExportPlan(review,plan,body);
      const back = button('Back to settings',() => {
        el('dialogError').replaceChildren();
        review.remove();
        editor.hidden = false;
        live?.update();
        check.focus({preventScroll:true});
        dialog.scrollTop = 0;
      });
      const submit = button('Start ' + action,async () => {
        if (submit.disabled || signal.aborted || !review.isConnected) return;
        submit.disabled = back.disabled = true;
        try {
          const job = await request('jobs/' + (process ? 'pipeline' : 'export'),body);
          if (!process && job.job_id) window.VireoExportJob.watch(job.job_id);
          if (signal.aborted || !dialog.open) return;
          submitted('Job submitted');
          if (ebird) ebirdNext(ebird);
        } catch (error) {
          if (!signal.aborted) failure(error);
          back.disabled = false;
        }
      },'lv-primary');
      submit.disabled = !ready;
      const footer = node('div','','lv-dialog-footer');
      footer.append(back,submit);
      review.append(footer);
      editor.hidden = true;
      modal.append(review);
      back.focus({preventScroll:true});
      dialog.scrollTop = 0;
    } catch (error) {
      if (!signal.aborted) failure(error);
    } finally {
      if (!signal.aborted) editor.inert = false;
      if (!editor.hidden) live?.update();
      loading.remove();
    }
  }
  check.addEventListener('click',reviewSettings,{signal});
  if (reviewNow) await reviewSettings();
  // History already supplied an explicit configuration. Keep its one-click
  // review, with a way back to edit the restored options if desired.
  if (previous && !process) check.click();
}
