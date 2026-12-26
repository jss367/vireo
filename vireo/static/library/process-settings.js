// The Library owns the selected photos. Process owns stage dependencies,
// model and label pickers, saved processes, and the per-run request fields.
import {el, input, failure, node} from './controls.js';
import {processEditor, request} from './shared.js';

/** @typedef {Record<string,any>} Data */

function showStageOptions() {
  const saved = el('strategySelect').querySelectorAll('option').length > 1;
  el('libraryProcessHint').textContent = (saved ? '' : 'No saved processes. ') +
    'Choose stages and classifier models for this run or save them as a reusable process.';
  const labels = el('labelsPicker');
  el('libraryLabelHint').hidden = labels.inert || !labels.querySelector('input');
  el('libraryClassify').hidden = !input('enableClassify').checked;
  el('libraryExtraction').hidden = !input('enableExtract').checked;
}

/** @param {AbortSignal} signal */
function bindProcessEditor(signal) {
  const {saveProcess, saveProcessAsNew, renameProcess, deleteProcess, closeProcessDialog} = processEditor;
  el('strategySelect').addEventListener('change',processEditor.onProcessSelect,{signal});
  el('btnProcessSave').addEventListener('click',saveProcess,{signal});
  el('btnProcessSaveNew').addEventListener('click',saveProcessAsNew,{signal});
  el('btnProcessRename').addEventListener('click',renameProcess,{signal});
  el('btnProcessDelete').addEventListener('click',deleteProcess,{signal});
  el('processEditorCancelBtn').addEventListener('click',closeProcessDialog,{signal});
  el('processEditorForm').addEventListener('submit',processEditor.submitProcessDialog,{signal});
  el('processEditorModal').addEventListener('click',event => {
    if (event.target === event.currentTarget) closeProcessDialog();
  },{signal});
  signal.addEventListener('abort',closeProcessDialog,{once:true});
  for (const field of el('libraryProcessEditor').querySelectorAll('input[data-stage]')) {
    field.addEventListener('change',() => processEditor.onStageToggle(field.getAttribute('data-stage') || ''),{signal});
  }
  for (const id of ['enableMisses','enableSpeciesReview']) {
    el(id).addEventListener('change',processEditor.onPostOptToggle,{signal});
  }
}

function extractionDefaults() {
  return {
    sam2_variant: input('cfgSam2').value,
    dinov2_variant: input('cfgDinov2').value,
    proxy_longest_edge: Number(input('cfgProxy').value),
  };
}

// Extraction defaults are catalog-wide. Never write them as a side effect
// of switching a process, reviewing a plan, or dismissing the editor.
/** @param {Data} config @param {AbortSignal} signal */
function configureExtraction(config,signal) {
  input('cfgSam2').value = config.sam2_variant;
  input('cfgDinov2').value = config.dinov2_variant;
  input('cfgProxy').value = config.proxy_longest_edge;
  let saved = JSON.stringify(extractionDefaults());
  const save = input('saveExtraction');
  const section = el('libraryExtraction');
  const status = el('extractionStatus');
  function update() {
    el('valProxy').textContent = input('cfgProxy').value;
    save.disabled = saved === JSON.stringify(extractionDefaults());
    status.textContent = save.disabled ? '' : 'Unsaved changes';
  }
  update();
  section.addEventListener('input',update,{signal});
  save.addEventListener('click',async () => {
    const settings = extractionDefaults();
    section.inert = true;
    try {
      await request('pipeline/config',settings);
      if (signal.aborted) return;
      saved = JSON.stringify(settings);
      update();
      status.textContent = 'Saved for this catalog.';
      el('dialogError').replaceChildren();
      section.dispatchEvent(new CustomEvent('vireo:job-settings-saved',{bubbles:true,detail:settings}));
    } catch (error) {
      if (!signal.aborted) failure(error);
    } finally {
      if (!signal.aborted) section.inert = false;
    }
  },{signal});
  section.inert = false;
}

/** @param {AbortSignal} signal */
export async function configureProcess(signal) {
  const [processes, models, labels, config] = await Promise.all([
    request('processes',undefined,signal), request('models',undefined,signal),
    request('labels',undefined,signal), request('pipeline/config',undefined,signal),
  ]);
  if (signal.aborted) return;
  const editor = el('libraryProcessEditor');
  for (const field of editor.querySelectorAll('input')) {
    if (field.type === 'checkbox') field.checked = field.defaultChecked;
  }
  for (const details of editor.querySelectorAll('details')) details.open = false;
  input('enableExtract').disabled = input('enableEyeKeypoints').disabled = true;
  el('processEditorStatus').style.display = 'none';
  processEditor.connect({changed:showStageOptions});
  processEditor.models.connect(showStageOptions,processEditor.markProcessModified);
  processEditor.models.renderModels(models);
  processEditor.models.renderLabels(labels);
  const preferred = processes.find(/** @param {Data} p */ p => p.id === config.default_process_id);
  processEditor.setSavedProcesses(processes, preferred?.id ?? processes[0]?.id);
  configureExtraction(config,signal);
  bindProcessEditor(signal);
  showStageOptions();
}

export function processBody() {
  const fields = processEditor.runSettings();
  const id = processEditor.savedId();
  if (!fields.skip_extract_masks && !input('saveExtraction').disabled) {
    throw new Error('Save or revert the changed extraction defaults before reviewing this plan.');
  }
  if (!fields.skip_classify) {
    const error = processEditor.models.classifierSelectionProblem();
    if (error) throw new Error(error);
    if (el('labelsPicker').inert) delete fields.labels_files;
  } else {
    fields.raw_subject_analysis = false;
  }
  return {...fields, ...(id != null ? {process_id:Number(id)} : {})};
}

/** @param {HTMLElement} review @param {Data} plan */
export function renderProcessPlan(review,plan) {
  const run = plan.run;
  if (run?.models?.length) {
    review.append(node('p','Classifiers · ' + run.models.map(/** @param {Data} model */ model => model.name).join(', ')));
  }
  if (run?.labels_files?.length && !run.options?.skip_classify && !el('labelsPicker').inert) {
    const lists = run.labels_files.map(/** @param {string} path */ path => path.split(/[\\/]/).pop());
    review.append(node('p','Species lists · ' + lists.join(', ')));
  }
  if (run?.settings && !run.options?.skip_extract_masks) {
    const config = run.settings;
    review.append(node('p','Extraction · ' + [config.sam2_variant,config.dinov2_variant,
      config.proxy_longest_edge + ' px'].join(' · ')));
  }
  if (run?.replaced_reviews?.predictions) {
    const count = run.replaced_reviews.predictions;
    review.append(node('p','Reclassification may replace ' + count +
      (count === 1 ? ' reviewed prediction.' : ' reviewed predictions.'),'lv-blocked'));
  }
  const list = node('ul');
  let blocked = false;
  for (const [stage,details] of Object.entries(/** @type {Record<string,Data>} */ (plan.stages))) {
    const row = node('li');
    row.append(node('strong',stage.replace(/([a-z])([A-Z])/g,'$1 $2')), ' · ',
      [details.state?.replaceAll('-',' '),details.summary,details.detail?.label_read_error]
        .filter(Boolean).join(' · '));
    if (details.state === 'blocked') {
      row.className = 'lv-blocked';
      blocked = true;
    }
    list.append(row);
  }
  review.append(list);
  if (plan.time_hint) review.append(node('p',plan.time_hint));
  if (blocked) review.append(node('p','Resolve the blocked stages or turn them off before starting.'));
  return !blocked && !!plan.run;
}
