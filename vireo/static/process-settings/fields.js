import * as models from './models.js';

// The same editor drives Process and the Library job dialog. Each host
// supplies a callback to refresh its plan or visible options after changes.
/** @typedef {{id: number; name: string; auto_models?:boolean; model_ids?:string[]|null;
 * skip_classify?:boolean; skip_extract_masks?:boolean; skip_eye_keypoints?:boolean;
 * skip_regroup?:boolean; miss_enabled?:boolean; review_mode?:string|null}} PipelineProcess */
/** @typedef {{changed:()=>void}} ProcessHost */
/** @type {ProcessHost} */ let host;
let applying = false;
/** @param {ProcessHost} adapter */
function connect(adapter) { host = adapter; }

// ---- Saved processes ----
// A saved process stores stage toggles and classifier choices. The picker
// loads and saves them. Run uses the current choices (a one-off
// tweak never mutates a saved process until you Save).
/** @type {Record<number,PipelineProcess>} */ var _processesById = {};        // id -> process dict (from /api/processes)
/** @type {number | null} */ var _selectedProcessId = null;  // currently-loaded process, or null (Custom)
var _processDirty = false;      // toggles diverge from the loaded process
/** @type {string | null} */ var _processDialogMode = null;  // "create", "rename", or "delete"
/** @type {number | null} */ var _processDialogTargetId = null;
var _processDialogBusy = false;
/** @type {Element | null} */ var _processDialogRestoreFocus = null;
/** @type {((event: KeyboardEvent) => void) | null} */ var _processDialogEscHandler = null;

/** @param {number | null} [selectId] */
async function loadSavedProcesses(selectId) {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('strategySelect'));
  if (!sel) return;
  try {
    var resp = await fetch('/api/processes');
    if (!resp.ok) throw new Error('Could not load saved processes.');
    /** @type {PipelineProcess[]} */ var procs = await resp.json();
    setSavedProcesses(procs, selectId);
  } catch (error) {
    showProcessEditorStatus(error instanceof Error ? error.message : 'Could not load saved processes.', true);
  }
}

/** @param {PipelineProcess[]} procs @param {number|null} [selectId] */
function setSavedProcesses(procs, selectId) {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('strategySelect'));
  _processesById = {};
  sel.innerHTML = '<option value="__custom__">Custom (unsaved)</option>';
  (procs || []).forEach(function(p) {
    _processesById[p.id] = p;
    var opt = document.createElement('option');
    opt.value = String(p.id);
    opt.textContent = p.name;
    sel.appendChild(opt);
  });
  if (selectId != null && _processesById[selectId]) {
    sel.value = String(selectId);
    onProcessSelect();
  } else {
    sel.value = '__custom__';
    _selectedProcessId = null;
    _processDirty = false;
    updateDerivedProcessControls();
    updateProcessEditorUI();
  }
}

/** @returns {Partial<PipelineProcess>} */
function currentProcessFields() {
  return {
    model_ids: models.selectedModelIds(),
    skip_classify: !/** @type {HTMLInputElement} */ (document.getElementById('enableClassify')).checked,
    skip_extract_masks: !/** @type {HTMLInputElement} */ (document.getElementById('enableExtract')).checked,
    skip_eye_keypoints: !/** @type {HTMLInputElement} */ (document.getElementById('enableEyeKeypoints')).checked,
    skip_regroup: !/** @type {HTMLInputElement} */ (document.getElementById('enableGroup')).checked,
    miss_enabled: !!/** @type {HTMLInputElement} */ (document.getElementById('enableMisses')).checked,
    review_mode:
      /** @type {HTMLInputElement} */ (document.getElementById('enableSpeciesReview')).checked ? 'species' : null,
  };
}

/** @param {PipelineProcess} proc */
function applyProcessToToggles(proc) {
  applying = true;
  try {
    models.applySavedModels(proc.model_ids);
    /** @type {HTMLInputElement} */ (document.getElementById('enableClassify')).checked = !proc.skip_classify;
    /** @type {HTMLInputElement} */ (document.getElementById('enableExtract')).checked = !proc.skip_extract_masks;
    /** @type {HTMLInputElement} */ (document.getElementById('enableEyeKeypoints')).checked = !proc.skip_eye_keypoints;
    /** @type {HTMLInputElement} */ (document.getElementById('enableGroup')).checked = !proc.skip_regroup;
    /** @type {HTMLInputElement} */ (document.getElementById('enableMisses')).checked = !!proc.miss_enabled;
    /** @type {HTMLInputElement} */ (document.getElementById('enableSpeciesReview')).checked =
      (proc.review_mode === 'species');
    // Re-run the dependency handling so enabled/disabled state is consistent.
    onStageToggle('classify');
    if (!proc.skip_eye_keypoints && !proc.skip_extract_masks) {
      var ek = /** @type {HTMLInputElement} */ (document.getElementById('enableEyeKeypoints')); ek.checked = true; ek.disabled = false;
    }
  } finally {
    applying = false;
  }
  updateDerivedProcessControls();
  host.changed();
}

function onProcessSelect() {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('strategySelect'));
  if (!sel) return;
  if (sel.value === '__custom__') {
    _selectedProcessId = null;
    _processDirty = false;
    updateProcessEditorUI();
    return;
  }
  var proc = _processesById[parseInt(sel.value, 10)];
  if (!proc) {
    _selectedProcessId = null;
    _processDirty = false;
    updateProcessEditorUI();
    return;
  }
  _selectedProcessId = proc.id;
  _processDirty = false;
  applyProcessToToggles(proc);
  updateProcessEditorUI();
}

// Called by the two post-processing toggles (Find misses / Species review).
function onPostOptToggle() {
  updateDerivedProcessControls();
  if (!applying) markProcessModified();
  host.changed();
}

function markProcessModified() {
  _processDirty = true;
  showProcessEditorStatus('');
  updateProcessEditorUI();
}

function updateProcessEditorUI() {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('strategySelect'));
  var tag = /** @type {HTMLElement} */ (document.getElementById('processModifiedTag'));
  var hasSel = _selectedProcessId != null;
  // Keep the select pointing at the selected process even while modified,
  // so Save knows which process to overwrite.
  if (sel) sel.value = hasSel ? String(_selectedProcessId) : '__custom__';
  if (tag) tag.style.display = _processDirty ? 'inline' : 'none';
  var save = /** @type {HTMLButtonElement} */ (document.getElementById('btnProcessSave'));
  var rename = /** @type {HTMLButtonElement} */ (document.getElementById('btnProcessRename'));
  var del = /** @type {HTMLButtonElement} */ (document.getElementById('btnProcessDelete'));
  if (save) save.disabled = !(hasSel && _processDirty);
  if (rename) rename.disabled = !hasSel;
  if (del) del.disabled = !hasSel;
}

// Keep Find misses / Species review honest about when they actually apply,
// mirroring the server-side stage gates.
function updateDerivedProcessControls() {
  var classifyOn = /** @type {HTMLInputElement} */ (document.getElementById('enableClassify')).checked;
  var groupOn = /** @type {HTMLInputElement} */ (document.getElementById('enableGroup')).checked;
  // Find misses only runs when both Classify and Group ran.
  var missCb = /** @type {HTMLInputElement} */ (document.getElementById('enableMisses'));
  var missLbl = /** @type {HTMLElement} */ (document.getElementById('lblEnableMisses'));
  var missOk = classifyOn && groupOn;
  if (missCb) {
    missCb.disabled = !missOk;
    if (!missOk) missCb.checked = false;
  }
  if (missLbl) missLbl.style.opacity = missOk ? '1' : '0.5';
  // Species review only applies when Classify is on and Group is off (the
  // Identify-birds shape). Hidden otherwise, and force-off so it can't leak
  // into a run where it means nothing.
  var srLbl = /** @type {HTMLElement} */ (document.getElementById('lblEnableSpeciesReview'));
  var srCb = /** @type {HTMLInputElement} */ (document.getElementById('enableSpeciesReview'));
  var srApplies = classifyOn && !groupOn;
  if (srLbl) srLbl.style.display = srApplies ? 'inline-flex' : 'none';
  if (srCb && !srApplies) srCb.checked = false;
}

/** @param {string} url @param {string} method @param {Partial<PipelineProcess>} [body] @returns {Promise<PipelineProcess | null>} */
async function _postProcessJSON(url, method, body) {
  /** @type {RequestInit} */ var opts = { method: method };
  if (body !== undefined) {
    opts.headers = { 'Content-Type': 'application/json' };
    opts.body = JSON.stringify(body);
  }
  var resp = await fetch(url, opts);
  if (!resp.ok) {
    /** @type {{error?: string}} */ var e = await resp.json().catch(function() { return {}; });
    throw new Error(e.error || ('HTTP ' + resp.status));
  }
  return resp.status === 204 ? null : resp.json();
}

async function saveProcess() {
  if (_selectedProcessId == null) return;
  try {
    const fields = currentProcessFields();
    const original = _processesById[_selectedProcessId];
    if (!original) throw new Error('This process is no longer available.');
    const savedIds = original.model_ids || [];
    const ids = fields.model_ids || [];
    if (original.auto_models && ids.length === savedIds.length && ids.every(id => savedIds.includes(id))) {
      delete fields.model_ids;
    }
    const updated = await _postProcessJSON('/api/processes/' + _selectedProcessId, 'PUT', fields);
    if (!updated) throw new Error('The process was not returned.');
    _processesById[updated.id] = fields.model_ids === undefined ? { ...original, ...fields } : updated;
    _processDirty = false;
    updateProcessEditorUI();
    showProcessEditorStatus('Saved.', false);
  } catch (e) {
    showProcessEditorStatus('Save failed: ' + (e instanceof Error ? e.message : e), true);
  }
}

/** @param {string} message @param {boolean} [isError] */
function showProcessEditorStatus(message, isError) {
  var status = /** @type {HTMLElement} */ (document.getElementById('processEditorStatus'));
  if (!status) return;
  status.textContent = message || '';
  status.style.color = isError ? 'var(--danger)' : 'var(--accent)';
  status.style.display = message ? 'inline' : 'none';
}

/** @param {string} message */
function showProcessDialogError(message) {
  var error = /** @type {HTMLElement} */ (document.getElementById('processEditorError'));
  if (!error) return;
  error.textContent = message || '';
  error.style.display = message ? 'block' : 'none';
}

/** @param {boolean} busy */
function setProcessDialogBusy(busy) {
  _processDialogBusy = busy;
  var submit = /** @type {HTMLButtonElement} */ (document.getElementById('processEditorSubmitBtn'));
  var cancel = /** @type {HTMLButtonElement} */ (document.getElementById('processEditorCancelBtn'));
  var input = /** @type {HTMLInputElement} */ (document.getElementById('processEditorName'));
  if (submit) submit.disabled = busy;
  if (cancel) cancel.disabled = busy;
  if (input) input.disabled = busy;
}

/** @param {string} mode */
function openProcessDialog(mode) {
  if (mode !== 'create' && _selectedProcessId == null) return;
  var cur = _processesById[_selectedProcessId ?? -1];
  var modal = /** @type {HTMLElement} */ (document.getElementById('processEditorModal'));
  var title = /** @type {HTMLElement} */ (document.getElementById('processEditorModalTitle'));
  var description = /** @type {HTMLElement} */ (document.getElementById('processEditorModalDescription'));
  var nameField = /** @type {HTMLElement} */ (document.getElementById('processEditorNameField'));
  var input = /** @type {HTMLInputElement} */ (document.getElementById('processEditorName'));
  var submit = /** @type {HTMLButtonElement} */ (document.getElementById('processEditorSubmitBtn'));
  if (!modal || !title || !description || !nameField || !input || !submit) return;

  _processDialogMode = mode;
  _processDialogTargetId = mode === 'create' ? null : _selectedProcessId;
  _processDialogRestoreFocus = document.activeElement;
  showProcessDialogError('');
  showProcessEditorStatus('', false);
  setProcessDialogBusy(false);

  if (mode === 'create') {
    title.textContent = 'Save process as new';
    description.textContent =
      'Save the selected stages and classifier models as a reusable process.';
    nameField.style.display = '';
    input.value = '';
    submit.textContent = 'Save process';
    submit.style.background = '';
  } else if (mode === 'rename') {
    title.textContent = 'Rename process';
    description.textContent = 'Choose a new name for this saved process.';
    nameField.style.display = '';
    input.value = cur ? cur.name : '';
    submit.textContent = 'Rename';
    submit.style.background = '';
  } else {
    title.textContent = 'Delete process';
    description.textContent = 'Delete “' + (cur ? cur.name : '') +
      '”? If this is the default, future imports will use Import only.';
    nameField.style.display = 'none';
    input.value = '';
    submit.textContent = 'Delete';
    submit.style.background = 'var(--danger)';
  }

  modal.classList.add('open');
  _processDialogEscHandler = function(e) {
    if (e.key === 'Escape') { e.preventDefault(); closeProcessDialog(); }
    if (e.key !== 'Tab') return;
    const first = mode === 'delete' ? document.getElementById('processEditorCancelBtn') : input;
    if (_processDialogBusy || !first) {
      e.preventDefault();
    } else if (e.shiftKey && document.activeElement === first) {
      e.preventDefault();
      submit.focus();
    } else if (!e.shiftKey && document.activeElement === submit) {
      e.preventDefault();
      first.focus();
    }
  };
  document.addEventListener('keydown', _processDialogEscHandler);
  setTimeout(function() {
    if (mode === 'delete') submit.focus();
    else {
      input.focus();
      input.select();
    }
  }, 0);
}

function closeProcessDialog() {
  if (_processDialogBusy || !_processDialogMode) return;
  var modal = /** @type {HTMLElement} */ (document.getElementById('processEditorModal'));
  if (modal) modal.classList.remove('open');
  if (_processDialogEscHandler) {
    document.removeEventListener('keydown', _processDialogEscHandler);
    _processDialogEscHandler = null;
  }
  _processDialogMode = null;
  _processDialogTargetId = null;
  var restore = _processDialogRestoreFocus;
  _processDialogRestoreFocus = null;
  if (restore instanceof HTMLElement) restore.focus();
}

/** @param {Event} event */
async function submitProcessDialog(event) {
  event.preventDefault();
  if (_processDialogBusy || !_processDialogMode) return;
  var mode = _processDialogMode;
  var input = /** @type {HTMLInputElement} */ (document.getElementById('processEditorName'));
  var name = input ? input.value.trim() : '';
  if (mode !== 'delete' && !name) {
    showProcessDialogError('Enter a process name.');
    if (input) input.focus();
    return;
  }

  setProcessDialogBusy(true);
  try {
    if (mode === 'create') {
      var body = currentProcessFields();
      body.name = name;
      var created = await _postProcessJSON('/api/processes', 'POST', body);
      if (!created) throw new Error('The process was not returned.');
      await loadSavedProcesses(created.id);
      setProcessDialogBusy(false);
      closeProcessDialog();
      showProcessEditorStatus('Saved “' + created.name + '”.', false);
    } else if (mode === 'rename') {
      var renamed = await _postProcessJSON(
        '/api/processes/' + _processDialogTargetId, 'PUT', { name: name });
      if (!renamed) throw new Error('The process was not returned.');
      await loadSavedProcesses(_processDialogTargetId);
      setProcessDialogBusy(false);
      closeProcessDialog();
      showProcessEditorStatus('Renamed to “' + renamed.name + '”.', false);
    } else {
      var deleted = _processesById[_processDialogTargetId ?? -1];
      await _postProcessJSON(
        '/api/processes/' + _processDialogTargetId, 'DELETE');
      _selectedProcessId = null;
      _processDirty = false;
      document.getElementById('strategySelect')?.dispatchEvent(new Event('vireo:job-settings-saved',{bubbles:true}));
      await loadSavedProcesses(null);
      host.changed();
      setProcessDialogBusy(false);
      closeProcessDialog();
      showProcessEditorStatus(
        'Deleted “' + (deleted ? deleted.name : 'process') + '”.', false);
    }
  } catch (e) {
    setProcessDialogBusy(false);
    showProcessDialogError(e instanceof Error ? e.message : 'The process could not be saved.');
  }
}

function saveProcessAsNew() {
  openProcessDialog('create');
}

function renameProcess() {
  openProcessDialog('rename');
}

function deleteProcess() {
  openProcessDialog('delete');
}

// Saved processes have no advanced tier, so there's nothing to hide/show.
// Kept for the advancedmodechange/devmodechange listeners it's wired to.
function updateAdvancedPipelineOptions() {
  updateDerivedProcessControls();
}

// -- Stage enable/disable dependencies --
// Extract depends on Classify, and Eye Keypoints depends on Extract (needs
// masks). Group is independent because it can regroup from cached features.
/** @param {string} stage */
function onStageToggle(stage) {
  var chain = ['classify', 'extract'];
  var idx = chain.indexOf(stage);

  if (idx >= 0) {
    var cbId = 'enable' + stage.charAt(0).toUpperCase() + stage.slice(1);
    var checked = /** @type {HTMLInputElement} */ (document.getElementById(cbId)).checked;
    if (!checked) {
      // Uncheck and disable all downstream
      for (var i = idx + 1; i < chain.length; i++) {
        var downId = 'enable' + (chain[i] || '').charAt(0).toUpperCase() + (chain[i] || '').slice(1);
        var cb = /** @type {HTMLInputElement} */ (document.getElementById(downId));
        cb.checked = false;
        cb.disabled = true;
      }
    } else if (idx + 1 < chain.length) {
      // Re-enable the immediate downstream checkbox
      var nextId = 'enable' + (chain[idx + 1] || '').charAt(0).toUpperCase() + (chain[idx + 1] || '').slice(1);
      /** @type {HTMLInputElement} */ (document.getElementById(nextId)).disabled = false;
    }
  }

  // Sync eye keypoints to extract: if extract is off, eye keypoints can't
  // run (no masks); when extract comes back on, leave eye keypoints
  // unchecked so the user must opt in again.
  var extCb = /** @type {HTMLInputElement} */ (document.getElementById('enableExtract'));
  var ekCb = /** @type {HTMLInputElement} */ (document.getElementById('enableEyeKeypoints'));
  if (extCb && ekCb && stage !== 'eyekeypoints') {
    if (!extCb.checked) {
      ekCb.checked = false;
      ekCb.disabled = true;
    } else {
      ekCb.disabled = false;
    }
  }

  updateDerivedProcessControls();
  if (!applying) {
    markProcessModified();
    host.changed();
  }
}

// Keep per-run choices out of saved processes. Eye detection is an opt-in
// override only. Skipping the stage can still use previously detected eyes
// when scoring is enabled for the catalog.
function runSettings() {
  const {model_ids, ...stages} = currentProcessFields();
  const checked = /** @param {string} id */ id =>
    /** @type {HTMLInputElement} */ (document.getElementById(id)).checked;
  const files = models.getSelectedLabelFiles();
  return {
    ...stages,
    ...(!stages.skip_eye_keypoints ? {eye_detect_override:true} : {}),
    raw_subject_analysis: checked('chkRawSubjectAnalysis'),
    ...(!stages.skip_classify ? {
      ...(model_ids?.length ? {model_ids, model_id:model_ids[0]} : {}),
      ...(files.length ? {labels_files:files} : {}),
      reclassify: checked('chkReclassify'),
      download_taxonomy: checked('chkDownloadTaxonomy'),
    } : {}),
  };
}

export const processEditor = {
  models, runSettings,
  connect, setSavedProcesses, loadSavedProcesses, currentProcessFields, markProcessModified,
  onStageToggle, onPostOptToggle, onProcessSelect, updateDerivedProcessControls, updateAdvancedPipelineOptions,
  saveProcess, saveProcessAsNew, renameProcess, deleteProcess, closeProcessDialog, submitProcessDialog,
  savedId: () => _processDirty ? null : _selectedProcessId,
};
