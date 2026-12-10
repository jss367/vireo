// Starting and stopping a pipeline run.
// ES module.

import { _onPipelineComplete, _waitForPipelineTerminal } from './completion.js';
import { _classifyBlocked, refreshPipelinePlan, refreshPipelineUI } from './plan.js';
import { _updatePipelineStageUI } from './progress.js';
import { safeEventSource, safeFetch } from './shared.js';
import { refreshSlotInfo, rememberProcessRun } from './slots.js';
import { selectedFolderIds } from './sources.js';
import { updateStartButton } from './start-gate.js';
import { state } from './state.js';

// -- Pipeline orchestration (the run flags are on state.js) --
/** @type {number | null} */ var _currentPipelineJobId = null;

// The Start button's click. While this tab's run is live
// (state.pipelineRunning, from preparePipelineRun() until startPipeline()'s
// finally block) the button reads "Stop Pipeline" and a click stops that run.
export function onStartButtonClick() {
  return state.pipelineRunning ? stopPipeline() : startPipeline();
}

function preparePipelineRun() {
  state.pipelineRunning = true;
  state.pipelineAbort = false;
  state.pipelineCancelling = false;
  _currentPipelineJobId = null;
  /** @type {HTMLElement} */ (document.getElementById('modelWarningBanner')).style.display = 'none';
  var _prevErrBanner = /** @type {HTMLElement} */ (document.getElementById('pipelineErrorBanner'));
  if (_prevErrBanner) _prevErrBanner.style.display = 'none';
  var _prevNoteBanner = /** @type {HTMLElement} */ (document.getElementById('pipelineNoteBanner'));
  if (_prevNoteBanner) _prevNoteBanner.style.display = 'none';

  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('btnStartPipeline'));
  btn.textContent = 'Stop Pipeline';
  updateStartButton();

  // Reset live pill state so "Done" / "Failed" from a previous run don't bleed
  // into this one. Pills will recompute from toggles + prior data.
  state.runningStages = {};
  state.stageOutcomes = {};
  refreshPipelineUI();
  return btn;
}

export async function startPipeline() {
  if (state.pipelineRunning) return;
  if (state.dashboardActionScopeError) {
    updateStartButton();
    return;
  }

  // Belt-and-suspenders: updateStartButton() should already have disabled
  // this button when Classify is enabled and the plan is mid-refresh, but
  // a click can still beat the gate (race against debounce, programmatic
  // invocation, etc.). If a refresh is queued or in-flight, await it now
  // and bail if the fresh plan reports Classify is blocked — never POST
  // /api/jobs/pipeline only to crash at the missing-labels classify step.
  var classifyEnableCb = /** @type {HTMLInputElement} */ (document.getElementById('enableClassify'));
  var classifyOn = classifyEnableCb && classifyEnableCb.checked;
  if (classifyOn && (state.pipelinePlan === null || state.planRefreshPending)) {
    if (state.planDebounceTimer) {
      clearTimeout(state.planDebounceTimer);
      state.planDebounceTimer = null;
    }
    await refreshPipelinePlan();
    // refreshPipelinePlan() already called updateStartButton(), which will
    // have written the "Classify needs a species list" message if blocked.
    if (_classifyBlocked()) return;
    // If we still don't have a plan (e.g. import preview is still loading
    // so refreshPipelinePlan returned without fetching), we genuinely can't
    // verify whether Classify will be blocked. Bail with a clear message
    // rather than gamble on a run that may crash mid-pipeline.
    if (state.pipelinePlan === null) {
      var actionStatus = /** @type {HTMLElement} */ (document.getElementById('pipelineActionStatus'));
      if (actionStatus) {
        actionStatus.textContent =
          'Still computing the pipeline plan — try again in a moment.';
        actionStatus.className = 'status-msg';
      }
      return;
    }
  }

  var btn = preparePipelineRun();

  // Gather config from the UI
  /** @type {PipelineRequest} */ var body = {};

  if (state.sourceMode === 'folders') {
    // Scope = selected workspace folders; the server expands each to
    // its active-workspace subtree and pins the run to an ad-hoc
    // collection (import/process split PR 1).
    body.folder_ids = selectedFolderIds();
  } else {
    body.collection_id = parseInt(/** @type {HTMLSelectElement} */ (document.getElementById('collectionPicker')).value);
    // Add excluded photo IDs from preview selection
    if (state.previewData && state.previewSelected) {
      /** @type {number[]} */ var excludedIds = [];
      state.previewData.files.forEach(function(f) {
        if (!state.previewSelected[f.path] && f.photo_id) excludedIds.push(f.photo_id);
      });
      if (excludedIds.length > 0) body.exclude_photo_ids = excludedIds;
    }
  }

  // The process page sends explicit stage flags: Run always uses the CURRENT
  // toggle values (whether or not a saved process is selected), including
  // miss_enabled and review_mode.
  var classifyEnabled = /** @type {HTMLInputElement} */ (document.getElementById('enableClassify')).checked;
  var extractEnabled = /** @type {HTMLInputElement} */ (document.getElementById('enableExtract')).checked;
  var eyeKeypointsEnabled = /** @type {HTMLInputElement} */ (document.getElementById('enableEyeKeypoints')).checked;
  var groupEnabled = /** @type {HTMLInputElement} */ (document.getElementById('enableGroup')).checked;

  body.skip_classify = !classifyEnabled;
  body.raw_subject_analysis = !!/** @type {HTMLInputElement} */ (document.getElementById('chkRawSubjectAnalysis')).checked;
  body.skip_extract_masks = !extractEnabled;
  body.skip_eye_keypoints = !eyeKeypointsEnabled;
  body.skip_regroup = !groupEnabled;
  body.miss_enabled = !!/** @type {HTMLInputElement} */ (document.getElementById('enableMisses')).checked;
  body.review_mode =
    /** @type {HTMLInputElement} */ (document.getElementById('enableSpeciesReview')).checked ? 'species' : null;

  // Only send ``eye_detect_override`` when the checkbox is CHECKED — an
  // explicit per-run opt-in that forces ``pipeline_cfg["eye_detect_enabled"]``
  // on for the run. An unchecked box is not an explicit eye-scoring
  // opt-out: on a workspace with Settings ``eye_detect_enabled=true``, the
  // user may simply want to skip the (expensive) stage while still scoring
  // against existing ``eye_tenengrad``. Sending ``false`` here would
  // silently disable eye-based scoring on such workspaces and produce
  // different KEEP/REJECT results than the same server-side strategy /
  // API path would (which leaves the override ``None``). When unset, the
  // backend falls back to workspace Settings.
  if (eyeKeypointsEnabled) {
    body.eye_detect_override = true;
  }

  // Classification options (only if enabled)
  if (classifyEnabled) {
    /** @type {{id: string; name?: string}[]} */ var selectedModels = [];
    /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('.model-checkbox:checked')).forEach(function(cb) {
      selectedModels.push({id: cb.value, name: cb.dataset.name});
    });
    if (selectedModels.length > 0) {
      // Send every checked model. The backend loops over model_ids in the
      // classify stage; model_id stays for back-compat with older callers.
      body.model_ids = selectedModels.map(function(m) { return m.id; });
      body.model_id = selectedModels[0]?.id;
    }

    /** @type {string[]} */ var labelsFiles = [];
    /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('.labels-run-cb:checked')).forEach(function(cb) {
      labelsFiles.push(cb.value);
    });
    if (labelsFiles.length > 0) body.labels_files = labelsFiles;

    body.reclassify = !!/** @type {HTMLInputElement} */ (document.getElementById('chkReclassify')).checked;
    body.download_taxonomy = !!/** @type {HTMLInputElement} */ (document.getElementById('chkDownloadTaxonomy')).checked;
  }

  // Reset all stage cards to pending state
  ['Source', 'Scan', 'Previews', 'Classify', 'Extract', 'Group'].forEach(function(name) {
    var numEl = /** @type {HTMLElement} */ (document.getElementById('num' + name));
    if (numEl) numEl.className = 'stage-num';
  });

  try {
    var data = await safeFetch('/api/jobs/pipeline', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    }, { toast: false });

    if (!data || !data.job_id) {
      /** @type {HTMLElement} */ (document.getElementById('statusSource')).textContent = (data && data.error) || 'Failed to start pipeline';
      return;
    }
    _currentPipelineJobId = data.job_id;
    rememberProcessRun(String(data.job_id), data.workspace_id);
    if (state.pipelineCancelling) {
      state.pipelineCancelling = false;
      stopPipeline();
    }

    // Show model warning banner if returned
    if (data.model_warning) {
      var banner = /** @type {HTMLElement} */ (document.getElementById('modelWarningBanner'));
      banner.dataset.kind = 'model';
      /** @type {HTMLElement} */ (document.getElementById('modelWarningText')).textContent = data.model_warning;
      banner.style.display = '';
    }

    // Show progress on all cards
    /** @type {HTMLElement} */ (document.getElementById('card-source')).classList.add('expanded');

    await new Promise(/** @param {(value?: void) => void} resolve */ function(resolve) {
      state.pipelineResolve = resolve;
      state.pipelineEventSource = safeEventSource('/api/jobs/' + data.job_id + '/stream', {
        onProgress: function(p) {
          _updatePipelineStageUI(p);
        },
        onComplete: function(result) {
          state.pipelineResolve = null;
          state.pipelineEventSource = null;
          window.dispatchEvent(new CustomEvent('vireo-job-done', {detail: {job_id: data.job_id}}));
          _onPipelineComplete(result);
          resolve();
        },
        onError: function() {
          state.pipelineEventSource = null;
          if (state.pipelineCancelling) {
            _waitForPipelineTerminal(data.job_id, resolve);
            return;
          }
          state.pipelineResolve = null;
          /** @type {HTMLElement} */ (document.getElementById('statusSource')).textContent = 'Connection lost';
          resolve();
        }
      });
    });
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('statusSource')).textContent = 'Error: ' + (e instanceof Error ? e.message : e);
  } finally {
    state.pipelineRunning = false;
    state.pipelineCancelling = false;
    state.pipelineAbort = false;
    _currentPipelineJobId = null;
    btn.textContent = 'Start Pipeline';
    updateStartButton();
    // Resync the Start/Queue label and "N running . M queued" line
    // right away — the run we just finished freed a slot, but other
    // tabs/processes may still be running pipelines.
    refreshSlotInfo();
    // The pipeline just wrote new detections, masks, keypoints, etc. —
    // refresh the plan so the next run's pills reflect the new state of
    // the world (e.g. "Already done" for stages that just completed).
    refreshPipelinePlan();
  }
}

async function stopPipeline() {
  if (state.pipelineCancelling) return;
  state.pipelineAbort = true;
  state.pipelineCancelling = true;
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('btnStartPipeline'));
  btn.disabled = true;
  btn.textContent = 'Cancelling...';
  var actionStatus = /** @type {HTMLElement} */ (document.getElementById('pipelineActionStatus'));
  if (actionStatus) {
    actionStatus.textContent = 'Sending cancellation request...';
    actionStatus.className = 'status-msg';
  }
  if (!_currentPipelineJobId) {
    if (actionStatus) actionStatus.textContent = 'Waiting for pipeline job id before cancelling...';
    return;
  }
  try {
    var resp = await fetch('/api/jobs/' + encodeURIComponent(_currentPipelineJobId) + '/cancel', {
      method: 'POST',
    });
    if (!resp.ok) {
      /** @type {{error?: string}} */ var data = {};
      try { data = await resp.json(); } catch(e) {}
      throw new Error((data && data.error) || 'Unable to cancel pipeline');
    }
    btn.textContent = 'Stopping...';
    if (actionStatus) {
      actionStatus.textContent = 'Cancellation requested. Waiting for the running stage to stop...';
    }
  } catch(e) {
    state.pipelineAbort = false;
    state.pipelineCancelling = false;
    btn.disabled = false;
    btn.textContent = 'Stop Pipeline';
    if (actionStatus) {
      actionStatus.textContent = e instanceof Error ? e.message : 'Unable to cancel pipeline';
      actionStatus.className = 'status-msg error';
    }
  }
}
