// Fetching active jobs and history from the server.

import { pruneStepViews, state } from './state.js';
import { renderActiveOverview, renderDetail, renderHistoryDetail, renderHistoryOverview, renderQueueOverview } from './detail.js';
import { isLiveStatus, jobConfig } from './format.js';
import { importChainProcessJobIds } from './import-retry.js';
import { includeRoutineHistory, populateTypeFilter, selectedOriginFilter, updateList, updateRunningBadge } from './list.js';
import { selectJob } from './selection.js';
import { canRetryImportDirectToNas, showToast } from './shared.js';

// A ?job=X link waits for either lane to produce it, and both lanes to have
// loaded before it can be declared missing. Called after each successful
// apply and from boot once the first fetches settle. ES-module cycle with
// selection.js is safe: both sides export function declarations and nothing
// calls across the cycle during module evaluation.
export function resolvePendingLinkedJob() {
  var jobId = state.pendingLinkedJobId;
  if (!jobId) return;
  // A separate flow (an import restart or retry) may have already selected
  // another job by writing selectedJobId directly: the user's choice wins,
  // so drop the URL link silently rather than overriding it.
  if (state.selectedJobId && state.selectedJobId !== jobId) {
    state.pendingLinkedJobId = null;
    return;
  }
  if (state.activeJobs.some(function(job) { return job.id === jobId; })) {
    selectJob(jobId, 'active');
    return;
  }
  if (state.historyJobs.some(function(job) { return job.id === jobId; })) {
    selectJob(jobId, 'history');
    return;
  }
  if (state.jobsPollState.active.loaded && state.jobsPollState.history.loaded) {
    state.pendingLinkedJobId = null;
    showToast('This job is not in the recent job history. Its notification details remain in Notifications.', 'warning');
  }
}

export function renderJobsPollWarning() {
  var warning = /** @type {HTMLElement} */ (document.getElementById('jobsPollWarning'));
  if (!warning) return;
  var failed = [/** @type {const} */ ('active'), /** @type {const} */ ('history')].filter(function(name) { return state.jobsPollState[name].error; });
  var messages = failed.map(function(name) {
    var lane = state.jobsPollState[name];
    var label = name === 'active' ? 'Active jobs' : 'Job history';
    return label + (lane.loaded
      ? ' could not be refreshed. Showing the last successful list from ' + lane.updated + '.'
      : ' could not be loaded.') + (lane.errorDetail ? ' ' + lane.errorDetail : '');
  });
  var message = messages.length ? messages.join(' ') + ' Retrying automatically.' : '';
  var status = /** @type {HTMLElement} */ (document.getElementById('jobsPollMessage'));
  // Successful polls in the other lane must not repeatedly announce this error.
  if (status.textContent !== message) status.textContent = message;
  warning.hidden = failed.length === 0;
  var retry = /** @type {HTMLButtonElement} */ (document.getElementById('retryJobsPolling'));
  retry.disabled = failed.length > 0 && failed.every(function(name) { return state.jobsPollState[name].pending; });
  retry.textContent = retry.disabled ? 'Retrying…' : 'Retry now';
}

export function retryJobsPolling() {
  if (state.jobsPollState.active.error && !state.jobsPollState.active.pending) fetchJobs();
  if (state.jobsPollState.history.error && !state.jobsPollState.history.pending) fetchHistory();
}

/** @param {unknown} value @returns {value is Record<string,unknown>} */ export function isJobsRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/** @param {unknown} rows @returns {asserts rows is JobsRow[]} */ export function validateJobRows(rows) {
  if (!Array.isArray(rows) || !rows.every(function(job) {
    return isJobsRecord(job) && typeof job.id === 'string' && job.id.length > 0 &&
      typeof job.type === 'string' && typeof job.status === 'string';
  })) throw new Error('Invalid jobs list');
}

/** @param {unknown} data @returns {asserts data is JobsSnapshot} */ export function validateActiveJobs(data) {
  if (!isJobsRecord(data)) throw new Error('Invalid active jobs response');
  validateJobRows(data.active);
  if (data.follow_ups !== undefined && (!Array.isArray(data.follow_ups) ||
      !data.follow_ups.every(row => isJobsRecord(row) && typeof row.export === 'string' &&
        typeof row.type === 'string' && typeof row.status === 'string' && typeof row.title === 'string' &&
        typeof row.note === 'string' && typeof row.destination === 'string'))) {
    throw new Error('Invalid queue entries');
  }
  if (data.workspace_names !== undefined && (!isJobsRecord(data.workspace_names) ||
      !Object.values(data.workspace_names).every(function(name) { return typeof name === 'string'; }))) {
    throw new Error('Invalid library names');
  }
  if (data.keeping_awake !== undefined && typeof data.keeping_awake !== 'boolean') {
    throw new Error('Invalid keeping-awake status');
  }
  if (data.active_workspace_id != null && typeof data.active_workspace_id !== 'number') {
    throw new Error('Invalid catalog');
  }
}

/** The server's own account of a failed jobs request ('' when it gave none).
 * @param {{json: () => Promise<unknown>}} response @returns {Promise<string>} */
export async function jobsServerError(response) {
  try {
    var body = await response.json();
    return isJobsRecord(body) && typeof body.error === 'string' ? body.error : '';
  } catch (_) {
    return '';
  }
}

/** @template T @param {'active'|'history'} name @param {string} url @param {(data:unknown)=>asserts data is T} validate @param {(data:T)=>void} apply @param {boolean=} background */ export async function fetchJobsSnapshot(name, url, validate, apply, background) {
  var lane = state.jobsPollState[name];
  if (background && lane.pending) return false;
  var generation = ++lane.generation;
  if (lane.controller) lane.controller.abort();
  var controller = new AbortController();
  lane.controller = controller;
  lane.pending = true;
  renderJobsPollWarning();
  // A hung connection must eventually release the lane for automatic/manual retry.
  var timeout = setTimeout(function() { controller.abort(); }, 15000);
  // E.g. "Vireo could not read the job history from its catalog (...)":
  // shown with the warning so a read failure is not mistaken for a network one.
  var errorDetail = '';
  try {
    var response = await fetch(url, {cache: 'no-store', signal: controller.signal});
    if (!response.ok) {
      errorDetail = await jobsServerError(response);
      throw new Error('Jobs request failed');
    }
    var data = await response.json();
    if (generation !== lane.generation) return false;
    if (controller.signal.aborted) throw new Error('Jobs request timed out');
    validate(data);
    lane.loaded = true;
    lane.updated = new Date().toLocaleTimeString();
    lane.error = false;
    lane.errorDetail = '';
    if (name === 'history') {
      state.hasOlderHistory = response.headers?.get('X-Vireo-History-Has-More') === '1';
    }
    apply(data);
    return true;
  } catch (_) {
    if (generation === lane.generation) {
      lane.error = true;
      lane.errorDetail = errorDetail;
      // A failed first load is unknown, rather than an empty job list.
      if (!lane.loaded) {
        updateList();
        if (name === 'active' && state.currentView === 'active') renderActiveOverview();
        if (name === 'active' && state.currentView === 'queue') renderQueueOverview();
        if (name === 'history' && state.currentView === 'history') renderHistoryOverview();
      }
    }
    return false;
  } finally {
    clearTimeout(timeout);
    if (generation === lane.generation) {
      lane.pending = false;
      lane.controller = null;
      renderJobsPollWarning();
    }
  }
}

/** @param {string} jobId */ export function fetchImportRecoveryOptions(jobId) {
  return fetch('/api/import/' + encodeURIComponent(jobId) + '/recovery-options', {cache: 'no-store'})
    .then(function(response) {
      return response.json().then(function(options) {
        if (!response.ok) {
          return Object.assign({}, options, {resume_allowed: false, direct_to_nas_allowed: false,
            error: options.error || 'Could not check import recovery options.', retryable: response.status >= 500});
        }
        if (!options || typeof options.resume_allowed !== 'boolean' ||
            typeof options.direct_to_nas_allowed !== 'boolean') throw new Error('Invalid import recovery options');
        return options;
      });
    })
    .catch(function() {
      return {resume_allowed: false, direct_to_nas_allowed: false,
        error: 'Could not check import recovery options.', retryable: true};
    });
}

/** @param {JobsRow} job */ export function refreshHistoryImportRecovery(job) {
  if (job.import_resume_pending || job.import_direct_pending) return;
  if (job.type !== 'import' || job.status !== 'failed' || !job.result) return;
  var interrupted = job.result.interrupted && Array.isArray(job.result.photo_ids);
  var directCandidate = canRetryImportDirectToNas(job, state.historyJobs);
  if (!interrupted && !directCandidate) return;
  var cfg = jobConfig(job);
  var ids = importChainProcessJobIds(cfg, job.result, state.historyJobs, job.id);
  var missing = ids.some(function(id) {
    return !state.historyJobs.some(function(row) { return row.id === id; });
  });
  // No receipt can mean the checkpoint preceded the processing handoff.
  // The server also searches pipelines by parent_job_id in that crash window.
  if (!directCandidate && !missing && ids.length) return;
  job.import_resume_pending = !!interrupted;
  job.import_direct_pending = directCandidate;
  /** @param {JobsRecoveryOptions} options */ function applyOptions(options) {
    // A subsequent history refresh or selection must not receive stale eligibility.
    if (state.historyJobs.indexOf(job) < 0) return;
    job.import_resume_allowed = options.resume_allowed;
    job.import_resume_pending = false;
    job.import_direct_pending = false;
    job.import_recovery_options = options;
    if (state.selectedSource === 'history' && state.selectedJobId === job.id) renderHistoryDetail(job);
    else if (state.currentView === 'history') renderHistoryOverview();
  }
  fetchImportRecoveryOptions(job.id).then(applyOptions);
}

let historyHint = '';
let refreshQueued = false;

/** @param {JobsSnapshot} data */
function historyChanged(data) {
  const workspace = data.active_workspace_id ?? null;
  const changed = state.activeWsId !== null && workspace !== state.activeWsId;
  if (changed) {
    state.sseSource?.close();
    state.sseSource = null;
    state.historyJobs = [];
    state.historyRefreshSelectionId = state.selectedJobId = state.selectedSource = null;
    state.sourceCleanupReviews = {};
    state.stepViews.clear();
    state.pendingLinkedJobId = null;
    if (state.currentView !== 'history' && state.currentView !== 'queue') state.currentView = 'active';
    const lane = state.jobsPollState.history;
    lane.generation++;
    lane.controller?.abort();
    lane.loaded = lane.pending = lane.error = false;
    historyHint = '';
    refreshQueued = false;
    if (state.currentView === 'history') renderHistoryOverview();
  }
  if (data.history_error != null || !Array.isArray(data.history)) return changed;
  const hint = JSON.stringify(data.history.map(j => [j.id, j.status, j.repeat_count]));
  const refresh = changed || (!!historyHint && hint !== historyHint);
  historyHint = hint;
  return refresh;
}

/** A malformed optional plan must leave the live job controls usable.
 * @param {JobsSnapshot} data */
function applyPlans(data) {
  const plans = data.planned ?? [];
  const valid = Array.isArray(plans) && plans.every(plan => isJobsRecord(plan) &&
    typeof plan.title === 'string' && typeof plan.type === 'string' &&
    typeof plan.after === 'string' && typeof plan.source === 'string');
  state.plannedJobs = valid ? plans : [];
  state.plansUnavailable = !valid || !!data.plans_unavailable;
}

/** @param {boolean=} background */ export function fetchJobs(background) {
  return fetchJobsSnapshot('active', '/api/jobs', validateActiveJobs, function(data) {
    const previous = state.activeJobs;
    state.activeJobs = data.active || [];
    state.followUps = data.follow_ups || [];
    applyPlans(data);
    pruneStepViews();
    let refresh = historyChanged(data);
    state.activeWsId = data.active_workspace_id ?? null;
    state.workspaceNames = data.workspace_names || {};
    var awakeNote = /** @type {HTMLElement} */ (document.getElementById('keepingAwakeNote'));
    if (awakeNote) {
      awakeNote.style.display = data.keeping_awake ? '' : 'none';
    }
    // Drop optimistic-cancel state for jobs that have left the active
    // list (server has finalized them; their next render comes from
    // historyJobs which never shows a cancel button).
    /** @type {Record<string,boolean>} */ var stillActive = {};
    state.activeJobs.forEach(function(j) { stillActive[j.id] = true; });
    Object.keys(state.cancellingJobIds).forEach(function(id) {
      if (!stillActive[id]) delete state.cancellingJobIds[id];
    });
    populateTypeFilter();
    updateList();
    updateRunningBadge();
    if (state.selectedSource === 'active' && state.selectedJobId) {
      var selected = state.activeJobs.find(function(j) { return j.id === state.selectedJobId; });
      if (selected) {
        renderDetail(selected);
      } else {
        var historical = state.historyJobs.find(function(j) { return j.id === state.selectedJobId; });
        if (historical) {
          state.selectedSource = 'history';
          renderHistoryDetail(historical);
        } else {
          refresh = false;
          fetchHistory(true, true);
        }
      }
    } else if (state.currentView === 'active') {
      renderActiveOverview();
    } else if (state.currentView === 'queue') {
      renderQueueOverview();
    } else {
      // The first poll can enable a signed review. A later one can retire
      // it. Leave the user's focus alone when availability hasn't changed.
      const changed = state.historyJobs.find(job => job.type === 'prepare-inat' &&
        (state.currentView === 'history' || job.id === state.selectedJobId) &&
        previous.some(row => row.id === job.id) !== !!stillActive[job.id]);
      const takeover = state.historyJobs.find(job => job.type === 'import-parts' &&
        (state.currentView === 'history' || job.id === state.selectedJobId) &&
        !previous.some(row => row.type === 'import-parts' && row.parent_job_id === job.id) &&
        state.activeJobs.some(row => row.type === 'import-parts' && row.parent_job_id === job.id));
      if (takeover && state.currentView === 'history') renderHistoryOverview();
      else if (takeover) renderHistoryDetail(takeover);
      else if (changed && state.currentView === 'history') renderHistoryOverview();
      else if (changed) renderHistoryDetail(changed);
    }
    const history = state.jobsPollState.history;
    if (data.history_error != null && !history.pending) {
      history.error = true;
      history.errorDetail = data.history_error;
    }
    if (!document.hidden && (refresh || (data.history_error == null && history.error))) {
      if (state.jobsPollState.history.pending) refreshQueued ||= refresh;
      else fetchHistory(false, true);
    }
    // A URL-linked job may be in this newly-loaded list, or the sibling
    // lane may have finished loading and let the "not in history" warning
    // fire. Either way, attempt resolution after each successful apply.
    resolvePendingLinkedJob();
  }, background);
}

/** @param {boolean=} refreshMissingSelection @param {boolean=} background */ export function fetchHistory(refreshMissingSelection, background) {
  if (refreshMissingSelection) {
    // The first handoff needs a snapshot requested after the job disappeared.
    // Later active polls must not keep aborting that history request.
    if (state.historyRefreshSelectionId !== state.selectedJobId) background = false;
    state.historyRefreshSelectionId = state.selectedJobId;
  }
  // Apply the origin before the window so busy system tasks cannot hide user jobs.
  var origin = selectedOriginFilter();
  var url = '/api/jobs/history?limit=' + state.historyLimit + (origin ? '&origin=' + encodeURIComponent(origin) : '');
  const include = state.pendingLinkedJobId || state.selectedJobId;
  if (include) url += '&include_job_id=' + encodeURIComponent(include);
  if (include) url += '&pin_selection=1';
  if (!includeRoutineHistory()) url += '&hide_routine=1';
  if (!background || !state.jobsPollState.history.pending) refreshQueued = false;
  return fetchJobsSnapshot('history', url, validateJobRows, function(data) {
    state.historyJobs = data || [];
    pruneStepViews();
    state.historyJobs.forEach(function(j) {
      if (typeof j.tree === 'string') {
        try { j.tree = JSON.parse(j.tree); } catch(e) { j.tree = []; }
      }
      if (typeof j.result === 'string') {
        try { j.result = JSON.parse(j.result); } catch(e) { j.result = null; }
      }
    });
    updateList();
    populateTypeFilter();
    state.historyJobs.forEach(refreshHistoryImportRecovery);
    var reconcileId = state.historyRefreshSelectionId;
    state.historyRefreshSelectionId = null;
    if (reconcileId && state.selectedSource === 'active' && state.selectedJobId === reconcileId &&
        !state.activeJobs.some(function(job) { return job.id === reconcileId; })) {
      var historical = state.historyJobs.find(function(j) { return j.id === state.selectedJobId; });
      if (historical) {
        state.selectedSource = 'history';
        renderHistoryDetail(historical);
      } else {
        state.currentView = 'active';
        state.selectedJobId = null;
        state.selectedSource = null;
        renderActiveOverview();
        updateList();
      }
      return;
    }
    if (state.currentView === 'history') renderHistoryOverview();
    else if (state.selectedSource === 'history') {
      const selected = state.historyJobs.find(job => job.id === state.selectedJobId);
      if (selected?.type === 'import-parts' || selected?.recovery) renderHistoryDetail(selected);
    } else if (state.selectedSource === 'active') {
      const selected = state.activeJobs.find(job => job.id === state.selectedJobId);
      if (selected && !isLiveStatus(selected.status)) renderDetail(selected);
    }
    resolvePendingLinkedJob();
  }, background).finally(() => {
    if (refreshQueued && !state.jobsPollState.history.pending && !document.hidden) fetchHistory(false, true);
  });
}
