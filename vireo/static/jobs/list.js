// The job list pane: type filter, list items, and the running badge.

import { jobsElement, state } from './state.js';
import { renderMainPane } from './detail.js';
import { activeProgress, formatElapsed, isLiveStatus, progressPct } from './format.js';
import { jobCollectionText } from './job-card.js';
import { followUpStatus } from './follow-ups.js';
import { findJob, followUpText, groupOperations, isSystemJob, matchesOriginFilter, repeatText } from './lineage.js';
import { fetchHistory } from './polling.js';
import { selectJob } from './selection.js';
import { escapeHtml, formatJobType, timeAgo } from './shared.js';
import { inQueue, queueOrder, shownStatus, waitingText } from './turns.js';

export function populateTypeFilter() {
  var sel = jobsElement('filterType', HTMLSelectElement);
  /** @type {Record<string,boolean>} */ var types = Object.create(null);
  state.historyJobs.forEach(function(j) { types[j.type] = true; });
  state.activeJobs.forEach(function(j) { types[j.type] = true; });
  state.plannedJobs.forEach(function(j) { types[j.type] = true; });
  state.followUps.forEach(job => { types[job.type] = true; });
  var current = sel.value;
  if (current) types[current] = true;
  let html = '<option value="">All types</option>';
  Object.keys(types).sort().forEach(function(t) {
    html += '<option value="' + escapeHtml(t) + '">' + escapeHtml(formatJobType(t)) + '</option>';
  });
  if (sel.innerHTML === html) return;
  sel.innerHTML = html;
  sel.value = current;
}
// The type and status filters' change handler (bound in boot.js).
export function applyFilters() {
  updateList();
  updateRunningBadge();
  renderMainPane();
}

// The "Started by" choice: '', 'user' or 'system'. History is fetched for it.
export function selectedOriginFilter() {
  return jobsElement('filterOrigin', HTMLSelectElement).value;
}

export function includeRoutineHistory() {
  return jobsElement('includeRoutine', HTMLInputElement).checked;
}

// Active jobs are already loaded for every origin.
export function applyOriginFilter() {
  state.historyLimit = 100;
  state.pendingLinkedJobId = null;
  applyFilters();
  fetchHistory();
}

// A launch without a receipt links to recent jobs of the same type.
// The Jobs API already scopes history to the library.
let since = 0;
export function applyJobSearch() {
  const params = new URLSearchParams(window.location.search);
  const type = params.get('type');
  if (!type) return;
  const sel = jobsElement('filterType', HTMLSelectElement);
  sel.add(new Option(formatJobType(type), type, true, true));
  jobsElement('filterOrigin', HTMLSelectElement).value = '';
  since = Number(params.get('since'));
  if (!Number.isFinite(since) || since <= 0 || since > Date.now()) { since = 0; return; }
  const clear = jobsElement('jobsSince', HTMLButtonElement);
  clear.hidden = false;
  clear.textContent = 'Since ' + new Date(since).toLocaleString() + ' ×';
  clear.title = 'Remove the launch time and library filters';
  clear.addEventListener('click', clearJobSearch);
}

function clearJobSearch() {
  since = 0;
  jobsElement('jobsSince', HTMLButtonElement).hidden = true;
  applyFilters();
}

/** @param {JobsRow} job */
function matchesSearch(job) {
  if (!since) return true;
  if (state.activeWsId != null && job.workspace_id != null && job.workspace_id !== state.activeWsId) return false;
  return !(Date.parse(job.started_at) < since);
}

/** @param {JobsRow} job */
function outcome(job) {
  if (job.result?.interrupted) return 'interrupted';
  if (job.status === 'completed' && job.coverage_incomplete) return 'partial';
  return job.status;
}

// The history rows the type, status and origin filters let through. The
// origin filter also applies here so a stale snapshot never shows the
// other origin while the new one loads.
export function filteredHistory() {
  var typeFilter = jobsElement('filterType', HTMLSelectElement).value;
  var statusFilter = jobsElement('filterStatus', HTMLSelectElement).value;
  var originFilter = selectedOriginFilter();
  var filtered = state.historyJobs.filter(job => !job.outside_filters && matchesSearch(job));
  if (typeFilter) filtered = filtered.filter(function(j) { return j.type === typeFilter; });
  if (statusFilter) filtered = filtered.filter(function(j) { return outcome(j) === statusFilter; });
  if (originFilter) filtered = filtered.filter(function(j) { return matchesOriginFilter(j, originFilter); });
  return filtered;
}

/** @param {JobsRow[]} rows @param {string} source */ function renderOperations(rows, source) {
  var html = '';
  groupOperations(rows).forEach(function(group) {
    html += renderListItem(group.root, source);
    group.followUps.forEach(function(j) {
      html += renderListItem(j, source, { followUp: true });
    });
  });
  return html;
}

export function updateList() {
  var container = jobsElement('historyList', HTMLElement);
  var html = '';

  var running = filteredActiveJobs();
  html += '<div class="jobs-list-divider clickable' + (state.currentView === 'active' ? ' selected' : '') + '" data-view="active">Active' +
    (running.length > 0 ? ' (' + running.length + ')' : '') + '</div>';
  html += renderBulkControls(running);
  html += renderOperations(running, 'active');

  jobsElement('activeList', HTMLElement).innerHTML = html;
  const queue = filteredQueue();
  renderQueueList(queue);
  jobsElement('historyHeader', HTMLElement).classList.toggle('selected', state.currentView === 'history');
  html = '';
  var filtered = filteredHistory();
  const selected = findJob(state.selectedJobId, [state.activeJobs, state.historyJobs]);
  // Compare by ID: a just-finished job can appear as separate objects in the
  // active and history snapshots.
  const selectedId = state.selectedJobId;
  /** @param {JobsRow} j */
  const isSelected = function(j) { return j.id === selectedId; };
  jobsElement('jobsExcluded', HTMLElement).hidden = !selected || running.some(isSelected) ||
    queue.waiting.some(isSelected) || filtered.some(isSelected);
  if (state.jobsPollState.history.error && !state.jobsPollState.history.loaded) {
    // Never an empty History section that reads as "no jobs have run".
    html += '<div style="padding:12px 16px;color:var(--text-ghost);font-size:13px;">Job history could not be loaded.</div>';
  } else if (filtered.length === 0) {
    var emptyMessage = 'No jobs match the current history filters.';
    if (!state.jobsPollState.active.loaded || !state.jobsPollState.history.loaded) {
      emptyMessage = state.jobsPollState.active.error || state.jobsPollState.history.error
        ? 'Some job lists could not be loaded.' : 'Loading jobs…';
    }
    html += '<div style="padding:24px;text-align:center;color:var(--text-ghost);font-size:13px;">' + emptyMessage + '</div>';
  }
  html += renderOperations(filtered, 'history');
  if (state.hasOlderHistory && state.historyLimit < 1000) {
    html += '<button type="button" class="btn-retry" data-older-jobs>Load older jobs</button>';
  }
  container.innerHTML = html;
}

/** @param {JobsRow} j @param {string} source @param {{followUp?: boolean}=} options */
export function renderListItem(j, source, options) {
  options = options || {};
  var selected = j.id === state.selectedJobId ? ' selected' : '';
  var dot = j.coverage_incomplete ? 'partial' : shownStatus(j) || 'completed';
  var time = '';
  if (isLiveStatus(j.status) && j.started_at) {
    time = formatElapsed((Date.now() - new Date(j.started_at).getTime()) / 1000);
  } else if (j.started_at) {
    time = timeAgo(j.started_at);
  }
  var detail = '';
  var visibleProgress = activeProgress(j.progress);
  var collectionText = jobCollectionText(j);
  var waiting = waitingText(j);
  if (waiting) {
    detail = escapeHtml(waiting);
  } else if (isLiveStatus(j.status) && j.progress && j.progress.phase) {
    detail = escapeHtml(j.progress.phase);
    if (visibleProgress && visibleProgress.phase) {
      detail += ' · This phase: ' + visibleProgress.current.toLocaleString() + '/' + visibleProgress.total.toLocaleString();
    }
  } else if (j.summary) {
    detail = escapeHtml(j.summary);
  } else if (j.status === 'failed' && j.errors && j.errors.length > 0) {
    detail = '<span style="color:var(--danger);">' + escapeHtml(j.errors[0]) + '</span>';
  } else if (j.duration) {
    detail = formatElapsed(j.duration);
  }
  if (collectionText) {
    detail = detail ? detail + ' &middot; ' + escapeHtml(collectionText) : escapeHtml(collectionText);
  }
  var repeats = repeatText(j);
  if (repeats) {
    detail = detail ? escapeHtml(repeats) + ' &middot; ' + detail : escapeHtml(repeats);
  }
  // A follow-up shown without its parent (filtered out, or pruned) still
  // says what started it.
  var orphanNote = !options.followUp && j.parent_job_id
    ? followUpText(j, findJob(j.parent_job_id, [state.activeJobs, state.historyJobs])) : '';
  var pct = 0;
  if (visibleProgress) {
    pct = progressPct(visibleProgress);
  }
  var html = '<div class="job-list-item' + selected + (options.followUp ? ' follow-up' : '') +
    '" data-job-id="' + escapeHtml(j.id) + '" data-job-source="' + source + '">';
  html += '<div class="job-list-item-header">';
  html += '<span class="job-list-item-dot ' + dot + '"></span>';
  html += '<span class="job-list-item-type">' + escapeHtml(formatJobType(j.type)) + '</span>';
  if (isSystemJob(j) && !options.followUp) {
    html += '<span class="job-origin-chip" title="' + escapeHtml(j.reason || 'Vireo started this on its own') + '">Vireo</span>';
  }
  html += '<span class="job-list-item-time">' + time + '</span>';
  html += '</div>';
  if (orphanNote) html += '<div class="job-list-item-detail">' + escapeHtml(orphanNote) + '</div>';
  if (detail) html += '<div class="job-list-item-detail">' + detail + '</div>';
  if (isLiveStatus(j.status) && pct > 0) {
    html += '<div class="job-list-item-progress"><div class="job-list-item-progress-fill" style="width:' + pct + '%"></div></div>';
  }
  html += '</div>';
  return html;
}

function filteredLiveJobs() {
  var origin = selectedOriginFilter();
  const type = jobsElement('filterType', HTMLSelectElement).value;
  return state.activeJobs.filter(job => isLiveStatus(job.status) && matchesOriginFilter(job, origin)
    && (!type || job.type === type) && matchesSearch(job));
}

export function filteredActiveJobs() {
  return filteredLiveJobs().filter(job => !inQueue(job));
}

export function filteredQueue() {
  const waiting = filteredLiveJobs().filter(inQueue).sort(queueOrder);
  const type = jobsElement('filterType', HTMLSelectElement).value;
  // A launch search looks for a real job receipt. Plans have no start time.
  const hideFuture = since || selectedOriginFilter() === 'system';
  const plans = hideFuture ? [] :
    state.plannedJobs.filter(plan => !type || plan.type === type);
  const followUps = hideFuture ? [] : state.followUps.filter(job => !type || job.type === type);
  const total = state.activeJobs.filter(inQueue).length + state.plannedJobs.length + state.followUps.length;
  const count = waiting.length + plans.length + followUps.length;
  const lane = state.jobsPollState.active;
  let note = '';
  if (!lane.loaded) note = lane.error ? 'Queue could not be loaded.' : 'Loading queue…';
  else if (state.plansUnavailable) note = 'External plans could not be loaded.';
  else if (!total) note = 'Nothing queued.';
  else if (total > count) note = (total - count) + ' hidden by filters.';
  return {waiting, followUps, plans, count, note, hidden: total > count};
}

/** @param {ReturnType<typeof filteredQueue>} queue */
function renderQueueList(queue) {
  const header = jobsElement('queueHeader', HTMLButtonElement);
  header.textContent = state.jobsPollState.active.loaded ? 'Queue (' + queue.count + ')' : 'Queue';
  header.classList.toggle('selected', state.currentView === 'queue');
  // Keep scheduler order here, even for a job whose parent is also waiting.
  let html = queue.waiting.map(job => renderListItem(job, 'active')).join('');
  for (const plan of [...queue.followUps, ...queue.plans]) {
    const label = 'status' in plan ? followUpStatus(plan) : 'Planned';
    const detail = 'note' in plan ? plan.note : plan.after;
    html += '<button type="button" class="job-list-item job-plan" data-view="queue">' +
      '<span class="job-list-item-header"><span class="job-list-item-dot"></span>' +
      '<span class="job-list-item-type">' + escapeHtml(plan.title) + '</span>' +
      '<span class="job-origin-chip">' + escapeHtml(label) + '</span></span>' +
      '<span class="job-list-item-detail">' + escapeHtml(detail) + '</span></button>';
  }
  if (queue.note) html += '<div class="queue-note">' + escapeHtml(queue.note) +
    (queue.hidden ? ' <button type="button" class="btn-retry" data-show-queue>Show all</button>' : '') + '</div>';
  jobsElement('queueList', HTMLElement).innerHTML = html;
}

export function updateRunningBadge() {
  var running = filteredLiveJobs();
  var badge = jobsElement('runningBadge', HTMLElement);
  if (running.length > 0) { badge.textContent = String(running.length); badge.style.display = ''; }
  else { badge.style.display = 'none'; }
}

/** @param {string} view */
function showOverview(view) {
  state.pendingLinkedJobId = null;
  state.currentView = view;
  state.selectedJobId = null;
  state.selectedSource = null;
  if (state.sseSource) { state.sseSource.close(); state.sseSource = null; }
}

// Event delegation for job list clicks
export function bindJobListClicks() {
  jobsElement('jobListContent', HTMLElement).addEventListener('click', function(e) {
    if (!(e.target instanceof Element)) return;
    if (e.target.closest('[data-older-jobs]')) {
      state.historyLimit = Math.min(1000, state.historyLimit + 100);
      fetchHistory();
      return;
    }
    if (e.target.closest('[data-show-queue]')) {
      showOverview('queue');
      jobsElement('filterType', HTMLSelectElement).value = '';
      jobsElement('filterOrigin', HTMLSelectElement).value = '';
      clearJobSearch();
      fetchHistory();
      return;
    }
    if (e.target.closest('[data-reveal-job]')) {
      jobsElement('filterType', HTMLSelectElement).value = '';
      jobsElement('filterStatus', HTMLSelectElement).value = '';
      jobsElement('filterOrigin', HTMLSelectElement).value = '';
      jobsElement('includeRoutine', HTMLInputElement).checked = true;
      clearJobSearch();
      fetchHistory();
      return;
    }
    var viewItem = e.target.closest('[data-view]');
    if (viewItem) {
      showOverview(viewItem.getAttribute('data-view') || 'active');
      renderMainPane();
      updateList();
      return;
    }
    var item = e.target.closest('[data-job-id]');
    if (item) selectJob(item.getAttribute('data-job-id') || '', item.getAttribute('data-job-source') || '');
  });
}

/** @param {JobsRow[]} rows @param {string} action */
export function bulkTargets(rows, action) {
  return rows.filter(job => job.pausable && job.cancellable !== false && !state.cancellingJobIds[job.id]
    && (action === 'pause' ? job.status === 'running'
      : (job.status === 'paused' || job.status === 'pausing') && !job.progress?.pause_reason)).map(job => job.id);
}

/** @param {JobsRow[]} rows */
function renderBulkControls(rows) {
  if (rows.length < 2) return '';
  let controls = '';
  for (const action of ['pause', 'resume']) {
    const count = bulkTargets(rows, action).length;
    if (!count) continue;
    const label = action === 'pause' ? 'Pause shown' : 'Resume shown';
    controls += '<button type="button" class="btn-retry" data-control-jobs="' + action + '"' +
      (state.controlling ? ' disabled' : '') + '>' + label + ' (' + count + ')</button>';
  }
  return controls ? '<div class="job-bulk-controls">' + controls + '</div>' : '';
}
