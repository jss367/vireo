// The detail pane: one job, step toggling, and the Active, Queue and History overviews.

import { jobsElement, state, stepView } from './state.js';
import { isLiveStatus } from './format.js';
import { renderJobCard } from './job-card.js';
import { renderFollowUp } from './follow-ups.js';
import { groupOperations } from './lineage.js';
import { filteredActiveJobs, filteredHistory, filteredQueue } from './list.js';
import { escapeHtml } from './shared.js';

/**
 * Cards for ``rows``, each operation's follow-ups indented under its root.
 * @param {JobsRow[]} rows @param {(job: JobsRow) => {workspaceName?: string}} optionsFor
 */
function renderOperationCards(rows, optionsFor) {
  var html = '';
  groupOperations(rows).forEach(function(group) {
    html += renderJobCard(group.root, optionsFor(group.root));
    group.followUps.forEach(function(j) {
      html += renderJobCard(j, Object.assign({ followUp: true }, optionsFor(j)));
    });
  });
  return html;
}

/** @param {JobsRow} job */ export function renderDetail(job) {
  // /api/jobs retains finished jobs for an hour but omits their result.
  // Once history arrives use the full row for review and recovery controls.
  if (!isLiveStatus(job.status)) {
    const full = state.historyJobs.find(row => row.id === job.id);
    if (full) return renderHistoryDetail(full);
  }
  var pane = jobsElement('jobDetailPane', HTMLElement);
  pane.innerHTML = '<div style="padding:16px 24px 0;">' + renderJobCard(job) + '</div>';
  var activeStep = pane.querySelector('.tree-status-icon.running');
  if (activeStep) activeStep.closest('.tree-step')?.scrollIntoView({ block: 'nearest' });
}

/** @param {Element} header */ export function toggleStep(header) {
  const jobId = header.getAttribute('data-step-job');
  const stepId = header.getAttribute('data-toggle-step');
  if (!jobId || !stepId) return;
  stepView(jobId, stepId).collapsed = header.getAttribute('aria-expanded') === 'true';
  if (!state.selectedJobId) return renderMainPane();
  var job = state.activeJobs.find(function(j) { return j.id === state.selectedJobId; });
  if (job) renderDetail(job);
  else {
    job = state.historyJobs.find(function(j) { return j.id === state.selectedJobId; });
    if (job) renderHistoryDetail(job);
  }
}

/** @param {JobsRow} job */ export function renderHistoryDetail(job) {
  var pane = jobsElement('jobDetailPane', HTMLElement);
  pane.innerHTML = '<div style="padding:16px 24px 0;">' + renderJobCard(job) + '</div>';
}

export function renderMainPane() {
  if (state.currentView === 'active') {
    renderActiveOverview();
  } else if (state.currentView === 'queue') {
    renderQueueOverview();
  } else if (state.currentView === 'history') {
    renderHistoryOverview();
  }
  // Individual job selection handled by existing selectJob flow
}

export function renderActiveOverview() {
  var pane = jobsElement('jobDetailPane', HTMLElement);
  if (!state.jobsPollState.active.loaded) {
    pane.innerHTML = '<div class="jobs-overview-empty">' +
      (state.jobsPollState.active.error ? 'Active jobs could not be loaded. Retrying automatically.' : 'Loading active jobs…') + '</div>';
    return;
  }
  var running = filteredActiveJobs();

  if (running.length === 0) {
    if (filteredQueue().count) {
      renderQueueOverview();
      return;
    }
    pane.innerHTML = '<div class="jobs-overview-empty">No active jobs match the current filter.<br><span style="font-size:12px;margin-top:8px;display:inline-block;">Import new photos from Import, process library photos from Process, or run individual jobs from Browse.</span></div>';
    return;
  }

  const cards = renderOperationCards(running, () => ({}));
  const html = '<div style="padding:16px 24px 0;">' + cards + '</div>';
  pane.innerHTML = html;
}

export function renderQueueOverview() {
  const queue = filteredQueue();
  let html = '<div class="queue-overview"><h2>Queue</h2>';
  for (const job of queue.waiting) html += renderJobCard(job);
  for (const row of queue.followUps) html += renderFollowUp(row);
  if (queue.plans.length) {
    html += '<h3>Planned outside Vireo</h3>' +
      '<p>Job controls appear when each step is submitted to Vireo.</p><ol class="queue-plans">';
    for (const plan of queue.plans) {
      html += '<li><strong>' + escapeHtml(plan.title) + '</strong> ' +
        '<span class="queue-source">Planned by ' + escapeHtml(plan.source) + '</span>' +
        '<p>' + escapeHtml(plan.after) + '</p></li>';
    }
    html += '</ol>';
  }
  if (queue.note) html += '<p>' + escapeHtml(queue.note) + '</p>';
  jobsElement('jobDetailPane', HTMLElement).innerHTML = html + '</div>';
}

export function renderHistoryOverview() {
  var pane = jobsElement('jobDetailPane', HTMLElement);
  if (!state.jobsPollState.history.loaded) {
    pane.innerHTML = '<div class="jobs-overview-empty">' +
      (state.jobsPollState.history.error
        ? escapeHtml('Job history could not be loaded.' +
          (state.jobsPollState.history.errorDetail ? ' ' + state.jobsPollState.history.errorDetail : '') +
          ' Retrying automatically.')
        : 'Loading job history…') + '</div>';
    return;
  }
  var filtered = filteredHistory();

  if (filtered.length === 0) {
    pane.innerHTML = '<div class="jobs-overview-empty">No job history matches the current filters.</div>';
    return;
  }

  // Date range note
  var oldest = filtered[filtered.length - 1];
  var oldestDate = new Date(oldest?.started_at || '').toLocaleDateString();
  var html = '<div style="padding:16px 24px 0;">';
  html += '<div style="font-size:12px;color:var(--text-ghost);margin-bottom:12px;">Showing ' +
    filtered.length + ' jobs back to ' + oldestDate + '</div>';

  html += renderOperationCards(filtered, function() { return {}; });

  html += '</div>';
  pane.innerHTML = html;
}
