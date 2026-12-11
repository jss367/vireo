// The detail pane: one job, step toggling, and the Active/History overviews.

import { jobsElement, state, stepView } from './state.js';
import { renderJobCard } from './job-card.js';
import { groupOperations } from './lineage.js';
import { filteredActiveJobs, filteredHistory } from './list.js';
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
    pane.innerHTML = '<div class="jobs-overview-empty">No active jobs match the current filter.<br><span style="font-size:12px;margin-top:8px;display:inline-block;">Import new photos from Import, process workspace photos from Process, or run individual jobs from Browse.</span></div>';
    return;
  }

  // A null workspace_id means the job is workspace-agnostic (the startup
  // working-copy / thumb_path backfills operate on photos, which are
  // global). Those belong with the current workspace's jobs — they are
  // running for this workspace as much as any other — not under "Other
  // Workspaces", and their badge has to say so rather than naming a
  // workspace they don't have.
  var thisWs = running.filter(function(j) {
    return j.workspace_id == null || j.workspace_id === state.activeWsId;
  });
  var otherWs = running.filter(function(j) {
    return j.workspace_id != null && j.workspace_id !== state.activeWsId;
  });

  var html = '<div style="padding:16px 24px 0;">';

  html += renderOperationCards(thisWs, function(j) {
    return j.workspace_id == null ? { workspaceName: 'All workspaces' } : {};
  });

  if (otherWs.length > 0) {
    html += '<div class="jobs-overview-divider">Other Workspaces</div>';
    html += renderOperationCards(otherWs, function(j) {
      return { workspaceName: state.workspaceNames[j.workspace_id ?? -1] || ('Workspace ' + j.workspace_id) };
    });
  }

  html += '</div>';
  pane.innerHTML = html;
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
