// Page startup: the module the template loads. Binds the list, filter and
// detail-pane listeners, then runs the first fetches and the pollers.

import { registerPageHooks } from './shared.js';
import { isLiveStatus } from './format.js';
import { jobsElement, state } from './state.js';
import { bindDetailPaneActions } from './actions.js';
import { bindRecovery } from './recovery.js';
import { bindPartsRecovery } from './import-parts.js';
import { applyFilters, applyJobSearch, applyOriginFilter, bindJobListClicks } from './list.js';
import { fetchHistory, fetchJobs, resolvePendingLinkedJob, retryJobsPolling } from './polling.js';
import { bindTroubleshooting } from './troubleshoot.js';
import { bindSourceCleanupConfirm } from './source-cleanup.js';
import { bindRunNext } from './turns.js';
import { bindFollowUps } from './follow-ups.js';

// Preserve the old inline script's order: list clicks, the cleanup checkbox,
// detail pane clicks, then the initial fetches and pollers.
registerPageHooks({
  getSelectedJobId: () => state.selectedJobId || state.pendingLinkedJobId,
});
bindJobListClicks();
bindSourceCleanupConfirm();
bindDetailPaneActions();
bindPartsRecovery();
bindRecovery();
bindRunNext();
bindFollowUps();
bindTroubleshooting();
jobsElement('retryJobsPolling', HTMLButtonElement).addEventListener('click', retryJobsPolling);
jobsElement('includeRoutine', HTMLInputElement).addEventListener('change', () => fetchHistory());

// Escape dismisses the tooltip without moving focus or the pointer.
const awakeNote = jobsElement('keepingAwakeNote', HTMLElement);
const awakeTip = jobsElement('keepingAwakeTip', HTMLElement);
awakeNote.addEventListener('pointerenter', () => { awakeTip.hidden = false; });
awakeNote.addEventListener('focusin', () => { awakeTip.hidden = false; });
document.addEventListener('keydown', event => {
  if (event.key === 'Escape' && awakeNote.matches(':hover, :focus-within')) awakeTip.hidden = true;
});

// The type and status filters apply on change.
jobsElement('filterType', HTMLSelectElement).addEventListener('change', applyFilters);
jobsElement('filterStatus', HTMLSelectElement).addEventListener('change', applyFilters);
jobsElement('filterOrigin', HTMLSelectElement).addEventListener('change', applyOriginFilter);

// A ?job=X link is retained across polling failures: each successful apply
// retries the selection through resolvePendingLinkedJob(), and a transient
// first-snapshot failure recovers when its lane next loads. The missing
// warning only fires once both lanes have actually loaded; a user who
// picks another job or view clears the pending link (selection.js, list.js).
const linkedJobId = new URLSearchParams(window.location.search).get('job');
if (linkedJobId) {
  // Notifications can link to a system job, outside the default history filter.
  jobsElement('filterOrigin', HTMLSelectElement).value = '';
  jobsElement('includeRoutine', HTMLInputElement).checked = true;
  state.pendingLinkedJobId = linkedJobId;
} else {
  applyJobSearch();
  if (new URLSearchParams(window.location.search).get('view') === 'queue') state.currentView = 'queue';
}
let lastPoll = 0;
function refreshVisibleJobs() {
  if (document.hidden) return;
  lastPoll = Date.now();
  Promise.all([fetchJobs(true), fetchHistory(false, true)]).then(resolvePendingLinkedJob);
}
refreshVisibleJobs();
document.addEventListener('visibilitychange', refreshVisibleJobs);
window.Vireo.pollWhileVisible(() => {
  const busy = state.activeJobs.some(job => isLiveStatus(job.status));
  if (Date.now() - lastPoll < (busy ? 2000 : 10000)) return;
  lastPoll = Date.now();
  return fetchJobs(true);
}, 2000);
// Edits to older history rows can fall outside the recent jobs hint.
window.Vireo.pollWhileVisible(() => fetchHistory(false, true), 120000);
