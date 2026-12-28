// A split import that stopped early: the button that imports the photos it has
// left, or a link to the run that already took them.
// ES module.

import { isLiveStatus } from './format.js';
import { fetchHistory, fetchJobs } from './polling.js';
import { escapeAttr, escapeHtml, showToast } from './shared.js';
import { state } from './state.js';

/** Requests in flight, by job id, so a redraw keeps the button disabled. @type {Set<string>} */
const pending = new Set();

/** @param {JobsRow} job */
function laterRun(job) {
  if (job.continuation_job_id) return {id: job.continuation_job_id};
  return state.activeJobs.concat(state.historyJobs).find(
    (other) => other.type === 'import-parts' && other.parent_job_id === job.id);
}

/** @param {JobsRow} job */
export function renderPartsRecovery(job) {
  const left = job.result?.photos_remaining || 0;
  if (job.type !== 'import-parts' || isLiveStatus(job.status) || !left) return '';
  const count = left.toLocaleString() + (left === 1 ? ' photo' : ' photos');
  const later = laterRun(job);
  const body = later
    ? 'A later run took over the remaining ' + count + '. <button class="btn-retry" data-show-job="'
      + escapeAttr(later.id) + '">Show that import</button>'
    : '<button class="btn-retry" data-continue-parts="' + escapeAttr(job.id) + '"'
      + (pending.has(job.id) ? ' disabled' : '') + '>Import the remaining ' + escapeHtml(count) + '</button>'
      + '<span style="margin-left:8px;">Uses the same source, destination and settings.</span>';
  return '<div style="padding:10px 0 2px;font-size:12px;color:var(--text-muted);">' + body + '</div>';
}

/** @param {HTMLButtonElement} button @param {string} jobId */
async function continueParts(button, jobId) {
  if (pending.has(jobId)) return;
  pending.add(jobId);
  button.disabled = true;
  try {
    const response = await fetch('/api/jobs/import-parts/' + encodeURIComponent(jobId) + '/continue', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}',
    });
    /** @type {{job_id?: string; error?: string}} */ const data = await response.json().catch(() => ({}));
    if (!response.ok || !data.job_id) throw new Error(data.error || 'The import could not continue.');
    showToast('Importing the remaining photos.', 'info');
    state.selectedJobId = data.job_id;
    state.selectedSource = 'active';
    state.currentView = data.job_id;
    fetchJobs();
  } catch (error) {
    button.disabled = false;
    showToast(error instanceof Error ? error.message : String(error), 'error');
    fetchJobs();
    fetchHistory();
  } finally {
    pending.delete(jobId);
  }
}

export function bindPartsRecovery() {
  document.getElementById('jobDetailPane')?.addEventListener('click', (event) => {
    if (!(event.target instanceof Element)) return;
    const button = event.target.closest('[data-continue-parts]');
    const jobId = button?.getAttribute('data-continue-parts');
    if (button instanceof HTMLButtonElement && jobId) continueParts(button, jobId);
  });
}
