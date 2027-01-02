// Jobs that wait for their turn: what they wait for, and the Run next button.

import { fetchJobs } from './polling.js';
import { escapeAttr, formatJobType, showToast } from './shared.js';
import { jobsElement } from './state.js';

/** Whether a started job is only waiting for others. @param {JobsRow} job */
export function isWaitingForTurn(job) {
  return job.status === 'running' && !!job.waiting_on?.length;
}

/** The status to show; the server still calls a waiting job "running". @param {JobsRow} job */
export function shownStatus(job) {
  return isWaitingForTurn(job) ? 'waiting' : job.status;
}

/** @param {JobsRow} job */
export function inQueue(job) {
  return job.status === 'queued' || isWaitingForTurn(job);
}

/** Keep the runner's registration order for equal priorities. Process has
 * its own queue, with explicit positions independent of comparison turns.
 * @param {JobsRow} a @param {JobsRow} b */
export function queueOrder(a, b) {
  if (a.status === 'queued' && b.status === 'queued') {
    return (a.queue_position ?? Infinity) - (b.queue_position ?? Infinity);
  }
  if (a.status === 'queued') return 1;
  if (b.status === 'queued') return -1;
  return (b.run_next_rank || 0) - (a.run_next_rank || 0);
}

/** @param {JobsRow} job */
function blockerNames(job) {
  const names = [...new Set((job.waiting_on || []).map(other => (
    other.type === job.type ? 'another ' + formatJobType(other.type) + ' job' : formatJobType(other.type)
  )))];
  if (names.length < 2) return names[0] || '';
  return names.slice(0, -1).join(', ') + ' and ' + names[names.length - 1];
}

/** One sentence on what a live job waits for, or ''. @param {JobsRow} job */
export function waitingText(job) {
  if (job.status === 'queued') {
    const gate = job.queue_gate;
    if (gate?.blocked) return 'Blocked. ' + gate.blocked;
    if (gate?.after) return 'Waiting for ' + gate.label + ' to finish successfully.';
    if (gate) return 'On hold until you choose when to start.';
    if (!job.queue_position) return '';
    return job.queue_position === 1 ? 'Next in line to start.' : 'Number ' + job.queue_position + ' in line to start.';
  }
  if (!isWaitingForTurn(job)) return '';
  const names = blockerNames(job);
  if (job.wants_library || (job.parked && job.run_next_rank)) {
    return 'Runs next, as soon as ' + names + ' reaches a safe stopping point.';
  }
  if (job.parked) return 'Waiting for ' + names + '. Goes ahead on its own when that finishes.';
  return 'Waiting for ' + names + ' to finish.';
}

/** @param {JobsRow} job */
export function renderRunNext(job) {
  if (!job.can_run_next) return '';
  return '<button type="button" class="btn-pause" data-run-next="' + escapeAttr(job.id) +
    '" title="Put this job ahead of the others that are waiting. A comparison that is running steps aside and continues afterward.">Run next</button>';
}

/** Ask the server to put a job first. @param {HTMLButtonElement} button */
async function requestRunNext(button) {
  const id = button.getAttribute('data-run-next');
  if (!id) return;
  button.disabled = true;
  try {
    const response = await fetch('/api/jobs/' + encodeURIComponent(id) + '/run-next', {method: 'POST'});
    if (!response.ok) {
      const data = await response.json().catch(() => ({}));
      throw new Error(data.error || 'Unable to run this job next');
    }
    showToast('This job runs next.', 'info');
  } catch (error) {
    showToast(error instanceof Error ? error.message : 'Unable to run this job next', 'error');
  }
  fetchJobs();
}

export function bindRunNext() {
  jobsElement('jobDetailPane', HTMLElement).addEventListener('click', event => {
    const button = event.target instanceof Element && event.target.closest('[data-run-next]');
    if (button instanceof HTMLButtonElement) requestRunNext(button);
  });
}
