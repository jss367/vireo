// Jobs Vireo can start after another job or website inspection.
import { jobsElement, state } from './state.js';
import { escapeAttr, escapeHtml, formatJobType, safeFetch, showToast } from './shared.js';
import { isLiveStatus } from './format.js';
import { fetchJobs } from './polling.js';
import { selectJob } from './selection.js';

/** @param {JobsFollowUp} row */
export function followUpStatus(row) {
  return {waiting:'Waiting', blocked:'Blocked', inspect:'Inspect website'}[row.status];
}

/** @param {JobsFollowUp} row */
export function renderFollowUp(row) {
  /** @param {string} action @param {string} label */
  function button(action, label) {
    return '<button type="button" class="btn-retry" data-queue-action="' + action +
      '" data-export="' + escapeAttr(row.export) + '">' + escapeHtml(label) + '</button>';
  }
  const controls = row.status === 'inspect' ?
    button('open', 'Open website') + button('approve', 'I inspected the website · Start review') : '';
  return '<section class="job-card queue-follow-up"><div class="job-card-header">' +
    '<span class="job-detail-title">' + escapeHtml(row.title) + '</span>' +
    '<span class="job-detail-status queued">' + escapeHtml(followUpStatus(row)) + '</span></div>' +
    '<div class="job-turn-note">' + escapeHtml(row.note) + '</div>' +
    '<div class="job-detail-meta">' + escapeHtml(row.destination) +
    ' <a href="/jobs?job=' + encodeURIComponent(row.export) + '">View export</a></div>' +
    '<div class="job-recovery">' + controls + button('remove', 'Remove review') + '</div></section>';
}

/** @param {HTMLButtonElement} button */
async function changeFollowUp(button) {
  const {queueAction, export: exportId} = button.dataset;
  if (!queueAction || !exportId) return;
  button.disabled = true;
  const path = '/api/jobs/' + encodeURIComponent(exportId) +
    (queueAction === 'open' ? '/published-site' : '/website-review');
  try {
    /** @type {{job_id?:string;ok?:boolean;reason?:string}} */
    const result = await safeFetch(path, {
      method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({action:queueAction}),
    });
    if (result.ok === false) showToast(result.reason || 'Could not open the website.', 'error');
    await fetchJobs();
    if (result.job_id && state.currentView === 'queue') selectJob(result.job_id, 'active');
  } catch {
    // safeFetch shows the server's message. Refresh after a stale control.
    await fetchJobs();
  } finally {
    button.disabled = false;
  }
}

/** @param {JobsRow} job */
function jobName(job) {
  return (job.config?.collection_name || formatJobType(job.type)) +
    ' · ' + new Date(job.started_at).toLocaleString();
}

function bindQueueMode() {
  const checkbox = jobsElement('holdNewJobs', HTMLInputElement);
  function sync() {
    try { checkbox.checked = sessionStorage.getItem('vireo.holdJobs') === 'yes'; }
    catch { checkbox.disabled = true; }
    jobsElement('queueModeLink', HTMLAnchorElement).hidden = !checkbox.checked;
    jobsElement('queueHelp', HTMLElement).hidden = !checkbox.checked;
  }
  checkbox.addEventListener('change', () => {
    try {
      if (checkbox.checked) sessionStorage.setItem('vireo.holdJobs', 'yes');
      else sessionStorage.removeItem('vireo.holdJobs');
    } catch { showToast('Could not save this tab’s queue setting.', 'error'); }
    sync();
  });
  window.addEventListener('pageshow', sync);
  sync();
}

// Keep the picker outside the frequently refreshed job cards.
function bindJobTiming() {
  const dialog = jobsElement('jobTiming', HTMLDialogElement);
  const choice = jobsElement('jobTimingChoice', HTMLSelectElement);
  const form = jobsElement('jobTimingForm', HTMLFormElement);
  jobsElement('jobDetailPane', HTMLElement).addEventListener('click', event => {
    const button = event.target instanceof Element && event.target.closest('[data-job-timing]');
    if (!(button instanceof HTMLButtonElement)) return;
    const job = state.activeJobs.find(j => j.id === button.dataset.jobTiming);
    if (!job) return;
    dialog.dataset.id = job.id;
    jobsElement('jobTimingTitle', HTMLElement).textContent = 'When to start ' + jobName(job);
    choice.replaceChildren(new Option('Start when resources are available', ''), new Option('Keep on hold', 'hold'));
    for (const other of state.activeJobs) {
      if (other.id !== job.id && !other.ephemeral && isLiveStatus(other.status) &&
          (other.workspace_id == null || other.workspace_id === state.activeWsId)) choice.add(new Option('After ' + jobName(other), other.id));
    }
    choice.value = job.queue_gate ? (job.queue_gate.blocked ? 'hold' : job.queue_gate.after || 'hold') : '';
    dialog.showModal();
  });
  jobsElement('jobTimingCancel', HTMLButtonElement).addEventListener('click', () => dialog.close());
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const id = dialog.dataset.id;
    if (!id) return;
    dialog.close();
    try {
      await safeFetch('/api/jobs/' + encodeURIComponent(id) + '/queue', {
        method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({after:choice.value || null}),
      });
    } catch { /* safeFetch shows the server's explanation. */ }
    await fetchJobs();
  });
}

export function bindFollowUps() {
  bindQueueMode();
  bindJobTiming();
  jobsElement('jobDetailPane', HTMLElement).addEventListener('click', event => {
    const button = event.target instanceof Element && event.target.closest('[data-queue-action]');
    if (button instanceof HTMLButtonElement) void changeFollowUp(button);
  });
}
