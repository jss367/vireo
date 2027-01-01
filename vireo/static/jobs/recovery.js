// Restart a retained job or control the eligible jobs in the active list.
import { state } from './state.js';
import { bulkTargets, filteredActiveJobs, updateList } from './list.js';
import { selectJob } from './selection.js';
import { fetchJobs, fetchHistory } from './polling.js';
import { showToast } from './shared.js';

/** @param {string} path @param {object} body */
async function postControl(path, body) {
  const response = await fetch(path, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
  });
  /** @type {{job_id?:string; error?:string; changed?:string[]; joined?:boolean}} */
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Could not change the job. Refresh Jobs and try again.');
  return data;
}

/** @param {HTMLButtonElement} button @param {string} id */
async function restartJob(button, id) {
  if (state.restarting.has(id)) return;
  const view = state.currentView;
  state.restarting.add(id);
  button.disabled = true;
  try {
    const data = await postControl('/api/jobs/' + encodeURIComponent(id) + '/restart', {});
    const child = data.job_id;
    if (!child) throw new Error('No job was returned. Check Jobs before trying again.');
    showToast(data.joined ? 'This run already exists.' : 'Started a new run.', 'info');
    await fetchJobs();
    state.restarting.delete(id);
    await fetchHistory();
    if (view === state.currentView) selectJob(child, state.activeJobs.some(row => row.id === child) ? 'active' : 'history');
  } catch (error) {
    showToast(error instanceof Error ? error.message : String(error), 'error');
  } finally {
    if (state.restarting.delete(id)) fetchHistory();
    button.disabled = false;
  }
}

/** @param {string} action */
async function controlVisible(action) {
  if (state.controlling) return;
  const ids = bulkTargets(filteredActiveJobs(), action);
  if (!ids.length) return;
  state.controlling = true;
  updateList();
  try {
    const data = await postControl('/api/jobs/control', {action, job_ids: ids});
    const count = data.changed?.length ?? 0;
    showToast((action === 'pause' ? 'Pause requested for ' : 'Resumed ') + count + ' of ' + ids.length +
      (ids.length === 1 ? ' job.' : ' jobs.'), 'info');
  } catch (error) {
    showToast(error instanceof Error ? error.message : String(error), 'error');
  } finally {
    await fetchJobs();
    state.controlling = false;
    updateList();
  }
}

export function bindRecovery() {
  document.getElementById('jobDetailPane')?.addEventListener('click', event => {
    if (!(event.target instanceof Element)) return;
    const button = event.target.closest('[data-restart-job]');
    const id = button?.getAttribute('data-restart-job');
    if (button instanceof HTMLButtonElement && id) restartJob(button, id);
  });
  document.getElementById('activeList')?.addEventListener('click', event => {
    if (!(event.target instanceof Element)) return;
    const action = event.target.closest('[data-control-jobs]')?.getAttribute('data-control-jobs');
    if (action) controlVisible(action);
  });
}
