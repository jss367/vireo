// One server job owns the plan. This page can join it or open its saved
// reports. Only the selected check's findings cross the wire.
import { byId, errorMessage, showCheckError } from './helpers.js';
import { safeFetch, estimateSuffix } from './shared.js';
import { CHECK_LABELS } from './state.js';
import { bindTabs, loadSummary, switchTab } from './summary.js';

const params = new URLSearchParams(location.search);
const review = params.get('library_review');
let linked = params.get('job');
let busy = false;
let selected = 'drift';
let generation = 0;
/** @type {AuditReportIndex['reports']} */
let reports = {};
/** @type {Map<string,string>} */
const displayed = new Map();
/** @type {Record<string,(payload:any, jobId:string) => void>} */
let render = {};

/** @param {boolean} value */
function setBusy(value) {
  busy = value;
  for (const button of document.querySelectorAll('button[data-check]')) {
    if (button instanceof HTMLButtonElement) button.disabled = value;
  }
  guardRepairs();
}

// Reading, paging and expanding findings stays available during a long
// scan. Only the current report can start a repair and its follow-up scan.
export function guardRepairs() {
  const report = reports[selected];
  const locked = busy || report?.superseded || (report && displayed.get(selected) !== report.job_id + report.ran_at);
  const actions = '.tab-panel.active button:not([data-check],[data-read-only])';
  for (const button of document.querySelectorAll(actions)) {
    if (button instanceof HTMLButtonElement) button.inert = !!locked;
  }
}

/** @param {string} text */
function status(text) {
  const line = byId('auditStatus');
  line.style.color = '';
  line.textContent = text;
}

/** @param {string} check */
async function select(check) {
  if (!Object.hasOwn(render, check)) return;
  selected = check;
  switchTab(check);
  guardRepairs();
  const seq = ++generation;
  const note = byId('reportDate');
  note.style.color = '';
  const report = reports[check];
  if (!report) {
    note.textContent = linked ? 'No saved result for this check in this run.' : '';
    return;
  }
  const rules = report.version ? ' · Rules v' + report.version :
    ['untracked', 'sidecars', 'integrity'].includes(check) ? '' : ' · Legacy report, rules unknown';
  const saved = 'Checked ' + new Date(report.ran_at).toLocaleString() + rules +
    (report.superseded ? ' · An updated report is available. Open the latest results to make changes.' : '');
  const version = report.job_id + report.ran_at;
  if (displayed.get(check) === version) {
    note.textContent = saved;
    return;
  }
  note.textContent = 'Loading saved results…';
  try {
    const data = await safeFetch('/api/audit/reports/' + encodeURIComponent(report.job_id) + '/' + check, {}, {toast:false});
    if (generation !== seq) return;
    render[check]?.(data, report.job_id);
    displayed.set(check, version);
    guardRepairs();
    note.textContent = saved;
  } catch (error) {
    if (generation === seq) showCheckError(note, error);
  }
}

async function index() {
  const path = '/api/audit/reports' + (linked ? '?job_id=' + encodeURIComponent(linked) : '');
  const data = /** @type {AuditReportIndex} */ (await safeFetch(path, {}, {toast:false}));
  if (data.review !== review) throw new Error('The review changed. Reopen Audit from Library.');
  reports = data.reports;
  const latest = /** @type {HTMLAnchorElement} */ (byId('latestAudit'));
  latest.hidden = !linked;
  if (linked) {
    const url = new URL(location.href);
    url.searchParams.delete('job');
    url.searchParams.set('latest', '1');
    latest.href = url.href;
  }
  for (const [key, report] of Object.entries(reports)) {
    const badge = document.querySelector('.tab[data-tab="' + key + '"] .badge');
    if (badge && key !== 'integrity') badge.textContent = report.problem_count.toLocaleString();
  }
  byId('auditScope').textContent = review ? 'Fixed review · ' + data.name : data.name;
  return data.active;
}

/** @param {AuditRun} job */
function progress(job) {
  const p = job.progress || {};
  const line = [job.status === 'running' ? p.phase || 'Starting audit…' : 'Audit ' + job.status];
  if (job.steps.length > 1) {
    const current = job.steps.findIndex(step => step.status === 'running');
    if (current >= 0) line.unshift('Check ' + (current + 1) + ' of ' + job.steps.length);
  }
  const bar = /** @type {HTMLProgressElement} */ (byId('auditProgress'));
  bar.hidden = false;
  if (p.total) {
    bar.max = p.total;
    bar.value = p.current || 0;
    line.push(bar.value.toLocaleString() + ' of ' + bar.max.toLocaleString() +
      (job.status === 'running' ? estimateSuffix(p) : ''));
  } else {
    bar.removeAttribute('value');
    if (p.current) line.push(p.current.toLocaleString() + ' entries scanned');
  }
  if (p.current_file) line.push(p.current_file);
  status(line.join(' · '));
}

/** @param {string} id */
async function follow(id) {
  const link = /** @type {HTMLAnchorElement} */ (byId('auditJob'));
  link.href = '/jobs?job=' + encodeURIComponent(id);
  link.hidden = false;
  let finished = 0;
  while (true) {
    const job = /** @type {AuditRun} */ (await safeFetch('/api/jobs/' + encodeURIComponent(id), {}, {toast:false}));
    if (job.type !== 'audit' || (job.config.review || null) !== review) {
      throw new Error('This job belongs to a different audit. Open it from Jobs.');
    }
    if (!['running', 'pausing', 'paused', 'queued'].includes(job.status)) {
      await index();
      await loadSummary();
      await select(selected);
      if (job.status === 'failed') throw new Error(job.errors?.[0] || 'Audit failed. See Jobs for details.');
      status(job.status === 'completed' ? job.result?.summary || 'Audit completed' :
        'Audit ' + job.status + '. Finished checks are saved.');
      return;
    }
    progress(job);
    const done = job.steps.filter(step => step.status === 'completed').length;
    if (done !== finished) {
      finished = done;
      await index();
      void loadSummary();
      void select(selected);
    }
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
}

/** @param {string} check */
export async function startAudit(check) {
  if (busy) return;
  setBusy(true);
  status('Starting audit…');
  try {
    const started = /** @type {{job_id:string}} */ (await safeFetch('/api/jobs/audit', {
      method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({check, review}),
    }, {toast:false}));
    if (linked) {
      linked = null;
      byId('latestAudit').hidden = true;
      const url = new URL(location.href);
      url.searchParams.delete('job');
      history.replaceState(null, '', url);
    }
    if (check === 'integrity') void select('integrity');
    if (['photos', 'outstanding'].includes(check) && selected === 'integrity') void select('drift');
    await follow(started.job_id);
  } catch (error) {
    showCheckError(byId('auditStatus'), errorMessage(error) + ' Check Jobs before retrying.');
  } finally {
    byId('auditProgress').hidden = true;
    setBusy(false);
  }
}

/** @param {typeof render} renderers */
export async function bindAudit(renderers) {
  render = renderers;
  setBusy(true);
  bindTabs(select);
  if (review) {
    byId('scopeNote').hidden = false;
    byId('folderChecks').hidden = true;
    for (const name of ['untracked','sidecars']) {
      document.querySelector('.tab[data-tab="' + name + '"]')?.remove();
      delete render[name];
    }
  }
  for (const button of document.querySelectorAll('button[data-check]')) {
    if (button instanceof HTMLButtonElement) button.addEventListener('click', () => startAudit(button.dataset.check || ''));
  }
  try {
    const active = await index();
    const target = location.hash.slice(1);
    const keys = Object.keys(reports);
    const initial = Object.hasOwn(CHECK_LABELS, target) && Object.hasOwn(render, target) ? target :
      linked && keys.length === 1 ? keys[0] : selected;
    const id = linked || active;
    if (id) {
      selected = initial || 'drift';
      switchTab(selected);
      await follow(id);
    } else {
      await select(initial || 'drift');
    }
  } catch (error) {
    showCheckError(byId('auditStatus'), error);
  } finally {
    byId('auditProgress').hidden = true;
    setBusy(false);
  }
}
