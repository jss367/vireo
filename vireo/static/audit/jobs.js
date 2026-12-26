import {estimateSuffix, failure, followOperation, reportUrl, safeFetch} from './shared.js';
import {byId} from './helpers.js';
// Load findings when a tab is opened, so a large report never blocks the others.
/** @type {Map<string,string>} */
export const reports = new Map();

export const scoped = new URLSearchParams(location.search).has('library_review');
/** @typedef {Record<string, any>} Job */

/** @param {Job} job */
function update(job) {
  const p = job.progress || {};
  const link = document.createElement('a');
  link.href = '/jobs?job=' + encodeURIComponent(job.id);
  link.textContent = 'View in Jobs';
  const count = p.total ? ' · ' + p.current.toLocaleString() + ' of ' + p.total.toLocaleString() : '';
  const terminal = ['completed','failed','cancelled'].includes(job.status);
  const outcome = job.status === 'completed' ? '' : job.status + ' · ';
  const label = terminal
    ? outcome + (job.result?.summary || job.summary || 'No checks finished')
    : (p.phase || 'Starting audit…') + count + estimateSuffix(p);
  byId('auditActivity').replaceChildren(label + ' · ', link);
}

/** @param {string} check @param {string} [id] */
export async function auditJob(check, id) {
  if (scoped && !new URLSearchParams(location.search).get('library_review')) {
    throw new Error('Reopen the view in the Library before running an audit.');
  }
  if (!id) {
    const launch = /** @type {{job_id: string}} */ (await safeFetch('/api/jobs/audit', {
      method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({check}),
    }, {toast:false}));
    if (check === 'all') reports.clear();
    else reports.delete(check);
    id = launch.job_id;
  }
  const url = new URL(location.href);
  url.searchParams.set('job', id);
  history.replaceState(history.state, '', url);
  return followOperation(id, job => {
    if (job.type !== 'audit' || (job.config?.review || null) !== url.searchParams.get('library_review')) {
      throw new Error('Open this audit from Jobs to see the correct set of photos.');
    }
    update(job);
  });
}

/** @template T @param {string} key @param {string} [id] @returns {Promise<T>} */
export async function scan(key, id) {
  if (!id) {
    const job = await auditJob(key);
    if (!(key in (job.result?.counts || {}))) throw failure(job);
    id = job.id;
  }
  const result = /** @type {T} */ (await safeFetch(reportUrl(String(id), key), {}, {toast:false}));
  if (reports.get(key) === id) reports.delete(key);
  return result;
}

/** @param {Job} job */
export function registerReports(job) {
  reports.clear();
  for (const [key, count] of Object.entries(job.result?.counts || {})) {
    reports.set(key, job.id);
    const badge = document.querySelector('.tab[data-tab="' + CSS.escape(key) + '"] .badge');
    if (badge) badge.textContent = Number(count).toLocaleString();
  }
}
