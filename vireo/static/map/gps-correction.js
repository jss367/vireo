// Save a GPS Jumps correction, check the positions again and follow the same finding.
import { failure, followOperation, safeFetch } from './shared.js';

/** @typedef {GpsExcursion | GpsStuck} Correctable */

/** @param {string} jobId @returns {Promise<GpsFinding[]>} */
export function report(jobId) {
  return safeFetch('/api/audit/reports/' + encodeURIComponent(jobId) + '/gps', {}, {toast:false});
}

/** @param {string} jobId @param {string | null} review */
async function checkCurrent(jobId, review) {
  const index = /** @type {AuditReportIndex} */ (await safeFetch('/api/audit/reports', {}, {toast:false}));
  if (index.review !== review || index.reports.gps?.job_id !== jobId) {
    throw new Error('Open the latest GPS Jumps report to make changes.');
  }
  if (index.active) throw new Error('An audit is running. Reopen GPS Jumps when it finishes.');
}

/** @template T @param {string} url @param {object} body @returns {Promise<T>} */
function post(url, body) {
  return safeFetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)}, {toast:false});
}

/** @param {Correctable} f @param {string} jobId @param {string | null} review */
export async function checkCorrectable(f, jobId, review) {
  if (f.conflict) throw new Error('These photos have a conflicting GPS review.');
  await checkCurrent(jobId, review);
}

/**
 * Restores a reviewed finding and applies any other. A stuck position needs the chosen point.
 * @param {Correctable} f @param {string} jobId @param {string | null} review
 * @param {HTMLButtonElement[]} buttons @param {GpsPoint} [point]
 */
export async function saveCorrection(f, jobId, review, buttons, point) {
  const message = /** @type {HTMLElement} */ (document.getElementById('gpsMessage'));
  const enabled = buttons.filter(button => !button.disabled);
  enabled.forEach(button => { button.disabled = true; });
  let saved = false;
  try {
    await checkCurrent(jobId, review);
    await post('/api/audit/gps-jumps',
      {folder_id:f.folder_id, key:f.key, action:f.reviewed ? 'restore' : 'apply', ...point});
    saved = true;
    message.textContent = 'Saved. Refreshing GPS Jumps…';
    const started = /** @type {{job_id:string}} */ (await post('/api/jobs/audit', {check:'gps', review}));
    const job = await followOperation(started.job_id);
    if (job.status !== 'completed') throw failure(job);
    // Reports can change order. Only follow the same evidence into a new report.
    const next = (await report(started.job_id)).findIndex(item => item.kind === f.kind && item.key === f.key);
    if (next < 0) throw new Error('The sequence changed. Open the latest GPS Jumps report.');
    const url = new URL(location.href);
    url.searchParams.delete('job');
    url.searchParams.set('gps_job', started.job_id);
    url.searchParams.set('jump', String(next));
    location.replace(url);
  } catch (error) {
    message.textContent = (saved ? 'Saved. Could not refresh GPS Jumps. ' : '') +
      (error instanceof Error ? error.message : String(error));
    enabled.forEach(button => { button.disabled = saved; });
  }
}
