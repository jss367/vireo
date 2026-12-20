// Phase 3: running the import job, following its progress stream, and Done.
// ES module.

import { byId, state } from './state.js';
import { jobLink, safeEventSource, safeFetch } from './shared.js';
import { lrShowPhase, renderCatalogs } from './catalogs.js';

/** @param {LightroomJobComplete} result @param {HTMLElement} status */
function showImportResult(result, status) {
  if (result.status === 'completed' && result.result) {
    byId('lrProgressFill').style.width = '100%';
    status.textContent = 'Complete' + (result.duration ? ' (' + result.duration + 's)' : '');
    var summary = byId('lrResult');
    summary.style.display = '';
    summary.innerHTML =
      '<span class="ok">Imported: ' + (result.result.imported || 0) + '</span><br>' +
      '<span class="skip">Skipped: ' + (result.result.skipped || 0) + '</span><br>' +
      '<span class="fail">Failed: ' + (result.result.failed || 0) + '</span>';
  } else {
    const outcome = result.status === 'cancelled' ? 'Canceled' :
      result.status === 'completed' ? 'Complete' : result.status === 'expired' ? 'Expired' : 'Failed';
    status.textContent = [outcome, ...(result.errors || [])].join(' · ');
  }
  byId('lrDoneBtn').style.display = '';
}

let launchId = '';
let jobId = '';
let started = 0;

function showJobLink() {
  jobLink('lrJobLink', 'import', jobId, started);
}

// A lost response or progress stream is never a reason to repeat the POST.
// Resolve the original launch, then follow its live or retained status.
export async function checkImport() {
  const status = byId('lrStatus');
  byId('lrCheck').hidden = true;
  status.textContent = 'Checking import status…';
  try {
    if (!jobId) {
      /** @type {{active: LightroomJobReceipt[], history?: LightroomJobReceipt[]}} */
      const jobs = await safeFetch('/api/jobs', {}, {toast: false});
      /** @param {LightroomJobReceipt} row */
      const matches = row => row.type === 'import' && row.config?.launch_id === launchId;
      let match = jobs.active.find(matches) || jobs.history?.find(matches);
      if (!match) {
        /** @type {LightroomJobReceipt[]} */
        const history = await safeFetch('/api/jobs/history?limit=100', {}, {toast: false});
        match = history.find(matches);
      }
      if (!match) throw new Error('No matching receipt yet.');
      jobId = match.id;
      showJobLink();
    }
    /** @type {LightroomJobComplete} */
    const job = await safeFetch('/api/jobs/' + encodeURIComponent(jobId), {}, {toast: false});
    if (['completed', 'failed', 'cancelled', 'expired'].includes(job.status)) {
      showImportResult(job, status);
      return;
    }
    if (!job.status) throw new Error('Missing job status.');
    status.textContent = 'Import ' + job.status + '. Checking progress…';
    setTimeout(checkImport, 2500);
  } catch (error) {
    status.textContent = (jobId ? 'Could not check import status. ' :
      'Unable to confirm whether the import started. ') +
      'Check Jobs before starting another import. ' + (error instanceof Error ? error.message : '');
    byId('lrCheck').hidden = false;
  }
}

export async function executeLrImport() {
  lrShowPhase(3);
  const fill = byId('lrProgressFill');
  const status = byId('lrStatus');
  fill.style.width = '0%';
  status.textContent = 'Starting import…';
  byId('lrReturn').hidden = true;
  byId('lrCheck').hidden = true;
  byId('lrJobLink').hidden = true;
  jobId = '';
  started = Date.now();
  launchId = crypto.getRandomValues(new Uint32Array(4)).join('-');
  const strategy = /** @type {HTMLInputElement} */ (document.querySelector('input[name=strategy]:checked')).value;
  const writeXmp = /** @type {HTMLInputElement} */ (byId('writeXmp')).checked;
  try {
    /** @type {{job_id: string}} */
    const data = await safeFetch('/api/jobs/import', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({catalogs: state.catalogs, strategy, write_xmp: writeXmp, launch_id: launchId}),
    }, {toast: false});
    if (!data?.job_id) throw new Error('Missing job id.');
    jobId = data.job_id;
    showJobLink();
    status.textContent = 'Importing…';
    safeEventSource('/api/jobs/' + encodeURIComponent(jobId) + '/stream', {
      quietError: true,
      onProgress(p) {
        if (p.total > 0) {
          fill.style.width = Math.round((p.current / p.total) * 100) + '%';
          status.textContent = p.current.toLocaleString() + ' / ' + p.total.toLocaleString() + ' files';
        }
      },
      onComplete(result) {
        showImportResult(result, status);
      },
      onError: checkImport,
    });
  } catch (error) {
    const code = Number(/** @type {{status?: number}} */ (error)?.status);
    if (!jobId && code >= 400 && code < 500 && code !== 408) {
      status.textContent = 'Import refused. ' + (error instanceof Error ? error.message : String(error));
      byId('lrReturn').hidden = false;
      return;
    }
    showJobLink();
    await checkImport();
  }
}

export function lrReset() {
  state.catalogs = [];
  renderCatalogs();
  byId('lrProgressFill').style.width = '0';
  byId('lrResult').style.display = 'none';
  byId('lrDoneBtn').style.display = 'none';
  lrShowPhase(1);
}
