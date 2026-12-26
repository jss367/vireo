// Only server-authored prose is displayed. Controls read the minimum typed
// data they need and point to known Vireo pages, never a URL from a result.
import { findJob } from './lineage.js';
import { escapeAttr, escapeHtml, reviewObservation, showToast, thumbnail } from './shared.js';
import { state } from './state.js';

/** @type {Map<string, [string, string]>} */
const destinations = new Map([
  ['prepare-inat', ['/inaturalist', 'Open iNaturalist comparison']],
  ['prepare-highlights', ['/highlights', 'Open Highlights']],
  ['edit-suggestions', ['/highlights', 'Review suggested edits']],
  ['duplicate-cleanup', ['/duplicates', 'Open Duplicates']],
  ['cache-cleanup', ['/storage', 'Open Storage']],
  ['cache-import', ['/settings', 'Open Settings']],
  ['duplicate-scan', ['/duplicates', 'Open Duplicates']],
  ['classify', ['/review', 'Review identifications']],
  ['pipeline', ['/pipeline/review', 'Open processing review']],
  ['cull', ['/cull', 'Review photos']],
  ['archive-analysis', ['/move', 'Open move plans']],
  ['card-cleanup-scan', ['/card-cleanup', 'Review card files']],
  ['card-cleanup-verify', ['/card-cleanup', 'Review card files']],
  ['browsing-cache-review', ['/storage', 'Open Storage']],
  ['video-scan', ['/browse?panel=videos', 'Browse videos']],
  ['video-analysis', ['/browse?panel=videos', 'Review videos']],
  ['video-proxy', ['/browse?panel=videos', 'Browse videos']],
]);

/** @param {JobsRow} job */
function outcomePhoto(job) {
  const result = job.result;
  if (job.status !== 'completed' || !result) return null;
  const rec = result.recommendation;
  let id;
  if (job.type === 'prepare-inat') id = rec?.inat ?? result.photo_id;
  if (job.type === 'prepare-highlights') id = rec?.primary;
  if (job.type === 'video-frame') id = result.photo_id;
  return id && Number.isSafeInteger(id) && id > 0 ? id : null;
}

/** A signed suggestion is valid only in the server process that made it.
 * Recheck the account, photo and edit through the normal review dialog.
 * @param {JobsRow} job
 */
function observationReview(job) {
  const result = job.result;
  const rec = result?.recommendation;
  const id = outcomePhoto(job);
  if (job.type !== 'prepare-inat' || !id || !result?.ok || result.photo_id !== id ||
      rec?.state !== 'ready' || rec.primary !== id || !result.comparison?.login ||
      !result.comparison.name || !result.comparison.id || !result.publication_token ||
      !state.activeJobs.some(row => row.id === job.id)) return null;
  return {id, comparison: result.comparison, preparation: result.publication_token};
}

/** @param {string} jobId */
export function reopenObservation(jobId) {
  const job = findJob(jobId, [state.historyJobs, state.activeJobs]);
  const review = job && observationReview(job);
  if (!review) {
    showToast('Reopen the iNaturalist comparison to prepare this observation again.', 'info');
    return;
  }
  reviewObservation(review.id, review.comparison, review.preparation);
}

/** @param {JobsRow} job */
export function auditLink(job) {
  const review = job.config?.review;
  const target = '/audit?job=' + encodeURIComponent(job.id) + (review ? '&library_review=' + encodeURIComponent(review) : '');
  return '<a href="' + escapeAttr(target) + '">Open audit · ' + (review ? 'Library view' : 'Workspace') + '</a>';
}

/** @param {JobsRow} job */
function operationActions(job) {
  if (job.type === 'audit') return auditLink(job);
  const base = '/api/jobs/' + encodeURIComponent(job.id) + '/reports/';
  if (job.type === 'cache-export' && job.status === 'completed') {
    return '<a href="' + base + 'bundle" download>Download analysis results</a>';
  }
  let html = '';
  if (job.type === 'inat-submit' && Array.isArray(job.result?.submitted) && job.result.submitted.length) {
    html += '<details><summary>Submitted observations</summary>';
    for (const item of job.result.submitted) {
      const id = item?.observation_id;
      if (!Number.isSafeInteger(id) || id <= 0) continue;
      html += '<div><a target="_blank" rel="noopener" href="https://www.inaturalist.org/observations/' + id +
        '">Photo ' + escapeHtml(String(item.photo_id)) + '</a>' + (item.partial ? ' · Check incomplete upload' : '') + '</div>';
    }
    html += '</details>';
  }
  if (job.result?.response_status) {
    html += '<a href="' + base + 'response" download="' + escapeAttr(job.id) + '.json">Download detailed results (JSON)</a>';
  }
  return html;
}

/** @param {JobsRow} job */
function outcomeActions(job) {
  let html = operationActions(job);
  if (observationReview(job)) {
    html += '<button type="button" class="job-review" data-review-observation="' + escapeAttr(job.id) +
      '">Review observation</button>';
  }
  const destination = destinations.get(job.type);
  if (destination && (job.status === 'completed' || job.type === 'prepare-inat') &&
      (job.type !== 'edit-suggestions' || job.result?.ready)) {
    html += '<a href="' + destination[0] + '">' + destination[1] + '</a>';
  }
  if (job.status === 'failed') html += '<a href="/logs">View recent logs</a>';
  return html ? '<div class="job-outcome-actions">' + html + '</div>' : '';
}

/** @param {JobsRow} job */
export function renderOutcome(job) {
  const interrupted = job.result?.interrupted;
  const error = !interrupted && typeof job.error === 'string' ? job.error : '';
  const summary = !interrupted && typeof job.summary === 'string' ? job.summary : '';
  const details = Array.isArray(job.result_details) ? job.result_details : [];
  let text = '';
  if (summary) text += '<div class="job-result-summary">' + escapeHtml(summary) + '</div>';
  if (error && !summary.includes(error) && !details.includes(error)) {
    text += '<div class="job-result-error">' + escapeHtml(error) + '</div>';
  }
  const lines = details.filter(line => typeof line === 'string' && line && line !== summary &&
    line !== summary + ':' && !(interrupted && line === job.result?.error));
  if (lines.length) {
    text += '<div class="job-result-details">';
    for (const line of lines) {
      text += '<div class="job-result-detail-line">' + escapeHtml(line) + '</div>';
    }
    text += '</div>';
  }
  text += outcomeActions(job);
  if (!text) return '';
  const id = outcomePhoto(job);
  const preview = id ? '<a class="job-result-photo" href="/browse?photo_id=' + id + '" aria-label="Open photo in Browse">' +
    '<img loading="lazy" src="' + escapeAttr(thumbnail({id})) + '" alt=""></a>' : '';
  return '<div class="job-outcome">' + preview + '<div>' + text + '</div></div>';
}
