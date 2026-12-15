/* Proposals are reviewed on the signed original. Only Save writes a region. */
import { safeFetch, showToast } from '../navbar-shared-helpers.js';
import { openSubjectBox } from './subject-box.js';

/** @param {NavSubjectSearch} result @param {() => boolean} current @param {(data: NavSubjectData) => void} saved */
function reviewMatches(result, current, saved) {
  let index = 0;
  function next() {
    if (!current() || index >= result.proposals.length) return;
    const proposal = result.proposals[index++];
    if (!proposal) return;
    openSubjectBox(proposal.photo_id, data => {
      if (!current()) return;
      saved(data);
      // The other suggestions on this frame predate the new primary.
      while (result.proposals[index]?.photo_id === proposal.photo_id) index++;
      next();
    }, undefined, {proposal, current, skip: next, position: 'Suggestion ' + index + ' of ' + result.proposals.length});
  }
  next();
}

/** @param {NavSubjectData} data @param {'photo' | 'burst'} mode @param {HTMLElement} status
 *  @param {() => boolean} current @param {(data: NavSubjectData) => void} saved */
export async function searchSubjects(data, mode, status, current, saved) {
  const subject = data.subjects.find(item => item.is_primary);
  const body = {mode, workspace_id: data.workspace_id, detection_id: subject?.id, revision: subject?.revision};
  status.textContent = mode === 'burst' ? 'Checking nearby frames…' : 'Looking for animals in this photo…';
  const {job_id} = /** @type {{job_id: string}} */ (await safeFetch('/api/photos/' + data.photo_id + '/subjects/search', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)
  }, {toast: false}));
  while (current()) {
    const job = /** @type {{status: string; error?: string; errors?: string[]; progress?: {phase?: string; current: number; total: number}; result?: NavSubjectSearch}} */ (
      await safeFetch('/api/jobs/' + job_id, {}, {toast: false}));
    if (!current()) break;
    if (job.status === 'completed' && job.result) {
      const result = job.result;
      if (result.warning) showToast(result.warning, 'warning');
      if (result.skipped[0]) showToast(result.summary + '. ' + result.skipped[0].reason, 'warning');
      if (result.proposals.length) reviewMatches(result, current, saved);
      else if (!result.warning && !result.skipped[0]) showToast(result.checked ? 'No new regions found. You can still draw a subject box.'
        : 'No nearby photos in this burst.', 'info');
      return;
    }
    if (['failed', 'cancelled', 'completed'].includes(job.status)) {
      throw new Error(job.error || job.errors?.[0] || 'Subject search stopped.');
    }
    const progress = job.progress;
    if (progress?.phase) status.textContent = progress.phase +
      (progress.total > 1 ? ' · ' + progress.current + ' of ' + progress.total : '…');
    await new Promise(resolve => setTimeout(resolve, 750));
  }
  // The dialog belongs to the original lightbox session. No one can
  // review a late result once that session has moved on.
  await safeFetch('/api/jobs/' + job_id + '/cancel', {method: 'POST'}, {toast: false});
}
