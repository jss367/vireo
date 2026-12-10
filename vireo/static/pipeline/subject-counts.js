// The "Workspace subject evidence" disclosure: its counts load each time it opens.
// ES module.

import { safeFetch } from './shared.js';

// The newest toggle of the disclosure. A response for an older one is
// dropped, and closing it counts, so counts that arrive after it was closed
// and reopened cannot replace the newer ones.
let subjectCountsRequest = 0;

export function bindSubjectCounts() {
  document.getElementById('subjectCounts')?.addEventListener('toggle', async function(event) {
    if (!(event.target instanceof HTMLDetailsElement)) return;
    const requestId = ++subjectCountsRequest;
    if (!event.target.open) return;
    const result = document.getElementById('subjectCountsResult');
    if (!result) return;
    result.textContent = 'Checking workspace…';
    try {
      const counts = /** @type {{unnamed: number, stale_mask: number, stale_score: number, unverified_box?: number}} */ (
        await safeFetch('/api/audit/subjects/counts', {}, {toast: false}));
      if (requestId !== subjectCountsRequest) return;
      const boxesToConfirm = counts.unverified_box ?? 0;
      result.textContent = (boxesToConfirm > 0 ? boxesToConfirm + ' reviewer boxes to confirm · ' : '') +
        counts.unnamed + ' unclassified subjects with whole-frame predictions · ' +
        counts.stale_mask + ' active mask mismatches · ' + counts.stale_score + ' quality score mismatches';
    } catch (error) {
      if (requestId !== subjectCountsRequest) return;
      result.textContent = 'Could not load subject evidence counts: ' + String(error);
    }
  });
}
