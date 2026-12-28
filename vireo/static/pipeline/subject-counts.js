// The "Library subject evidence" disclosure: its counts load each time it opens.
// ES module.

import { safeFetch } from './shared.js';

// The newest toggle of the disclosure. A response for an older one is
// dropped, and closing it counts, so counts that arrive after it was closed
// and reopened cannot replace the newer ones.
let subjectCountsRequest = 0;

export function bindSubjectCounts() {
  const selection = document.getElementById('subjectSelection');
  const result = document.getElementById('subjectCountsResult');
  if (!result) return;
  /** @type {object | null} */
  let transfer = null;
  selection?.addEventListener('click', () => {
    if (!transfer) return;
    try {
      sessionStorage.setItem('vireo.library.transfer', JSON.stringify(transfer));
      location.assign('/library?source=filters');
    } catch {
      result.textContent = 'Could not open the selection. Review the individual photos in Audit.';
    }
  });
  document.getElementById('subjectCounts')?.addEventListener('toggle', async function(event) {
    if (!(event.target instanceof HTMLDetailsElement)) return;
    const requestId = ++subjectCountsRequest;
    transfer = null;
    if (selection) selection.hidden = true;
    if (!event.target.open) return;
    result.textContent = 'Checking library…';
    try {
      const counts = /** @type {{unnamed: number, stale_mask: number, stale_score: number, unverified_box?: number, selection?: number[], catalog?: string}} */ (
        await safeFetch('/api/audit/subjects/counts?include=selection', {}, {toast: false}));
      if (requestId !== subjectCountsRequest) return;
      const boxesToConfirm = counts.unverified_box ?? 0;
      result.textContent = (boxesToConfirm > 0 ? boxesToConfirm + ' reviewer boxes to confirm · ' : '') +
        counts.unnamed + ' unclassified subjects with whole-frame predictions · ' +
        counts.stale_mask + ' active mask mismatches · ' + counts.stale_score + ' quality score mismatches';
      const ids = counts.selection;
      if (selection && counts.catalog && ids?.length) {
        selection.hidden = false;
        selection.textContent = 'Open ' + ids.length.toLocaleString() +
          (ids.length === 1 ? ' photo' : ' photos') + ' with mismatched measurements in Library';
        transfer = {catalog: counts.catalog, base: {rules: [{field: 'photo_ids', value: ids}]}};
      }
    } catch (error) {
      if (requestId !== subjectCountsRequest) return;
      result.textContent = 'Could not load subject evidence counts: ' + String(error);
    }
  });
  const counts = document.getElementById('subjectCounts');
  if (location.hash === '#subjectCounts' && counts instanceof HTMLDetailsElement) {
    counts.open = true;
    counts.scrollIntoView({block:'center'});
  }
}
