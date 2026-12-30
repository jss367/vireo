// The Recent Jobs table: the last ten jobs with their status, timing and a
// one-line result.
// ES module.

import { byId } from './state.js';
import { escapeHtml, formatDuration, formatJobType, safeFetch } from './shared.js';

export async function loadHistory() {
  try {
    var rows = /** @type {JobHistoryRow[]} */ (await safeFetch('/api/jobs/history?limit=10', {}, { toast: false }));
    if (rows.length === 0) {
      byId('historyContent').innerHTML = '<span style="color:var(--text-ghost);font-size:13px;">No jobs have run yet.</span>';
      return;
    }
    var html = '<table class="data-table-sm"><thead><tr><th>Type</th><th>Status</th><th>Started</th><th>Duration</th><th>Result</th></tr></thead><tbody>';
    rows.forEach(function(r) {
      var cls = r.status === 'completed' ? 'status-completed' : r.status === 'failed' ? 'status-failed' : '';
      var started = r.started_at ? window.VireoTime.dateTime(new Date(r.started_at)) : '-';
      var duration = r.duration != null ? formatDuration(r.duration) : '-';
      // Jobs owns result wording, including partial failures and benign skips.
      const result = r.summary || r.error || '—';
      const startedBy = r.origin === 'system'
        ? ' <span style="color:var(--text-muted);" title="' + escapeHtml(r.reason || 'Started by Vireo') + '">(Vireo)</span>' : '';
      html += '<tr><td>' + escapeHtml(formatJobType(r.type)) + startedBy + '</td><td class="' + cls + '">' + escapeHtml(r.coverage_incomplete ? 'Completed with gaps' : r.status) + '</td>' +
        '<td>' + started + '</td><td>' + duration + '</td><td style="' + (r.status === 'failed' ? 'color:var(--danger);' : '') + '">' + escapeHtml(result) + '</td></tr>';
    });
    html += '</tbody></table>';
    byId('historyContent').innerHTML = html;
  } catch(e) {
    byId('historyContent').innerHTML = '<span style="color:var(--danger);font-size:13px;">Failed to load</span>';
  }
}

/**
 * @typedef {{name: string, photos: number, reviews: number}} OriginSummary
 * @typedef {{title: string, detail: string}} PreviousDecision
 */
export async function loadOrigins(offset = 0) {
  const more = byId('moreHistory');
  try {
    const page = /** @type {{origins: OriginSummary[], entries: PreviousDecision[], more: boolean}} */ (
      await safeFetch('/api/library/history?offset=' + offset, {}, { toast: false }));
    if (!page.origins.length) return;
    byId('importedHistory').hidden = false;
    byId('originCounts').textContent = page.origins.map(origin =>
      origin.name + ' (' + origin.photos.toLocaleString() + (origin.photos === 1 ? ' photo, ' : ' photos, ') +
      origin.reviews.toLocaleString() + (origin.reviews === 1 ? ' import review)' : ' import reviews)')).join(' · ');
    if (page.entries.length) byId('previousEdits').hidden = false;
    for (const entry of page.entries) {
      const row = document.createElement('tr');
      row.insertCell().textContent = entry.title;
      row.insertCell().textContent = entry.detail;
      byId('historyRows').append(row);
    }
    more.hidden = !page.more;
    more.addEventListener('click', () => {
      more.hidden = true;
      loadOrigins(offset + page.entries.length);
    }, { once: true });
  } catch {
    byId('importedHistory').hidden = false;
    byId('originCounts').textContent = 'Unable to load imported history.';
  }
}
