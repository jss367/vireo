// The Sidecars tab: .xmp files whose photo is gone, moved to the Trash one at
// a time or all at once.
// ES module.

import { state } from './state.js';
import { byId, postAuditAction, showCheckResult } from './helpers.js';
import { escapeHtml } from './shared.js';
import { startAudit } from './jobs.js';

/**
 * Show a saved report. The worker scans the library folder roots it derives
 * server-side.
 * @param {AuditFileEntry[]} report
 */
export function showSidecarReport(report) {
  const status = byId('sidecarStatus');
  state.sidecarData = report;
  byId('sidecarBadge').textContent = String(state.sidecarData.length);
  renderSidecars();
  showCheckResult(status, state.sidecarData.length, 'stray sidecar(s) found', 'No stray sidecars');
}

function renderSidecars() {
  var sidecarContent = byId('sidecarContent');
  if (state.sidecarData.length === 0) {
    sidecarContent.innerHTML = '<div class="empty-msg">No stray sidecars. Every .xmp file has a matching image next to it.</div>';
    return;
  }
  var html = '<table class="audit-table"><thead><tr><th>Sidecar</th><th>Folder</th><th>Actions</th></tr></thead><tbody>';
  state.sidecarData.forEach(function(s, i) {
    var fname = s.path.split('/').pop();
    html += '<tr><td>' + escapeHtml(fname) + '</td><td>' + escapeHtml(s.folder) + '</td>' +
      '<td><button class="btn btn-danger" data-idx="' + i + '">Move to Trash</button></td></tr>';
  });
  html += '</tbody></table>';
  sidecarContent.innerHTML = html;
}

/** @param {string[]} paths */
async function deleteSidecars(paths) {
  await postAuditAction('/api/audit/delete-sidecars', {paths: paths});
  startAudit('sidecars');
}

export async function deleteAllSidecars() {
  if (state.sidecarData.length === 0) return;
  await deleteSidecars(state.sidecarData.map(function(s) { return s.path; }));
}

/** The rows' Move to Trash buttons; same row-index indirection as the Untracked tab. */
export function bindSidecarTable() {
  byId('sidecarContent').addEventListener('click', function(event) {
    var button = event.target instanceof Element ? event.target.closest('button[data-idx]') : null;
    if (!(button instanceof HTMLElement)) return;
    var entry = state.sidecarData[parseInt(button.dataset.idx || '', 10)];
    if (entry) deleteSidecars([entry.path]);
  });
}
