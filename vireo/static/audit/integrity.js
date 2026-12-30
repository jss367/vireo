// The Integrity tab: re-hashing every file against its import-time hash
// (the integrity check), the flagged files, and accepting a file's current
// content as its new baseline.
// ES module.

import { HASH_STATUS_LABELS, state } from './state.js';
import { byId, counted, errorMessage, postAuditAction } from './helpers.js';
import { escapeAttr, escapeHtml, safeFetch, timeAgo } from './shared.js';
import { guardRepairs } from './jobs.js';
import { loadSummary } from './summary.js';

let integrityRequest = 0;
export async function loadIntegrity() {
  const seq = ++integrityRequest;
  try {
    const data = /** @type {AuditIntegrity} */ (await safeFetch('/api/audit/integrity', {}, { toast: false }));
    if (seq !== integrityRequest) return;
    state.integrityData = data;
    renderIntegrity();
    guardRepairs();
  } catch(e) {
    if (seq !== integrityRequest) return;
    var el = byId('integrityContent');
    el.innerHTML = '<div class="empty-msg"></div>';
    /** @type {ChildNode} */ (el.firstChild).textContent = 'Error loading integrity state: ' + errorMessage(e);
  }
}

function renderIntegrity() {
  var data = /** @type {AuditIntegrity} */ (state.integrityData);
  var stats = data.stats;
  var flagged = data.flagged;
  byId('integrityBadge').textContent = String(flagged.length);

  var statParts = [];
  statParts.push(stats.checked + ' of ' + stats.total + ' photos verified against their import-time hash');
  if (stats.unchecked > 0) statParts.push(stats.unchecked + ' never verified');
  byId('integrityStats').textContent = statParts.join(' · ');

  if (flagged.length === 0) {
    var msg = stats.checked === 0
      ? 'No photos have been hash-verified yet. Choose "Verify originals" above to compare files with their saved hashes.'
      : 'No integrity problems found in the last verification.';
    byId('integrityContent').innerHTML = '<div class="empty-msg">' + msg + '</div>';
    return;
  }
  var html = '<table class="audit-table"><thead><tr><th>File</th><th>Folder</th><th>Status</th><th>Checked</th><th>Actions</th></tr></thead><tbody>';
  flagged.forEach(function(f) {
    var st = HASH_STATUS_LABELS[f.hash_status] || {label: f.hash_status, cls: '', hint: ''};
    html += '<tr><td>' + escapeHtml(f.filename) + '</td><td>' + escapeHtml(f.folder_path) + '</td>' +
      '<td class="' + st.cls + '" title="' + escapeAttr(st.hint) + '">' + escapeHtml(st.label) + '</td>' +
      '<td>' + timeAgo(f.hash_checked_at) + '</td>' +
      '<td><button class="btn btn-secondary" title="Store the file\'s current content as the new baseline hash" ' +
      'data-photo-id="' + f.photo_id + '">Accept Current File</button></td></tr>';
  });
  html += '</tbody></table>';
  byId('integrityContent').innerHTML = html;
}

/** @param {number} photoId */
async function acceptHash(photoId) {
  await postAuditAction('/api/audit/accept-hash', {photo_ids: [photoId]});
  loadIntegrity();
  loadSummary();
}

/** @param {NonNullable<AuditVerifyJob['result']>} r */
export function showIntegrityReport(r) {
  const problems = (r.modified || 0) + (r.corrupt || 0) + (r.unreadable || 0);
  const parts = [counted(r.checked, 'file') + ' checked'];
  if (r.baselined) parts.push(r.baselined.toLocaleString() + ' baselined (no prior hash)');
  if (r.missing) parts.push(r.missing.toLocaleString() + ' missing (see Orphans)');
  parts.push(counted(problems, 'hash problem'));
  byId('integrityStatus').textContent = parts.join(', ');
}

/** The flagged rows' Accept Current File buttons, delegated because the table is re-rendered. */
export function bindIntegrityTable() {
  byId('integrityContent').addEventListener('click', function(event) {
    var button = event.target instanceof Element ? event.target.closest('button[data-photo-id]') : null;
    if (button instanceof HTMLElement) acceptHash(Number(button.dataset.photoId));
  });
}
