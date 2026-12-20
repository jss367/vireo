// The Drift tab: differences between the database and XMP sidecars, resolved
// per row or all at once in either direction.
// ES module.

import { state } from './state.js';
import { byId, paintFirst, postAuditAction, showCheckError, showCheckResult } from './helpers.js';
import { confirmAction, escapeHtml, safeFetch, showToast } from './shared.js';
import { loadSummary } from './summary.js';

let reviewedToken = '';
let repairing = false;

function setBulkControls() {
  /** @type {[string, string][]} */
  const actions = [['btnSyncAllFromXmp', 'use_xmp'], ['btnSyncAllToXmp', 'use_db']];
  for (const [id, direction] of actions) {
    const button = /** @type {HTMLButtonElement} */ (byId(id));
    button.disabled = !reviewedToken || repairing || !state.driftData.some(row => row.resolutions?.includes(direction));
  }
}

export async function runDriftCheck() {
  var status = byId('driftStatus');
  var btn = /** @type {HTMLButtonElement} */ (byId('btnDrift'));
  if (btn.disabled || repairing) return;
  btn.disabled = true;
  reviewedToken = '';
  setBulkControls();
  byId('driftContent').replaceChildren();
  status.textContent = 'Scanning all photos for drift between database and XMP files...';
  status.style.color = '';

  // Let the UI update before the blocking fetch
  await paintFirst();

  try {
    /** @type {{rows: AuditDrift[], review_token: string}} */
    const preview = await safeFetch('/api/audit/drift?review=1', {}, { toast: false });
    state.driftData = preview.rows;
    byId('driftBadge').textContent = String(state.driftData.length);
    renderDrift();
    reviewedToken = preview.review_token;
    setBulkControls();
    showCheckResult(status, state.driftData.length, 'drift(s) found', 'No drift — everything in sync');
  } catch(e) {
    showCheckError(status, e);
  }
  btn.disabled = false;
  loadSummary();
}

function renderDrift() {
  if (state.driftData.length === 0) {
    byId('driftContent').innerHTML = '<div class="empty-msg">No drift detected. Database and XMP files are in sync.</div>';
    return;
  }
  var html = '<table class="audit-table"><thead><tr><th>File</th><th>Field</th><th>Database</th><th>XMP</th><th>Actions</th></tr></thead><tbody>';
  state.driftData.forEach(function(d) {
    var dbVal = Array.isArray(d.db_value) ? d.db_value.join(', ') : d.db_value;
    var unreadable = d.direction === 'sidecar_unreadable' || d.xmp_problem === 'missing';
    // Vireo never saw an unreadable sidecar's keywords; say why instead.
    var xmpCell = unreadable
      ? '<span class="drift-unreadable">Could not read this sidecar: ' + escapeHtml(d.xmp_error || 'unknown error') + '.</span>'
      : escapeHtml(Array.isArray(d.xmp_value) ? d.xmp_value.join(', ') : d.xmp_value);
    html += '<tr><td>' + escapeHtml(d.filename) + '</td><td>' + d.field + '</td>' +
      '<td>' + escapeHtml(dbVal) + '</td><td>' + xmpCell + '</td>' +
      '<td>' + driftActions(d, unreadable) + '</td></tr>';
  });
  html += '</tbody></table>';
  byId('driftContent').innerHTML = html;
}

/** Only the resolutions the server says can apply to this row. @param {AuditDrift} d @param {boolean} unreadable */
function driftActions(d, unreadable) {
  var offered = d.resolutions || ['use_db', 'use_xmp'];
  /** @type {[string, string][]} */ var choices = [['use_db', 'Use DB'], ['use_xmp', 'Use XMP']];
  var buttons = choices.filter(function(pair) {
    return offered.indexOf(pair[0]) >= 0;
  }).map(function(pair) {
    return '<button class="btn btn-secondary" data-photo-id="' + d.photo_id + '" data-direction="' + pair[0] + '">' + pair[1] + '</button>';
  }).join(' ');
  if (!unreadable) return buttons;
  return buttons + (buttons ? ' ' : '') + '<div class="drift-advice">' + escapeHtml(d.advice || '') + '</div>';
}

/** @param {number} photoId @param {string} direction */
async function resolveDrift(photoId, direction) {
  if (repairing || !reviewedToken) return;
  repairing = true;
  setBulkControls();
  await postAuditAction('/api/audit/resolve', {photo_id: photoId, direction: direction});
  repairing = false;
  await runDriftCheck();
}

/** @param {string} direction */
export async function resolveAll(direction) {
  const token = reviewedToken;
  if (repairing || !token) return;
  const rows = state.driftData.filter(row => row.resolutions?.includes(direction));
  if (!rows.length) return;
  const skipped = state.driftData.length - rows.length;
  const toXmp = direction === 'use_db';
  const count = rows.length + (rows.length === 1 ? ' photo' : ' photos');
  const confirmed = await confirmAction({
    title: toXmp ? 'Queue catalog keywords for XMP?' : 'Apply XMP keywords to the catalog?',
    message: (toXmp ? 'Queue sidecar changes for ' + count + '. Files change on the next metadata sync.'
      : 'Update catalog keywords immediately from the sidecars for ' + count + '.') +
      ' ' + skipped + (skipped === 1 ? ' photo' : ' photos') + ' will be skipped. This repair cannot be undone.',
    details: rows.slice(0, 10).map(row => row.filename).concat(rows.length > 10 ? ['… and ' + (rows.length - 10) + ' more'] : []),
    confirmLabel: toXmp ? 'Queue changes' : 'Update catalog', danger: true,
  });
  if (!confirmed || token !== reviewedToken || repairing) return;
  repairing = true;
  setBulkControls();
  byId('driftStatus').textContent = 'Resolving...';
  const result = await postAuditAction('/api/audit/resolve-all', {direction, review_token: token});
  if (result) {
    showToast((toXmp ? 'Queued XMP changes for ' : 'Updated catalog keywords for ') +
      result.resolved + (result.resolved === 1 ? ' photo.' : ' photos.') + (result.warning ? ' ' + result.warning : ''), result.warning ? 'warning' : 'success');
  }
  repairing = false;
  await runDriftCheck();
}

/** The rows' Use DB / Use XMP buttons, delegated because the table is re-rendered. */
export function bindDriftTable() {
  byId('driftContent').addEventListener('click', function(event) {
    var button = event.target instanceof Element ? event.target.closest('button[data-direction]') : null;
    if (button instanceof HTMLElement) {
      resolveDrift(Number(button.dataset.photoId), button.dataset.direction || '');
    }
  });
}
