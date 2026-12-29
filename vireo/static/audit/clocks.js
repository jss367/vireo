// The Camera Clocks tab: folders whose camera clock was wrong when the photos
// were taken (out of shot order, a time-zone setting changed mid-shoot, a
// clock off from GPS time, a location mismatch or unexpected lighting), the
// evidence for each, and fixes applied through the capture-time job.
// ES module.

import { state } from './state.js';
import { byId, errorMessage, showCheckResult } from './helpers.js';
import { escapeHtml, estimateSuffix, safeFetch, showToast } from './shared.js';
import { startAudit } from './jobs.js';
import { clockPairs, duration, inspectPair, zoneLabel } from './clock-pairs.js';

/** @param {AuditClockResult} report */
export function showClockReport(report) {
  const status = byId('clockStatus');
  state.clockData = report;
  var findings = state.clockData.findings;
  byId('clockBadge').textContent = String(findings.length);
  renderClocks();
  showCheckResult(status, findings.length, findings.length === 1 ? 'camera clock to review' : 'camera clocks to review',
    'No camera-clock problems found');
}

/** @param {AuditClockFix} fix */
function fixRange(fix) {
  return fix.count === 1 ? fix.first : fix.first + ' – ' + fix.last;
}

/** @param {AuditClockFix} fix */
function scopeTitle(fix) {
  return photoCount(fix.count) + ' · ' + escapeHtml(fixRange(fix));
}

/** @param {AuditClockFix[]} fixes */
function groupFixes(fixes) {
  /** @type {Map<string, {fix: AuditClockFix, index: number}[]>} */
  var groups = new Map();
  fixes.forEach(function(fix, index) {
    var list = groups.get(fix.group) || [];
    list.push({fix: fix, index: index});
    groups.set(fix.group, list);
  });
  return groups;
}

/** @param {number} count */
function photoCount(count) {
  return count.toLocaleString() + (count === 1 ? ' photo' : ' photos');
}

/** @param {AuditClockFix} fix */
function changeLabel(fix) {
  if (fix.dependent_fixes?.length) {
    const total = fix.dependent_fixes.reduce((n, step) => n + step.count, fix.count);
    return 'Apply combined changes to ' + photoCount(total);
  }
  if (fix.recorded_offset && fix.target_offset) {
    const sameZone = fix.recorded_zone === fix.target_zone;
    return 'Change ' + photoCount(fix.count) + ' from ' + zoneLabel(sameZone ? null : fix.recorded_zone, fix.recorded_offset) +
      ' to ' + zoneLabel(sameZone ? null : fix.target_zone, fix.target_offset);
  }
  return 'Move ' + photoCount(fix.count) + (fix.shift_minutes < 0 ? ' back ' : ' forward ') + duration(fix.shift_minutes);
}

/** @param {AuditClockFix} fix */
function actionButtons(fix) {
  return '<button type="button" class="btn btn-primary" data-action="apply">' + escapeHtml(changeLabel(fix)) + '…</button>' +
    '<button type="button" class="btn btn-secondary" data-action="preview">Preview times</button>' +
    '<span class="clock-fix-status"></span>';
}

/** @param {AuditClockFix} fix */
function shiftLabel(fix) {
  if (!fix.target_offset || !fix.recorded_offset || fix.dependent_fixes?.length || fix.keeps_instant == null) return fix.label;
  const change = 'UTC' + fix.recorded_offset + ' → UTC' + fix.target_offset;
  if (!fix.shift_minutes) return change + ' · Keep the displayed time';
  const move = (fix.shift_minutes < 0 ? 'Move the clock back ' : 'Move the clock forward ') + duration(fix.shift_minutes);
  return change + ' · ' + move + (fix.keeps_instant ? ' and keep the same moment of capture' : '');
}

/** @param {AuditClockFix} fix @param {number} findingIndex @param {number} fixIndex @param {boolean} pick */
function fixHtml(fix, findingIndex, fixIndex, pick) {
  const why = '<div class="clock-fix-why">' + escapeHtml(fix.explanation) + (fix.dependent_fixes || []).map(
    step => '<br>' + escapeHtml(fixRange(step) + ' · ' + step.label)).join('') + '</div>';
  return '<div class="clock-fix" data-finding="' + findingIndex + '" data-fix="' + fixIndex + '">' +
    (fix.same_day ? '<div class="clock-fix-group-title">Both places · ' + scopeTitle(fix) + '</div>' : '') +
    '<div class="clock-fix-label">' + escapeHtml(shiftLabel(fix)) +
    ((pick || fix.example) && fix.recommended ? ' <span class="clock-suggested">Suggested</span>' : '') + '</div>' +
    (fix.example ? '<div class="clock-example">' + escapeHtml(fix.first) + ' · ' +
      escapeHtml(fix.example) + '</div>' : '') +
    (pick || !fix.target_zone || fix.dependent_fixes?.length ? why :
      '<details><summary>Why this correction?</summary>' + why + '</details>') +
    '<div class="clock-fix-actions">' + actionButtons(fix) + '</div>' +
    '<div class="clock-fix-preview"></div>' +
  '</div>';
}

/** @param {AuditClockFinding} finding */
function evidenceHtml(finding) {
  const pairs = finding.breaks || [];
  const list = '<ul class="clock-evidence">' + finding.evidence.map(line => '<li>' + escapeHtml(line) + '</li>').join('') + '</ul>';
  if (!pairs.length || !finding.fixes.length || finding.warnings?.length) return list;
  const orders = Array.from(new Set(pairs.map(pair => pair.order))).join(' or ');
  return '<details class="clock-details"><summary>How Vireo checked the clock</summary>' +
    '<p>Photos are in ' + escapeHtml(orders) + ' order. The camera records UTC offsets. ' +
    'Time zone names on the photos come from matching GPS positions while the camera used that offset.</p>' + list + '</details>';
}

/** @param {AuditClockFinding} finding @param {number} findingIndex */
function findingHtml(finding, findingIndex) {
  const pairs = finding.breaks || [];
  let html = '<div class="clock-finding">' +
    '<div class="clock-folder">' + escapeHtml(finding.folder_path) + '</div>' +
    '<div class="clock-meta">' + escapeHtml(finding.camera || 'Unknown camera') + ' · ' +
      photoCount(finding.photo_count) + ' checked</div>' +
    (pairs.some(pair => pair.kind === 'jump' || pair.kind === 'switch') ? '' :
      '<div class="clock-summary">' + escapeHtml(finding.summary) + '</div>') +
    (pairs.length ? clockPairs(pairs, findingIndex) : '') +
    (finding.breaks ? '' : '<div class="clock-note">Run Check Camera Clocks again to see photos at each clock change.</div>') +
    evidenceHtml(finding);
  if (!finding.fixes.length) {
    html += '<div class="clock-note">Review only. There is no suggested correction for these photos.</div>';
  }
  groupFixes(finding.fixes).forEach(function(entries) {
    const first = /** @type {{fix: AuditClockFix}} */ (entries[0]).fix;
    const pick = entries.length > 1;
    const wider = entries.some(entry => entry.fix.same_day);
    html += '<div class="clock-fix-group">' +
      (wider ? '<p class="clock-note">Choose one correction. Compare the photos at the start and end of the visit first.</p>' : '') +
      '<div class="clock-fix-group-title">' + (wider ? 'Mapped place only · ' : '') + scopeTitle(first) +
      (pick && !wider ? ' · Choose at most one correction. Vireo cannot tell which reading is right.' : '') + '</div>';
    entries.forEach(function(entry) { html += fixHtml(entry.fix, findingIndex, entry.index, pick); });
    html += '</div>';
  });
  return html + '</div>';
}

function renderClocks() {
  var data = /** @type {AuditClockResult} */ (state.clockData);
  var content = byId('clockContent');
  var note = data.location_available ? '' :
    '<div class="clock-note">Local time zone lookup is unavailable. Vireo checked shot order, ' +
    'changes in the recorded offset and GPS time. It skipped location and daylight checks.</div>';
  if (data.findings.length === 0) {
    content.innerHTML = note + '<div class="empty-msg">No camera-clock problems found in the available ' +
      'metadata. Photos without a known location cannot be checked against local daylight.</div>';
    return;
  }
  content.innerHTML = note + data.findings.map(findingHtml).join('');
}

/**
 * The fix a row's buttons act on. Rows are rendered from state.clockData and
 * replaced with it, so the indexes always resolve.
 * @param {HTMLElement} row
 */
function fixFor(row) {
  var data = /** @type {AuditClockResult} */ (state.clockData);
  var finding = /** @type {AuditClockFinding} */ (data.findings[Number(row.dataset.finding)]);
  return /** @type {AuditClockFix} */ (finding.fixes[Number(row.dataset.fix)]);
}

/** The capture-time request body for a fix, without the backup choice. @param {AuditClockFix} fix */
function captureTimeBody(fix) {
  return {
    photo_ids: fix.refs,
    expected_state: fix.expected_state,
    mode: fix.target_offset ? 'set_offset' : 'manual',
    target_offset: fix.target_offset,
    shift_minutes: fix.shift_minutes,
  };
}

/** @param {HTMLElement} row */
async function previewFix(row) {
  var out = /** @type {HTMLElement} */ (row.querySelector('.clock-fix-preview'));
  out.textContent = 'Loading preview…';
  try {
    const fix = fixFor(row);
    const tables = await Promise.all([fix, ...(fix.dependent_fixes || [])].map(previewStep));
    out.innerHTML = tables.join('');
  } catch(e) {
    out.textContent = 'Preview failed: ' + errorMessage(e);
  }
}

/** @param {AuditClockFix} step */
async function previewStep(step) {
  var preview = /** @type {AuditCaptureTimePreview} */ (await safeFetch('/api/capture-time/preview', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(captureTimeBody(step)),
  }, { toast: false }));
  var html = '<table class="audit-table"><thead><tr><th>File</th><th>Now</th><th>After</th></tr></thead><tbody>';
  preview.samples.forEach(function(sample) {
    html += '<tr><td>' + escapeHtml(sample.filename) + '</td>' +
      '<td>' + escapeHtml((sample.before_time || 'No capture time') + ' ' + (sample.before_offset || '')) + '</td>' +
      '<td>' + escapeHtml((sample.after_time || 'No capture time') + ' ' + (sample.after_offset || '')) + '</td></tr>';
  });
  html += '</tbody></table>';
  if (preview.count > preview.samples.length) {
    html += '<div class="clock-note">First ' + preview.samples.length + ' of ' + preview.count + ' photos.</div>';
  }
  return html;
}

/** @param {HTMLElement} row */
function confirmFix(row) {
  const fix = fixFor(row);
  const actions = /** @type {HTMLElement} */ (row.querySelector('.clock-fix-actions'));
  const keep = /** @type {HTMLInputElement} */ (byId('clockKeepBackups')).checked;
  row.dataset.keepBackups = String(keep);
  const count = (fix.dependent_fixes || []).reduce((n, step) => n + step.count, fix.count);
  actions.innerHTML = '<span class="clock-confirm-text">Rewrite the capture time in ' + count.toLocaleString() +
    (count === 1 ? ' original file' : ' original files') +
    (keep ? ', keeping an ExifTool backup of each after verification' : ', removing temporary backups only after the entire batch passes verification') + '?</span>' +
    '<button type="button" class="btn btn-primary" data-action="confirm">' + escapeHtml(changeLabel(fix)) + '</button>' +
    '<button type="button" class="btn btn-secondary" data-action="cancel">Cancel</button>' +
    '<span class="clock-fix-status"></span>';
}

/** @param {HTMLElement} row */
function resetActions(row) {
  /** @type {HTMLElement} */ (row.querySelector('.clock-fix-actions')).innerHTML = actionButtons(fixFor(row));
}

/** Poll a capture-time job until it ends, showing progress. @param {string} jobId @param {HTMLElement} status */
async function waitForCaptureTimeJob(jobId, status) {
  while (true) {
    await new Promise(function(r) { setTimeout(r, 1000); });
    var job = /** @type {AuditCaptureTimeJob} */ (await safeFetch('/api/jobs/' + jobId, {}, { toast: false }));
    if (['completed', 'failed', 'cancelled', 'expired'].includes(job.status)) return job;
    var p = job.progress || {};
    if (p.total) status.textContent = 'Rewriting ' + p.current + ' / ' + p.total + '…' + (job.status === 'running' ? estimateSuffix(p) : '');
  }
}

/** @param {HTMLElement} row */
async function applyFix(row) {
  var fix = fixFor(row);
  var body = Object.assign(captureTimeBody(fix), {
    keep_backups: row.dataset.keepBackups === 'true',
    dependent_shifts: (fix.dependent_fixes || []).map(captureTimeBody),
  });
  var actions = /** @type {HTMLElement} */ (row.querySelector('.clock-fix-actions'));
  actions.innerHTML = '<span class="clock-fix-status">Starting…</span>';
  var status = /** @type {HTMLElement} */ (actions.querySelector('.clock-fix-status'));
  try {
    var started = /** @type {{job_id: string}} */ (await safeFetch('/api/jobs/capture-time', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    }, { toast: false }));
    var job = await waitForCaptureTimeJob(started.job_id, status);
    var r = job.result;
    if (r?.cleanup_error) {
      status.textContent = r.updated + ' updated. Backup cleanup stopped. ' + r.cleanup_error;
      status.style.color = 'var(--danger)';
      showToast(status.textContent, 'warning');
      if (r.updated) await startAudit('clocks');
      return;
    }
    if (job.status === 'completed' && r && !r.failed) {
      status.textContent = r.updated + ' rewritten, ' + r.skipped + ' already right. Checking again…';
      await startAudit('clocks');
      return;
    }
    status.textContent = r
      ? r.updated + ' rewritten, ' + r.failed + ' failed. No backups removed. See Jobs for details.'
      : 'Capture-time job ' + job.status + (job.error ? ': ' + job.error : '');
    status.style.color = 'var(--danger)';
  } catch(e) {
    status.textContent = 'Error: ' + errorMessage(e);
    status.style.color = 'var(--danger)';
  }
}

/** The fix buttons, delegated because the list is re-rendered. */
export function bindClockTable() {
  const content = byId('clockContent');
  content.addEventListener('error', function(event) {
    const image = event.target;
    if (image instanceof HTMLImageElement && image.closest('.clock-image')) image.replaceWith('Thumbnail unavailable');
  }, true);
  content.addEventListener('click', function(event) {
    const button = event.target instanceof Element ? event.target.closest('button') : null;
    if (button instanceof HTMLElement && button.dataset.pair !== undefined) {
      inspectPair(button, state.clockData);
      return;
    }
    var row = button ? button.closest('.clock-fix') : null;
    if (!(button instanceof HTMLElement) || !(row instanceof HTMLElement)) return;
    var action = button.dataset.action;
    if (action === 'preview') previewFix(row);
    else if (action === 'apply') confirmFix(row);
    else if (action === 'cancel') resetActions(row);
    else if (action === 'confirm') applyFix(row);
  });
}
