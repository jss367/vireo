// The tabs and the archive-integrity summary banner: its traffic light,
// headline, one chip per check, and saved results.
// ES module.

import { CHECK_LABELS } from './state.js';
import { byId, counted, errorMessage } from './helpers.js';
import { estimatedDuration, formatBytes, safeFetch, timeAgo } from './shared.js';

/** @param {string} name */
export function switchTab(name) {
  document.querySelectorAll('.tab').forEach(function(node) {
    var t = /** @type {HTMLElement} */ (node);
    t.classList.toggle('active', t.dataset.tab === name);
  });
  document.querySelectorAll('.tab-panel').forEach(function(p) {
    p.classList.toggle('active', p.id === 'panel-' + name);
  });
}

let summaryRequest = 0;
export async function loadSummary() {
  const seq = ++summaryRequest;
  try {
    var s = /** @type {AuditSummary} */ (await safeFetch('/api/audit/summary', {}, { toast: false }));
    if (seq !== summaryRequest) return;
    renderSummary(s);
  } catch(e) {
    if (seq !== summaryRequest) return;
    byId('summaryTitle').textContent = 'Could not load audit summary: ' + errorMessage(e);
  }
}

/** The banner headline for the summary's status. @param {AuditSummary} s */
function summaryHeadline(s) {
  if (s.status === 'intact') {
    return new URLSearchParams(location.search).has('library_review') ?
      'No issues found in this review' : 'Archive intact — all checks ran and found nothing';
  }
  if (s.status !== 'problems' && Object.values(s.coverage).some(c => c.outstanding)) {
    const findings = s.problem_count.toLocaleString() + (s.problem_count === 1 ? ' saved finding' : ' saved findings');
    return 'Photo checks outstanding' + (s.problem_count ? ' · ' + findings : '');
  }
  if (s.status === 'stale') {
    return 'Checks clean, but ' + counted(s.integrity.unchecked, 'photo has', 'photos have') + ' never been hash-verified';
  }
  if (s.status === 'problems') {
    var parts = [];
    if (s.missing_folders > 0) {
      parts.push(counted(s.missing_folders, 'folder') + ' missing — ' +
        counted(s.missing_folder_photos, 'photo') + ' unreachable and excluded from all checks');
    }
    if (s.problem_count > 0) {
      parts.push(counted(s.problem_count, 'problem') + ' found — see tabs below');
    }
    return parts.join(' · ');
  }
  var notRun = [];
  for (var k of Object.keys(s.checks)) {
    if (!s.checks[k]) notRun.push(CHECK_LABELS[k]);
  }
  if (notRun.length === 1 && !s.checks.integrity) {
    const findings = s.problem_count.toLocaleString() + (s.problem_count === 1 ? ' finding' : ' findings');
    return (s.problem_count ? findings : 'Photo checks clean') + ' · No saved file verification for this set';
  }
  return 'No saved results for ' + notRun.join(', ');
}

/** @param {AuditSummary} s */
function renderActions(s) {
  for (const key of /** @type {const} */ (['photos', 'integrity'])) {
    const action = s.actions[key];
    const fallback = key === 'photos' ? 'Typically minutes' : 'May take hours';
    byId(key + 'Time').textContent = action.seconds ?
      'About ' + estimatedDuration(action.seconds) + ' based on past runs' : fallback;
    const last = key === 'photos' ? 'Last completed full run ' : 'Last completed ';
    const none = key === 'photos' ? 'No full run recorded for this set' : 'No completed run for these photos';
    byId(key + 'Last').textContent = action.ran_at ? last + new Date(action.ran_at).toLocaleString() : none;
  }
  const {total, file_bytes} = s.integrity;
  const count = total.toLocaleString() + (total === 1 ? ' original' : ' originals');
  byId('originalSize').textContent = count + (file_bytes ? ' (' + formatBytes(file_bytes) + ')' : '');
}

/** @param {string} key @param {number} version */
function outstandingPhotos(key, version) {
  const details = document.createElement('details');
  const title = document.createElement('summary');
  title.textContent = 'Show outstanding photos for ' + CHECK_LABELS[key];
  const list = document.createElement('ol');
  const more = document.createElement('button');
  more.type = 'button';
  more.className = 'btn btn-secondary btn-sm';
  more.textContent = 'Show more';
  const note = document.createElement('span');
  note.setAttribute('role', 'status');
  details.append(title, list, more, note);
  let after = 0;

  async function load() {
    more.disabled = true;
    note.textContent = ' Loading photos…';
    try {
      const url = '/api/audit/outstanding/' + key + '?after=' + after;
      const page = /** @type {OutstandingPhotos} */ (await safeFetch(url, {}, {toast:false}));
      for (const photo of page.photos) {
        const item = document.createElement('li');
        const reason = !photo.ran_at ? 'Never checked in this set' : !photo.version ? 'Legacy audit' :
          photo.version !== version ? 'Rules changed from v' + photo.version + ' to v' + version : 'Evidence changed';
        item.textContent = photo.filename + ' — ' + reason +
          (photo.ran_at ? ' · ' + new Date(photo.ran_at).toLocaleDateString() : '');
        const path = document.createElement('small');
        path.textContent = photo.folder;
        item.append(path);
        list.append(item);
      }
      after = page.next || 0;
      more.hidden = !page.next;
      note.textContent = list.childElementCount ? '' : 'No outstanding photos remain.';
    } catch (error) {
      note.textContent = ' ' + errorMessage(error);
      more.textContent = 'Try again';
    } finally {
      more.disabled = false;
    }
  }
  details.addEventListener('toggle', () => { if (details.open) void load(); }, {once:true});
  more.addEventListener('click', load);
  return details;
}

/** @param {AuditSummary} s */
function renderCoverage(s) {
  const entries = Object.entries(s.coverage);
  const pending = entries.filter(([, c]) => c.outstanding);
  const total = s.integrity.total.toLocaleString();
  const title = pending.length === 1 && pending[0] ? 'Outstanding check — ' + CHECK_LABELS[pending[0][0]] :
    pending.length + ' checks outstanding';
  byId('coverageTitle').textContent = !s.integrity.total ? 'No photos available to check' :
    (pending.length ? title : 'Photo checks up to date') + ' · ' + total +
    (s.integrity.total === 1 ? ' available photo' : ' available photos');
  byId('btnOutstanding').hidden = !pending.length;
  const list = byId('coverageList');
  list.replaceChildren();
  for (const [key, check] of entries) {
    const row = document.createElement('li');
    const name = document.createElement('strong');
    name.textContent = CHECK_LABELS[key] + ' · v' + check.version;
    const reasons = [];
    if (check.never) reasons.push(check.never.toLocaleString() + ' never checked in this set');
    if (check.legacy) reasons.push(check.legacy.toLocaleString() + ' with unknown legacy rules');
    if (check.rules_changed) reasons.push(check.rules_changed.toLocaleString() + ' checked with older rules');
    if (check.evidence_changed) reasons.push(check.evidence_changed.toLocaleString() + ' with changed evidence');
    const detail = document.createElement('span');
    detail.textContent = check.changes.length ? ' Changes since the previous check — ' + check.changes.join(' ') :
      ' ' + check.description;
    row.append(name, ' — ' + check.current.toLocaleString() + ' of ' + total + ' current',
      reasons.length ? ' · ' + reasons.join(' · ') : '', detail);
    if (check.outstanding) row.append(outstandingPhotos(key, check.version));
    list.append(row);
  }
  const panel = byId('auditCoverage');
  if (panel.hidden && pending.some(([, c]) => c.rules_changed || c.evidence_changed || c.legacy)) {
    byId('coverageDetails').setAttribute('open', '');
  }
  panel.hidden = false;
}

/** @param {AuditSummary} s */
function renderSummary(s) {
  renderCoverage(s);
  renderActions(s);
  byId('summaryLight').className = 'summary-light ' + s.status;
  byId('summaryTitle').textContent = summaryHeadline(s);

  // All chip content is from fixed label maps, counts, and timeAgo()
  // output — no user-controlled strings. Each chip names its tab in
  // data-tab; bindSummaryChips switches to it.
  var chips = '';
  Object.keys(s.checks).forEach(function(k) {
    var c = s.checks[k];
    if (!c) {
      chips += '<span class="summary-chip chip-never" data-tab="' + k + '">' +
        CHECK_LABELS[k] + ': no saved result</span>';
    } else {
      const outstanding = s.coverage[k]?.outstanding;
      var cls = c.problem_count > 0 ? 'chip-problem' : outstanding ? 'chip-never' : 'chip-clean';
      var count = c.problem_count > 0 ? c.problem_count : outstanding ? 'Needs check' : '✓';
      chips += '<span class="summary-chip ' + cls + '" data-tab="' + k + '">' +
        CHECK_LABELS[k] + ': <span class="chip-count">' + count + '</span>' +
        '<span class="chip-time">' + timeAgo(c.ran_at) + '</span></span>';
    }
  });
  byId('summaryChips').innerHTML = chips;

  var notes = [];
  if (s.integrity.total > 0) {
    notes.push(s.integrity.checked + ' of ' + s.integrity.total +
      ' photos hash-verified');
  }
  byId('summaryNote').textContent = notes.join(' · ');
}

/** The tab bar and the summary chips switch tabs; the chips are re-rendered, so that listener is delegated. */
/** @param {(name: string) => void} select */
export function bindTabs(select) {
  document.querySelectorAll('.tabs .tab').forEach(function(node) {
    var tab = /** @type {HTMLElement} */ (node);
    tab.addEventListener('click', function() { select(tab.dataset.tab || ''); });
  });
  byId('summaryChips').addEventListener('click', function(event) {
    var chip = event.target instanceof Element ? event.target.closest('.summary-chip') : null;
    if (chip instanceof HTMLElement && chip.dataset.tab) select(chip.dataset.tab);
  });
}
