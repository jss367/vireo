// The tabs and the archive-integrity summary banner: its traffic light,
// headline, one chip per check, and saved results.
// ES module.

import { CHECK_LABELS } from './state.js';
import { byId, errorMessage } from './helpers.js';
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
  if (s.status === 'stale') {
    return 'Checks clean, but ' + s.integrity.unchecked + ' photo(s) have never been hash-verified';
  }
  if (s.status === 'problems') {
    var parts = [];
    if (s.missing_folders > 0) {
      parts.push(s.missing_folders + ' folder(s) missing — ' +
        s.missing_folder_photos + ' photo(s) unreachable and excluded from all checks');
    }
    if (s.problem_count > 0) {
      parts.push(s.problem_count + ' problem(s) found — see tabs below');
    }
    return parts.join(' · ');
  }
  var notRun = [];
  for (var k of Object.keys(s.checks)) {
    if (!s.checks[k]) notRun.push(CHECK_LABELS[k]);
  }
  if (notRun.length === 1 && !s.checks.integrity) {
    const findings = s.problem_count.toLocaleString() + (s.problem_count === 1 ? ' finding' : ' findings');
    return (s.problem_count ? findings : 'Photo checks clean') + ' · File verification hasn’t run for this set';
  }
  return 'Not yet verified — never run: ' + notRun.join(', ');
}

/** @param {AuditSummary} s */
function renderActions(s) {
  for (const key of /** @type {const} */ (['photos', 'integrity'])) {
    const action = s.actions[key];
    const fallback = key === 'photos' ? 'Typically minutes' : 'May take hours';
    byId(key + 'Time').textContent = action.seconds ?
      'About ' + estimatedDuration(action.seconds) + ' based on past runs' : fallback;
    byId(key + 'Last').textContent = action.ran_at ?
      'Last completed ' + new Date(action.ran_at).toLocaleString() : 'No completed run for these photos';
  }
  const {total, file_bytes} = s.integrity;
  const count = total.toLocaleString() + (total === 1 ? ' original' : ' originals');
  byId('originalSize').textContent = count + (file_bytes ? ' (' + formatBytes(file_bytes) + ')' : '');
}

/** @param {AuditSummary} s */
function renderSummary(s) {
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
        CHECK_LABELS[k] + ': never run</span>';
    } else {
      var cls = c.problem_count > 0 ? 'chip-problem' : 'chip-clean';
      var count = c.problem_count > 0 ? c.problem_count : '✓';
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
