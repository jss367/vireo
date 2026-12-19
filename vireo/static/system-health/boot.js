import { checks, result } from './checks.js';
import { platform, read, reviewChanges, time } from './shared.js';

/** @param {string} selector */
function element(selector) {
  return /** @type {HTMLElement} */ (document.querySelector(selector));
}

const again = /** @type {HTMLButtonElement} */ (element('#checkAgain'));
const copy = /** @type {HTMLButtonElement} */ (element('#copySummary'));
const summary = element('#healthSummary');
const overview = element('#healthOverview');
const labels = {ok: 'OK', review: 'Review', failed: 'Failed', unknown: 'Unknown', info: 'Info'};
/** @type {Map<string, HealthResult>} */
const results = new Map();
/** @type {Map<string, AbortController>} */
const requests = new Map();
let version = '';
let checkedAt = '';

function updateOverview() {
  const lines = [[version || 'Vireo', platform, 'System Health'].filter(Boolean).join(' · ')];
  let attention = 0;
  let unknown = 0;
  for (const {id} of checks) {
    const finding = results.get(id);
    if (!finding) continue;
    if (finding.status === 'unknown') unknown++;
    if (finding.status === 'review' || finding.status === 'failed') attention++;
    lines.push(element('#check-' + id + ' h2').textContent + ' — ' + finding.summary);
  }
  const pending = requests.size > 0;
  again.disabled = copy.disabled = pending;
  element('#copyStatus').textContent = '';
  summary.textContent = pending ? 'Preparing summary…' : lines.join('\n');
  if (pending) {
    overview.textContent = 'Checking Vireo… ' + results.size + ' of ' + checks.length + ' complete';
    return;
  }
  const parts = [];
  if (attention) parts.push(attention + (attention === 1 ? ' item to review' : ' items to review'));
  if (unknown) parts.push(unknown + (unknown === 1 ? ' check incomplete' : ' checks incomplete'));
  if (!parts.length) parts.push('No issues detected');
  overview.textContent = parts.join(' · ') + ' · Checked at ' + checkedAt;
}

/** @param {HealthCheck} check */
async function runCheck(check) {
  const {id} = check;
  const row = '#check-' + id;
  const controller = new AbortController();
  requests.get(id)?.abort();
  requests.set(id, controller);
  results.delete(id);
  element(row).dataset.status = 'checking';
  element(row + ' .health-status').textContent = 'Checking';
  element(row + ' .health-detail').textContent = '';
  if (id === 'sync') element('#reviewSync').hidden = true;
  updateOverview();
  const timer = setTimeout(() => controller.abort(), id === 'catalog' ? 20000 : 10000);
  let finding;
  try {
    finding = await check.run(controller.signal);
  } catch {
    finding = result('unknown', 'Could not complete this check. Try again or open the logs.', 'Check unavailable');
  } finally {
    clearTimeout(timer);
  }
  if (requests.get(id) !== controller) return;
  requests.delete(id);
  results.set(id, finding);
  element(row).dataset.status = finding.status;
  element(row + ' .health-status').textContent = labels[finding.status];
  element(row + ' .health-detail').textContent = finding.detail;
  if (id === 'sync') element('#reviewSync').hidden = finding.status !== 'review';
  if (id === 'models') {
    const link = /** @type {HTMLAnchorElement} */ (element('#check-models a'));
    link.href = finding.needsLabels ? '/settings#labelsContent' : '/settings#manage-models';
    link.textContent = finding.needsLabels ? 'Choose labels' : 'Manage models';
  }
  updateOverview();
}

async function loadVersion() {
  const controller = new AbortController();
  requests.set('version', controller);
  const timer = setTimeout(() => controller.abort(), 5000);
  try {
    /** @type {{version: string}} */
    const data = await read('/api/version', controller.signal);
    if (/^\d+\.\d+\.\d+$/.test(data.version)) version = 'Vireo ' + data.version;
  } catch {
    // Version is optional. A failed lookup should not block the other checks.
  } finally {
    clearTimeout(timer);
    requests.delete('version');
    updateOverview();
  }
}

function refresh() {
  checkedAt = time.time(new Date());
  results.clear();
  if (!version) void loadVersion();
  checks.forEach(check => void runCheck(check));
}

copy.addEventListener('click', async () => {
  const text = summary.textContent || '';
  try {
    await navigator.clipboard.writeText(text);
    element('#copyStatus').textContent = 'Summary copied.';
  } catch {
    const range = document.createRange();
    range.selectNodeContents(summary);
    const selection = document.getSelection();
    selection?.removeAllRanges();
    selection?.addRange(range);
    element('#copyStatus').textContent = 'Use your device’s Copy command to copy the selected summary.';
  }
});
again.addEventListener('click', refresh);
element('#reviewSync').addEventListener('click', reviewChanges);
document.addEventListener('vireo:folder-health-changed', () => {
  const folders = checks.find(check => check.id === 'folders');
  if (folders) void runCheck(folders);
});
refresh();
