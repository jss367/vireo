// Rendering log records, the level and text filter, and Clear.
// ES module.

import { LEVEL_ORDER, state } from './state.js';
import { VireoTextSearch, escapeHtml } from './shared.js';

/** @param {string} id */
function byId(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @param {LogRecord} record */
export function addLogLine(record) {
  var time = new Date(record.time * 1000);
  var timeStr = window.VireoTime.time(time, { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  state.lineCount += 1;
  var container = byId('logContainer');
  var div = document.createElement('div');
  div.className = 'log-line level-' + record.level;
  div.dataset.level = record.level;
  div.dataset.message = record.message || '';
  div.innerHTML = '<span class="log-time">' + timeStr + '</span>' +
    '<span class="log-level">' + record.level + '</span>' +
    '<span class="log-logger">' + escapeHtml(record.logger || '') + '</span>' +
    escapeHtml(record.message || '');
  var filter = currentFilter();
  applyLineFilter(div, filter);
  container.appendChild(div);
  renderCount(filter.active);

  if (/** @type {HTMLInputElement} */ (byId('autoScroll')).checked) {
    container.scrollTop = container.scrollHeight;
  }
}

function currentFilter() {
  var minLevel = /** @type {HTMLSelectElement} */ (byId('levelFilter')).value;
  var search = /** @type {HTMLInputElement} */ (byId('searchFilter')).value.trim();
  var minOrder = LEVEL_ORDER[minLevel] || 0;
  return {minOrder, search, options: VireoTextSearch.readOptions('logSearch'), active: !!search || minOrder > 0};
}

/** @param {HTMLElement} el @param {ReturnType<typeof currentFilter>} filter */
function applyLineFilter(el, filter) {
  var match = (LEVEL_ORDER[el.dataset.level || ''] || 0) >= filter.minOrder &&
    (!filter.search || VireoTextSearch.matchesFields(el.dataset.message || '', filter.search, filter.options));
  if (match) state.matchCount++;
  el.classList.toggle('filtered', !match);
}

/** @param {boolean} active */
function renderCount(active) {
  var prefix = active ? state.matchCount.toLocaleString() + ' of ' : '';
  byId('logCount').textContent = prefix + state.lineCount.toLocaleString() + (state.lineCount === 1 ? ' line' : ' lines');
}

export function applyFilter() {
  var filter = currentFilter();
  state.matchCount = 0;
  document.querySelectorAll('.log-line').forEach(function(node) {
    applyLineFilter(/** @type {HTMLElement} */ (node), filter);
  });
  renderCount(filter.active);
}

export function clearLogs() {
  state.lineCount = 0;
  byId('logContainer').innerHTML = '';
  applyFilter();
}
