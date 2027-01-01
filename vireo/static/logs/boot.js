// Page startup: the module the template loads. Binds the toolbar controls,
// loads the recent log lines, and connects the live log stream.
// ES module. Module scripts run in document order after the navbar's entry,
// so safeFetch and showToast are defined by the time this runs.

import { VireoTextSearch, safeFetch, showToast } from './shared.js';
import { addLogLines, applyFilter, clearLogs } from './lines.js';

/** @param {string} id */
function byId(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/* ---------- Toolbar ---------- */
byId('levelFilter').addEventListener('change', applyFilter);
byId('searchFilter').addEventListener('input', applyFilter);
byId('logSearchMatchCaseBtn').addEventListener('click', function() {
  VireoTextSearch.toggle('logSearch', 'match_case', applyFilter);
});
byId('logSearchWholeWordBtn').addEventListener('click', function() {
  VireoTextSearch.toggle('logSearch', 'whole_word', applyFilter);
});
var cleared = false;
byId('logClearBtn').addEventListener('click', function() {
  cleared = true;
  clearLogs();
});

/* ---------- Recent lines, then the live stream ---------- */
/** @type {Promise<LogRecord[]>} */ (safeFetch('/api/logs/recent?count=500&include_issues=1'))
  .then(function(logs) {
    if (!cleared) addLogLines(logs);
  })
  .catch(function() { /* safeFetch shows the error. */ });

var source = new EventSource('/api/logs/stream');
source.addEventListener('log', function(e) {
  try {
    var record = /** @type {LogRecord} */ (JSON.parse(/** @type {MessageEvent<string>} */ (e).data));
    addLogLines([record]);
  } catch(ex) { /* ignore malformed SSE data */ }
});
source.addEventListener('error', function() {
  // The server ends idle streams. EventSource reconnects automatically.
  if (source.readyState === EventSource.CLOSED) showToast('Log stream disconnected', 'error');
});
/* Clean up SSE on page unload */
window.addEventListener('beforeunload', function() { source.close(); });
