// Page startup: the module the template loads. Binds the tabs, the action
// buttons and the delegated row buttons, then loads the summary and the
// Integrity tab.
// ES module.

import { runSubjectCheck } from './subjects.js';
import { runGpsCheck } from './gps.js';
import { byId } from './helpers.js';
import { bindTabs, loadSummary, runAllChecks, switchTab } from './summary.js';
import { bindDriftTable, resolveAll, runDriftCheck } from './drift.js';
import { bindOrphanTable, removeAllOrphans, runOrphanCheck } from './orphans.js';
import { bindUntrackedTable, importAllUntracked, runUntrackedCheck, sendToPipeline } from './untracked.js';
import { bindSidecarTable, deleteAllSidecars, runSidecarCheck } from './sidecars.js';
import { bindIntegrityTable, loadIntegrity, runHashVerify } from './integrity.js';
import { bindClockTable, runClockCheck } from './clocks.js';

/** @param {string} id @param {() => unknown} action */
function onClick(id, action) {
  byId(id).addEventListener('click', function() { action(); });
}

bindTabs();
if (location.hash === '#subjects') switchTab('subjects');
onClick('btnRunAll', runAllChecks);
onClick('btnDrift', runDriftCheck);
onClick('btnSyncAllFromXmp', function() { return resolveAll('use_xmp'); });
onClick('btnSyncAllToXmp', function() { return resolveAll('use_db'); });
onClick('btnOrphans', runOrphanCheck);
onClick('btnRemoveAllOrphans', removeAllOrphans);
onClick('btnUntracked', runUntrackedCheck);
onClick('btnImportAllUntracked', importAllUntracked);
onClick('sendToPipelineBtn', sendToPipeline);
onClick('btnSidecars', runSidecarCheck);
onClick('btnDeleteAllSidecars', deleteAllSidecars);
onClick('btnSubjects', runSubjectCheck);
onClick('btnGps', runGpsCheck);
onClick('btnClocks', runClockCheck);
onClick('btnVerify', runHashVerify);
bindDriftTable();
bindOrphanTable();
bindUntrackedTable();
bindSidecarTable();
bindIntegrityTable();
bindClockTable();

const params = new URLSearchParams(location.search);
if (params.has('library_review')) {
  for (const tab of document.querySelectorAll('.tab[data-tab="untracked"],.tab[data-tab="sidecars"]')) tab.remove();
  byId('btnRunAll').textContent = 'Run checks on this view';
}
const job = params.get('job');
if (job) void runAllChecks(job);
loadSummary();
loadIntegrity();
