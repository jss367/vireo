// Page startup: the module the template loads. Binds the tabs, the action
// buttons and the delegated row buttons, then loads the summary and the
// Integrity tab.
// ES module.

import { showSubjectReport } from './subjects.js';
import { showGpsReport } from './gps.js';
import { byId } from './helpers.js';
import { loadSummary } from './summary.js';
import { bindAudit } from './jobs.js';
import { bindDriftTable, resolveAll, showDriftReport } from './drift.js';
import { bindOrphanTable, removeAllOrphans, showOrphanReport } from './orphans.js';
import { bindUntrackedTable, importAllUntracked, showUntrackedReport, sendToPipeline } from './untracked.js';
import { bindSidecarTable, deleteAllSidecars, showSidecarReport } from './sidecars.js';
import { bindIntegrityTable, loadIntegrity, showIntegrityReport } from './integrity.js';
import { bindClockTable, showClockReport } from './clocks.js';

/** @param {string} id @param {() => unknown} action */
function onClick(id, action) {
  byId(id).addEventListener('click', function() { action(); });
}

onClick('btnSyncAllFromXmp', function() { return resolveAll('use_xmp'); });
onClick('btnSyncAllToXmp', function() { return resolveAll('use_db'); });
onClick('btnRemoveAllOrphans', removeAllOrphans);
onClick('btnImportAllUntracked', importAllUntracked);
onClick('sendToPipelineBtn', sendToPipeline);
onClick('btnDeleteAllSidecars', deleteAllSidecars);
bindDriftTable();
bindOrphanTable();
bindUntrackedTable();
bindSidecarTable();
bindIntegrityTable();
bindClockTable();

loadSummary();
loadIntegrity();

void bindAudit({
  drift:showDriftReport, orphans:showOrphanReport, untracked:showUntrackedReport,
  sidecars:showSidecarReport, clocks:showClockReport, gps:showGpsReport,
  subjects:showSubjectReport, integrity:stats => { showIntegrityReport(stats); void loadIntegrity(); },
});
