// The undo/redo page hooks: refuse while culling is busy or has unsaved
// pins, and refresh the photos' flags in place afterward.

import {
  cullOperationPending, setPipelineResults, updateCullApplyButton,
} from './analysis.js';
import { hasCullFilters, syncCullSourceFlags } from './favorites.js';
import { loadCullOrphans } from './keepers.js';
import { renderCulling } from './render.js';
import { safeFetch, showToast } from './shared.js';
import { state } from './state.js';

/** Refuse an undo/redo while culling is updating or has unsaved pins. */
export function cullBeforeHistoryChange() {
  if (cullOperationPending()) {
    showToast('Wait for culling to finish updating before undoing saved edits.', 'info');
    return false;
  }
  if (state.cullDirty) {
    showToast('Apply or clear your pinned culling decisions before undoing saved edits.', 'info');
    return false;
  }
  return true;
}

/**
 * Reload the photos' flags after an undo/redo, keeping the current grouping.
 *
 * @param {{undone?: string, redone?: string}} result
 */
export async function cullAfterHistoryChange(result) {
  state.cullBusy = true;
  /** @type {HTMLButtonElement} */ (document.getElementById('applyBtn')).disabled = true;
  try {
    /** @type {CullSourceResults | null | undefined} */
    var results;
    if (state.pipelineResults) {
      // Cull analysis is ephemeral, including unfiltered runs. Keep this
      // grouping and refresh flags rather than restoring an older cache.
      var copy = /** @type {CullSourceResults} */ (JSON.parse(JSON.stringify(state.pipelineResults)));
      results = copy;
      var live = /** @type {{photos: Record<number, {flag?: string, flag_suggestion?: CullSourcePhoto['flag_suggestion'], flag_confirmation_status?: 'confirmed' | 'unverified', reject_keeper?: CullRejectKeeper | null} | undefined>}} */ (await safeFetch('/api/pipeline/group/state', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({photo_ids: Array.from(new Set((state.cullSourceResults && state.cullSourceResults.photos || []).concat(copy.photos).map(function(photo) { return photo.id; })))}),
      }, {toast: false}));
      [results, state.cullSourceResults].forEach(function(source) {
        (source && source.photos || []).forEach(function(photo) {
          var saved = live.photos[photo.id];
          if (saved) {
            photo.flag = saved.flag;
            photo.flag_suggestion = saved.flag_suggestion;
            // Undo may have restored a legacy flag that no attribution matches.
            // Refresh confirmation from the server too, so an older Apply's
            // "confirmed" marker cannot survive on the restored flag value.
            photo.flag_confirmation_status = saved.flag_confirmation_status || 'unverified';
            if (saved.reject_keeper) photo.reject_keeper = saved.reject_keeper;
            else delete photo.reject_keeper;
          }
        });
      });
      // Keep an applied Review pin only while live attribution still confirms
      // that clear. Undo can restore an unattributed none as well as a saved
      // keep/reject; neither may leave a stale pin overriding the live state.
      Object.keys(state.cullAppliedDecisions).forEach(function(pid) {
        if (state.cullAppliedDecisions[pid] !== 'review') return;
        var saved = live.photos[Number(pid)];
        if (!saved) return;
        if (saved.flag_confirmation_status === 'confirmed' && saved.flag === 'none') return;
        delete state.cullManualDecisions[pid];
        delete state.cullAppliedDecisions[pid];
      });
    } else {
      var data = /** @type {{results?: CullSourceResults} | null} */ (await safeFetch('/api/pipeline/cull-results', {}, {toast: false}));
      results = data && data.results;
    }
    // A library may have no saved analysis; both callees treat that as empty.
    syncCullSourceFlags(/** @type {CullSourceResults} */ (results));
    setPipelineResults(/** @type {CullSourceResults} */ (results),
      result.undone ? 'Undone: ' + result.undone : 'Redone: ' + result.redone, hasCullFilters());
    loadCullOrphans();
  } catch (error) {
    state.cullData = null;
    renderCulling();
    throw error;
  } finally {
    state.cullBusy = false;
    updateCullApplyButton();
  }
}
