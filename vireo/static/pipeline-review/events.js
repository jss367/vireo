// Reconcile photo deletion and life-list changes with local review state.
// ES module.

import { renderGroupModal } from './group-render.js';
import { closeGroupReview, grmRenderKeepingCurrentSelection, grmState } from './group-session.js';
import { closeInspect } from './inspection.js';
import { renderResults } from './results.js';
import {
  refreshLatestScopeSnapshotIfCurrent, renderCacheScopeBanner, updateReviewScopeStatusFromResults,
} from './scope.js';
import { nativeMenuPhotoIdsOverride, setNativeMenuPhotoIdsOverride } from './shared.js';
import { currentReviewResults, requireReviewValue, state } from './state.js';
import { refreshLocalSummaryCounts, updateSummaryBar } from './summary.js';

export function bindPipelineReviewPhotoEvents() {
    // The shared lightbox owns deletion, but Process Review owns additional
    // encounter and Group Review state. Remove the completed deletion from every
    // local structure before rendering or applying staged changes again.
    document.addEventListener('lightbox:photodeleted', function(e) {
      var photoId = Number(e && /** @type {CustomEvent<ReviewPhotoEvent>} */ (e).detail && /** @type {CustomEvent<ReviewPhotoEvent>} */ (e).detail.photoId);
      if (!Number.isFinite(photoId) || !state.pipelineResults) return;
      var groupOverlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
      var groupWasOpen = !!(
        groupOverlay && groupOverlay.classList.contains('open') && grmState
      );

      state.pipelineReviewContextPhotoIds = state.pipelineReviewContextPhotoIds.filter(function(id) {
        return id !== photoId;
      });
      var override = nativeMenuPhotoIdsOverride();
      if (Array.isArray(override)) {
        override = override.filter(function(id) {
          return id !== photoId;
        });
        setNativeMenuPhotoIdsOverride(override.length ? override : null);
      }
      // Folder/Collection scope caches the scope's photo ids on the client.
      // Collection mode has a debounced /api/pipeline/scope-photos refresh,
      // but folder mode has no server-side resync path, so the deleted id
      // would stay in reviewScopePhotoIds/reviewScopeTotal and leave the
      // "N of T photos not in saved review" banner and the scope status
      // ("N of T reviewed") reporting the deleted photo as unreviewed. Drop
      // it locally for both modes so the banner stays honest; collection
      // mode's own refresh will reconfirm against the server.
      if (state.reviewScopePhotoIds && state.reviewScopePhotoIds.delete(photoId)) {
        state.reviewScopeTotal = Math.max((state.reviewScopeTotal || 0) - 1, 0);
      }
      if (state.inspectPhotoId === photoId) closeInspect();

      currentReviewResults().photos = (currentReviewResults().photos || []).filter(function(photo) {
        return photo.id !== photoId;
      });
      (currentReviewResults().encounters || []).forEach(function(encounter) {
        encounter.photo_ids = (encounter.photo_ids || []).filter(function(id) {
          return id !== photoId;
        });
        encounter.photo_count = encounter.photo_ids.length;
        (encounter.bursts || []).forEach(function(burst) {
          var ids = burst.photo_ids || burst;
          if (!Array.isArray(ids)) return;
          var filtered = ids.filter(function(id) { return id !== photoId; });
          if (burst.photo_ids) burst.photo_ids = filtered;
          else {
            if (Array.isArray(burst)) burst.splice(0, burst.length);
            Array.prototype.push.apply(burst, filtered);
          }
        });
        encounter.bursts = (encounter.bursts || []).filter(function(burst) {
          var ids = burst.photo_ids || burst;
          return Array.isArray(ids) && ids.length > 0;
        });
        encounter.burst_count = encounter.bursts.length;
      });
      currentReviewResults().encounters = (currentReviewResults().encounters || []).filter(function(encounter) {
        return encounter.photo_ids && encounter.photo_ids.length > 0;
      });
      state.focusedEncounterIdx = null;

      if (grmState && Array.isArray(grmState.items)) {
        grmState.items = grmState.items.filter(function(photo) { return photo.id !== photoId; });
        /** @type {const} */ (['picks', 'rejects', 'removed', 'selectedIds', 'touched']).forEach(function(name) {
          if (grmState[name] && typeof grmState[name].delete === 'function') {
            grmState[name].delete(photoId);
          }
        });
        /** @type {const} */ (['dbState', 'selectedSubjectByPhoto']).forEach(function(name) {
          if (name === 'dbState') delete grmState.dbState[photoId]; else delete grmState.selectedSubjectByPhoto[photoId];
        });
        if (grmState.selectionAnchor === photoId) grmState.selectionAnchor = null;
      }

      // Pruning an empty encounter or burst shifts later array indices. Group
      // Review keeps those indices for Apply, so remap its surviving group by
      // member identity before rendering or persisting another change.
      if (groupWasOpen && grmState.items.length) {
        var memberIds = grmState.items.map(function(photo) { return photo.id; });
        var nextEncIdx = -1;
        var nextBurstIdx = -1;
        for (var encIdx = 0;
             encIdx < currentReviewResults().encounters.length && nextEncIdx < 0;
             encIdx++) {
          var bursts = currentReviewResults().encounters[encIdx]?.bursts || [];
          for (var burstIdx = 0; burstIdx < bursts.length; burstIdx++) {
            var burstIds = bursts[burstIdx]?.photo_ids || bursts[burstIdx];
            if (Array.isArray(burstIds) && memberIds.every(function(id) {
              return (Array.isArray(burstIds) ? burstIds : requireReviewValue(burstIds).photo_ids).indexOf(id) !== -1;
            })) {
              nextEncIdx = encIdx;
              nextBurstIdx = burstIdx;
              break;
            }
          }
        }
        if (nextEncIdx >= 0) {
          grmState.encIdx = nextEncIdx;
          grmState.burstIdx = nextBurstIdx;
        } else {
          closeGroupReview(true);
        }
      }

      renderResults();
      updateSummaryBar(refreshLocalSummaryCounts());
      // updateSummaryBar does not redraw the scope status line or the
      // "not in the saved review" banner, and a Folder scope has no
      // membership refresh that would, so redraw both after trimming the
      // deleted id from reviewScopePhotoIds above.
      updateReviewScopeStatusFromResults(state.pipelineResults);
      renderCacheScopeBanner(state.resultsCacheInfo);
      refreshLatestScopeSnapshotIfCurrent();
      if (groupOverlay && groupOverlay.classList.contains('open')) {
        if (grmState.items.length) grmRenderKeepingCurrentSelection(grmState.items);
        else closeGroupReview();
      }
    });

    // setLifeListPhoto (card context menu / shared lightbox action) only emits a
    // lifelist:changed event and updates its own caches. Without this listener the
    // pipeline cards keep the pre-change value of p.is_species_representative, so
    // the newly assigned photo stays un-badged and any previously visible former
    // representative keeps its badge until a full reload. Walk currentReviewResults().photos
    // in place and flip the species entry's flags, then rerender the grid. If the
    // burst modal happens to be open on the matching species, also update its
    // dbState so the modal's Representative badge stays honest.
    document.addEventListener('lifelist:changed', function(e) {
      var detail = e && /** @type {CustomEvent<ReviewPhotoEvent>} */ (e).detail ? /** @type {CustomEvent<ReviewPhotoEvent>} */ (e).detail : {};
      var species = detail.species;
      var photoId = detail.photoId;
      if (!species || !photoId) return;
      if (!state.pipelineResults || !Array.isArray(currentReviewResults().photos)) return;
      var changed = false;
      currentReviewResults().photos.forEach(function(p) {
        var entries = Array.isArray(p.life_list) ? p.life_list : [];
        var touched = false;
        entries.forEach(function(entry) {
          if (!entry || entry.species !== species) return;
          var isCurrent = p.id === photoId;
          if (entry.is_current_photo !== isCurrent || entry.is_species_representative !== isCurrent) {
            entry.is_current_photo = isCurrent;
            entry.is_species_representative = isCurrent;
            touched = true;
          }
        });
        if (p.id === photoId && !entries.some(function(entry) { return entry && entry.species === species; })) {
          entries.push({species: species, is_current_photo: true, is_species_representative: true});
          p.life_list = entries;
          touched = true;
        }
        var isRep = entries.some(function(entry) {
          return entry && entry.is_species_representative;
        });
        if (p.is_species_representative !== isRep) {
          p.is_species_representative = isRep;
          touched = true;
        }
        if (touched) changed = true;
      });
      if (grmState && grmState.dbState && grmState.keywordStateSpecies === species) {
        Object.keys(grmState.dbState).forEach(function(pidStr) {
          var pid = parseInt(pidStr, 10);
          var st = grmState.dbState?.[pid];
          if (!st) return;
          var next = (pid === photoId);
          if (st.is_species_representative !== next) {
            st.is_species_representative = next;
            changed = true;
          }
        });
      }
      if (changed) {
        renderResults();
        var overlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
        if (overlay && overlay.classList.contains('open')) renderGroupModal();
      }
    });
}
