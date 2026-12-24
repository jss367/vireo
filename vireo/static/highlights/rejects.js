// Rejected photos: whether a curation filter needs a reload, and removing
// a rejected photo from the loaded buckets.
// ES module.

import { otherSections } from './ordering.js';
import { state } from './state.js';

// True when a rejection needs a reload rather than just a local prune: an
// active yes/no highlight filter treats the rejected photo's highlight as an
// active bucket signal, and the eligible-only query on the server would drop
// it. If we only prune locally the bucket keeps its stale
// has_highlight_selection state and stays visible under the wrong filter.
/** @param {HighlightsPhoto | null | undefined} photo */
export function curationFilterAffectedByReject(photo) {
  if (!photo) return false;
  var highlightFilter = /** @type {HTMLSelectElement} */ (document.getElementById('highlightSelectionFilter')).value || 'all';
  return highlightFilter !== 'all' && !!photo.is_highlighted;
}

// Take one rejected photo out of the numbers an undecided row's header
// reports. They describe every photo of the row, loaded or not, so they are
// adjusted from the removed photo and the row's previous total and never
// recounted from the loaded cards.
/** @param {HighlightsSection} section @param {HighlightsPhoto | undefined} removed @param {number} total */
function pruneUndecidedStats(section, removed, total) {
  var row = /** @type {HighlightsUndecided} */ (section);
  if (!removed) return;
  if (typeof row.single_guess_count === 'number' && !removed.runner_up_species) {
    row.single_guess_count = Math.max(0, row.single_guess_count - 1);
  }
  var pair = removed.pair_confidences;
  if (typeof row.avg_confidence === 'number' && pair && total > 1) {
    row.avg_confidence = (row.avg_confidence * total - (pair[0] || 0) - (pair[1] || 0)) / (total - 1);
  }
}

// Drop a photo from the in-memory model after it is rejected, so the grid
// matches the backend query (which excludes rejected photos). Returns true if
// anything changed.
/** @param {number} photoId */
export function removeRejectedPhotoFromModel(photoId) {
  if (!state.currentData) return false;
  var changed = false;

  /** @param {HighlightsSection | null | undefined} section */
  function pruneSection(section) {
    if (!section || !Array.isArray(section.photos)) return;
    var before = section.photos.length;
    // Replace (don't splice) the array so any open lightbox keeps navigating
    // its original, stable photo set.
    var kept = section.photos.filter(function(p) { return p.id !== photoId; });
    if (kept.length !== before) {
      pruneUndecidedStats(section, section.photos.find(function(p) { return p.id === photoId; }),
        section.photo_count || before);
      delete section.preparation;
      section.photos = kept;
      section.photo_count = Math.max(0, (section.photo_count || before) - 1);
      if (typeof section.loaded_count === 'number') {
        section.loaded_count = Math.max(0, section.loaded_count - 1);
      }
      // A tie decision names the row's tied highlights; pruning one of them
      // leaves "N highlights here" false until the next reload, so clear
      // it and let bucketDecision skip the line in the meantime.
      var decision = /** @type {HighlightsBucket} */ (section).best_decision;
      if (decision && Array.isArray(decision.tied_photo_ids)
          && decision.tied_photo_ids.indexOf(photoId) >= 0) {
        /** @type {HighlightsBucket} */ (section).best_decision = null;
      }
      changed = true;
    }
  }

  (state.currentData.buckets || []).forEach(pruneSection);
  otherSections(state.currentData).forEach(pruneSection);

  if (changed) {
    // Drop only buckets fully emptied by the rejection. A large bucket may
    // still have eligible photos behind `has_more` even after every loaded
    // card is rejected (photo_count stays positive), so keep it — its expand
    // button is the user's only way to load the rest without a refresh.
    /** @param {HighlightsSection} b */
    var hasPhotos = function(b) { return (b.photo_count || 0) > 0 || (b.photos || []).length > 0; };
    if (state.currentData.buckets) {
      state.currentData.buckets = state.currentData.buckets.filter(hasPhotos);
    }
    if (state.currentData.undecided) {
      state.currentData.undecided = state.currentData.undecided.filter(hasPhotos);
    }
    if (state.currentData.meta && typeof state.currentData.meta.eligible === 'number') {
      state.currentData.meta.eligible = Math.max(0, state.currentData.meta.eligible - 1);
    }
  }
  return changed;
}
