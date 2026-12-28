// Page startup: the module the template loads. Registers the page hooks,
// binds the template's data-highlights-on controls and the filter controls,
// the lightbox listeners, restores the saved view preferences, and loads on
// DOMContentLoaded.
// ES module.

import {
  lightboxOpenOptions, lightboxPhotoList, speciesNavigation, VireoTextSearch, VireoViewPreferences, registerPageHooks,
} from './shared.js';
import { bindSpeciesViews, describeLimit } from './views.js';
import { bindComparisons } from './comparisons.js';
import { onHighlightFlagChanged } from './flag-changes.js';
import { hideHighlightUndo, undoLastHighlightReject, updateHighlightsLightboxControls } from './lightbox.js';
import { debounceLoad, highlightsAfterHistoryChange, loadHighlights, updateAdvancedHighlightsOptions } from './loading.js';
import { bindLibraryView, readsLibraryView } from './library-view.js';
import { highlightSpeciesScope } from './scope.js';
import { render } from './render.js';
import { closeSaveModal, doSave, exportSpeciesPhotos, refreshSaveTarget, showSaveModal } from './save.js';
import { closeSpeciesModal, submitSpeciesModal } from './species.js';
import { state } from './state.js';
import {
  acceptSuggestion, closeSuggestionReview, discardSuggestion, hideSuggestionUndo, onSuggestionReviewKey,
  openSuggestionPhoto, openSuggestionReview, retrySuggestionImage, setSuggestionView, stepSuggestion,
  suggestionCropChoiceChanged, suggestionImageFailed, toggleSuggestionBefore, undoSuggestionDiscard,
} from './suggestion-review.js';
import { bindSuggestionImageFallback, cancelSuggestionJob, prepareSuggestions } from './suggestions.js';

// The navbar's undo/redo and the lightbox's curation actions call these.
registerPageHooks({
  afterHistoryChange: highlightsAfterHistoryChange,
  getLightboxOpenOptions: function(photoId) { return lightboxOpenOptions(photoId, lightboxPhotoList()); },
  loadHighlights: loadHighlights,
  updateHighlightsLightboxControls: updateHighlightsLightboxControls,
});

/**
 * The template's controls name their handlers in
 * `data-highlights-on="event:name"` instead of inline on*= attributes; an
 * unknown name throws so a typo fails loudly.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
var HIGHLIGHTS_HANDLERS = {
  searchMatchCase: function() { VireoTextSearch.toggle('highlightSearch', 'match_case', debounceLoad); },
  searchWholeWord: function() { VireoTextSearch.toggle('highlightSearch', 'whole_word', debounceLoad); },
  speciesMatchCase: function() { VireoTextSearch.toggle('highlightSpecies', 'match_case', debounceLoad); },
  speciesWholeWord: function() { VireoTextSearch.toggle('highlightSpecies', 'whole_word', debounceLoad); },
  exportSpeciesPhotos,
  showSaveModal: function() { return showSaveModal(); },
  undoLastHighlightReject: function() { return undoLastHighlightReject(); },
  hideHighlightUndo: function() { hideHighlightUndo(); },
  closeSaveModal: function() { closeSaveModal(); },
  refreshSaveTarget: refreshSaveTarget,
  saveReplace: function() { return doSave('replace'); },
  saveNew: function() { return doSave('new'); },
  speciesModalBackdrop: function(event, el) { if (event.target === el) closeSpeciesModal(); },
  closeSpeciesModal: function() { closeSpeciesModal(); },
  submitSpeciesModal: function() { return submitSpeciesModal(); },
  reviewSuggestions: function() { openSuggestionReview(); },
  prepareSuggestions: function() { return prepareSuggestions(); },
  cancelSuggestionJob: function() { return cancelSuggestionJob(); },
  suggestionBackdrop: function(event, el) { if (event.target === el) closeSuggestionReview(); },
  closeSuggestionReview: function() { closeSuggestionReview(); },
  suggestionViewFull: function() { setSuggestionView('full'); },
  suggestionViewCropped: function() { setSuggestionView('cropped'); },
  toggleSuggestionBefore: function() { toggleSuggestionBefore(); },
  suggestionCropChoiceChanged: function() { suggestionCropChoiceChanged(); },
  suggestionImageFailed: function() { suggestionImageFailed(); },
  retrySuggestionImage: function() { return retrySuggestionImage(); },
  previousSuggestion: function() { stepSuggestion(-1); },
  nextSuggestion: function() { stepSuggestion(1); },
  openSuggestionPhoto: function() { openSuggestionPhoto(); },
  discardSuggestion: function() { return discardSuggestion(); },
  acceptSuggestion: function() { return acceptSuggestion(); },
  undoSuggestionDiscard: function() { return undoSuggestionDiscard(); },
  hideSuggestionUndo: function() { hideSuggestionUndo(); },
};

function bindHighlightsMarkup() {
  document.querySelectorAll('[data-highlights-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.highlightsOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = HIGHLIGHTS_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Highlights handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

/** @param {string} id */
function highlightsEl(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @param {Event} event */
function controlValue(event) {
  return /** @type {HTMLInputElement} */ (event.currentTarget).value;
}

/** A filter that changes which buckets exist: collapse every row, then reload. */
function resetExpansionAndReload() {
  speciesNavigation.refresh();
  state.expandedBuckets.clear();
  state.unidentifiedExpanded = false;
  loadHighlights();
}

function bindHighlightsControls() {
  highlightsEl('speciesModalInput').addEventListener('keydown', function(event) {
    if (event.key === 'Enter') {
      event.preventDefault();
      submitSpeciesModal();
    } else if (event.key === 'Escape') {
      closeSpeciesModal();
    }
  });
  highlightsEl('qualitySlider').addEventListener('input', function(event) {
    highlightsEl('qualityValue').textContent = (Number(controlValue(event)) / 100).toFixed(2);
    debounceLoad();
  });
  highlightsEl('confidenceSlider').addEventListener('input', function(event) {
    highlightsEl('confidenceValue').textContent = controlValue(event) + '%';
    debounceLoad();
  });
  highlightsEl('highlightSearch').addEventListener('input', function() { debounceLoad(); });
  highlightsEl('speciesSearch').addEventListener('input', function() { debounceLoad(); });
  var year = /** @type {HTMLSelectElement} */ (highlightsEl('yearSelect'));
  const view = speciesNavigation.selection();
  var saved = view ? view.base.year : VireoViewPreferences.read('vireo.highlights.year');
  if (typeof saved === 'string' && /^[1-9][0-9]{3}$/.test(saved)) {
    year.add(new Option(saved, saved, true, true));
  }
  year.addEventListener('change', function() {
    VireoViewPreferences.write('vireo.highlights.year', year.value);
    if (speciesNavigation.selection()?.dates) return speciesNavigation.setDate(null);
    resetExpansionAndReload();
  });

  highlightsEl('perRowSlider').addEventListener('input', function() {
    describeLimit();
    state.expandedBuckets.clear();
    state.unidentifiedExpanded = false;
    if (state.currentData) render();
  });
  highlightsEl('sortSelect').addEventListener('change', function() {
    if (state.currentData) render();
  });
  window.addEventListener('advancedmodechange', updateAdvancedHighlightsOptions);
  window.addEventListener('devmodechange', updateAdvancedHighlightsOptions);
  // Reset per-row expand state when the user picks a different folder
  // so the new folder's rows don't inherit the previous folder's state.
  highlightsEl('clearFolder').addEventListener('click', () => {
    const picker = /** @type {HTMLSelectElement} */ (highlightsEl('folderSelect'));
    picker.selectedIndex = 0;
    picker.dispatchEvent(new Event('change'));
  });
  highlightsEl('folderSelect').addEventListener('change', function(event) {
    VireoViewPreferences.write('vireo.highlights.folder', controlValue(event));
    speciesNavigation.folderChanged(false);
    resetExpansionAndReload();
  });
}

bindComparisons();
bindHighlightsMarkup();
document.addEventListener('lightbox:photochanged', function(event) {
  var detail = /** @type {CustomEvent<{photoId?: number}>} */ (event).detail;
  state.activeLightboxPhotoId = detail ? (detail.photoId ?? null) : null;
  updateHighlightsLightboxControls(state.activeLightboxPhotoId);
});
bindHighlightsControls();
document.addEventListener('lightbox:flagchanged', onHighlightFlagChanged);
bindSuggestionImageFallback(highlightsEl('content'));
// Capture phase, so the review's Escape and arrow keys never reach the
// page shortcuts behind it.
document.addEventListener('keydown', onSuggestionReviewKey, true);

VireoViewPreferences.restoreAll(highlightsEl('controlsBar'));
bindSpeciesViews(resetExpansionAndReload);
document.addEventListener('DOMContentLoaded', function() { updateAdvancedHighlightsOptions(); });
/** The photos changed under the page: drop the rows on screen and load the new ones. */
function scopeChanged() {
  state.currentData = null;
  highlightsEl('content').replaceChildren();
  resetExpansionAndReload();
}

document.addEventListener('DOMContentLoaded', async function() {
  if (readsLibraryView()) {
    // The photo view picker chooses the photos, so the page's own folder,
    // year and species controls stay hidden and unmounted.
    bindLibraryView(scopeChanged).catch(function() { /* The picker stays hidden and the page keeps the view it has. */ });
    loadHighlights();
    return;
  }
  if (speciesNavigation.selection()) await speciesNavigation.verify();
  speciesNavigation.mount(highlightSpeciesScope, scopeChanged);
  loadHighlights();
});
