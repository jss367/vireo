// Page startup: the module the template loads. Binds the template's
// data-pipeline-review-on controls and the delegated listeners for rendered
// markup, then runs the registrations and startup requests in a fixed order.
// ES module.

import { bindAnalysisRetryControls } from './analysis-retry.js';
import { bindPipelineReviewContextMenu } from './context-menu.js';
import { bindCollectionCoverage } from './coverage.js';
import { bindPipelineReviewPhotoEvents } from './events.js';
import { batchSetFlag, setPipelineReviewFlag } from './flags.js';
import {
  bindGroupReviewKeyboard, grmApply, grmOnSpeciesInput, grmOnToggleChange, grmRemoveFromGroup,
} from './group-changes.js';
import { bindBurstComparison } from './group-comparison.js';
import { grmLoupeImgLoaded, grmSetLoupeZoom, grmSetResolution } from './group-resolution.js';
import { closeGroupReview, grmNativeMenuSelection } from './group-session.js';
import {
  bindGroupReviewResize, grmCalculateBoxSharpness, grmLoupeMouseDown, grmLoupeMove, grmLoupeReset,
  grmLoupeToggleLock, grmLoupeZoom, grmResetAllOffsets, grmSetThumbSize, grmToggleEyeAlign,
  restoreGroupReviewThumbSize,
} from './group-viewport.js';
import { closeInspect } from './inspection.js';
import {
  openPipelineLightbox, pipelineReviewLightboxOptions, registerPipelineReviewLightboxBrowseHook,
} from './lightbox-integration.js';
import { initPipelineReviewPage } from './loading.js';
import {
  addToCollection, batchAddKeyword, bindPipelineReviewOrganizationKeyboard, confirmPipelineCollection,
  confirmPipelineKeyword, hidePipelineCollectionModal, hidePipelineKeywordModal,
} from './organization.js';
import {
  batchSetRating, copyPhotoPaths, getActiveSelection, revealPhoto, setRatingFor, setWildlifeExcludedFor,
} from './photo-actions.js';
import { bindPipelineReviewRenderedMarkup } from './rendered-actions.js';
import {
  dismissDegradedBanner, onReviewScopeCollectionChange, onReviewScopeFolderChange, onReviewScopeModeChange,
  registerPipelineReviewScopeHook, toggleReviewScopeRegroup,
} from './scope.js';
import { registerPageHooks } from './shared.js';
import { bindPipelineReviewSpeciesDropdown, registerPipelineReviewHistoryHooks } from './species-editor.js';
import {
  loadPipelineReviewTuningDefaults, onGroupingChange, onScoringChange, resetGroupingDefaults,
  resetScoringDefaults, saveGroupingDefaults,
} from './tuning.js';
import {
  clearSpeciesFilter, setEncounterSort, setFilter, setMinConfidence, setSpeciesFilter, toggleHideConfirmed,
  toggleHideWithoutSuggestions, togglePhotoLabels, togglePipelineSidebar, toggleSpeciesFilterSearchOption,
  updateThumbSize,
} from './view-controls.js';

/** @param {HTMLElement} el The control's value, as its handler receives it. */
function valueOf(el) {
  return /** @type {HTMLInputElement | HTMLSelectElement} */ (el).value;
}

/** @param {HTMLElement} el The literal the control passes its handler. */
function argOf(el) {
  return el.dataset.pipelineReviewArg || '';
}

/**
 * The template's controls name their handlers in
 * `data-pipeline-review-on="event:name"` instead of inline on*= attributes,
 * with a handler's literal argument in `data-pipeline-review-arg`; an unknown
 * name throws so a typo fails loudly. A handler that reads its control gets
 * the element.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
var PIPELINE_REVIEW_HANDLERS = {
  onScoringChange: function(_event, el) { onScoringChange(/** @type {HTMLInputElement} */ (el)); },
  resetScoringDefaults: function() { resetScoringDefaults(); },
  onGroupingChange: function(_event, el) { onGroupingChange(/** @type {HTMLInputElement} */ (el)); },
  resetGroupingDefaults: function() { resetGroupingDefaults(); },
  saveGroupingDefaults: function() { return saveGroupingDefaults(); },
  updateThumbSize: function(_event, el) { updateThumbSize(valueOf(el)); },
  setMinConfidence: function(_event, el) { setMinConfidence(valueOf(el)); },
  togglePhotoLabels: function(_event, el) { togglePhotoLabels(/** @type {HTMLInputElement} */ (el).checked); },
  togglePipelineSidebar: function() { togglePipelineSidebar(); },
  dismissDegradedBanner: function() { dismissDegradedBanner(); },
  setFilter: function(_event, el) { setFilter(argOf(el)); },
  toggleHideConfirmed: function() { toggleHideConfirmed(); },
  toggleHideWithoutSuggestions: function() { toggleHideWithoutSuggestions(); },
  setSpeciesFilter: function(_event, el) { setSpeciesFilter(valueOf(el)); },
  toggleSpeciesFilterSearchOption: function(_event, el) {
    toggleSpeciesFilterSearchOption(/** @type {'match_case' | 'whole_word'} */ (argOf(el)));
  },
  clearSpeciesFilter: function() { clearSpeciesFilter(); },
  onReviewScopeModeChange: function(_event, el) { onReviewScopeModeChange(valueOf(el)); },
  onReviewScopeFolderChange: function(_event, el) { onReviewScopeFolderChange(valueOf(el)); },
  onReviewScopeCollectionChange: function(_event, el) { onReviewScopeCollectionChange(valueOf(el)); },
  toggleReviewScopeRegroup: function() { toggleReviewScopeRegroup(); },
  setEncounterSort: function(_event, el) { setEncounterSort(valueOf(el)); },
  closeInspectOnBackdrop: function(event, el) { if (event.target === el) closeInspect(); },
  hidePipelineKeywordModalOnBackdrop: function(event, el) { if (event.target === el) hidePipelineKeywordModal(); },
  confirmPipelineKeywordOnEnter: function(event) {
    if (/** @type {KeyboardEvent} */ (event).key === 'Enter') return confirmPipelineKeyword();
  },
  confirmPipelineKeyword: function() { return confirmPipelineKeyword(); },
  hidePipelineKeywordModal: function() { hidePipelineKeywordModal(); },
  hidePipelineCollectionModalOnBackdrop: function(event, el) {
    if (event.target === el) hidePipelineCollectionModal();
  },
  confirmPipelineCollectionOnEnter: function(event) {
    if (/** @type {KeyboardEvent} */ (event).key === 'Enter') return confirmPipelineCollection();
  },
  confirmPipelineCollection: function() { return confirmPipelineCollection(); },
  hidePipelineCollectionModal: function() { hidePipelineCollectionModal(); },
  closeGroupReview: function() { closeGroupReview(); },
  grmLoupeMouseDown: function(event) { grmLoupeMouseDown(/** @type {MouseEvent} */ (event)); },
  grmLoupeMove: function(event) { grmLoupeMove(/** @type {MouseEvent} */ (event)); },
  grmLoupeReset: function() { grmLoupeReset(); },
  grmLoupeToggleLock: function(event) { grmLoupeToggleLock(/** @type {MouseEvent} */ (event)); },
  grmLoupeZoom: function(event) { grmLoupeZoom(/** @type {WheelEvent} */ (event)); },
  grmLoupeImgLoaded: function() { grmLoupeImgLoaded(); },
  grmResetAllOffsets: function() { grmResetAllOffsets(); },
  grmToggleEyeAlign: function() { grmToggleEyeAlign(); },
  grmCalculateBoxSharpness: function() { return grmCalculateBoxSharpness(); },
  grmOnSpeciesInput: function() { grmOnSpeciesInput(); },
  grmRemoveFromGroup: function() { grmRemoveFromGroup(); },
  grmSetThumbSize: function(_event, el) { grmSetThumbSize(valueOf(el)); },
  grmSetResolution: function(_event, el) { grmSetResolution(valueOf(el)); },
  grmSetLoupeZoom: function(_event, el) { grmSetLoupeZoom(valueOf(el)); },
  grmOnToggleChange: function(_event, el) { grmOnToggleChange(argOf(el)); },
  grmApply: function() { return grmApply(); },
};

function bindPipelineReviewMarkup() {
  document.querySelectorAll('[data-pipeline-review-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.pipelineReviewOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = PIPELINE_REVIEW_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Pipeline Review handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

// The controls are bound before anything else so each one's handler runs
// ahead of every listener the calls below add to the same element.
bindPipelineReviewMarkup();
bindPipelineReviewRenderedMarkup();

loadPipelineReviewTuningDefaults();

// The shared navbar and lightbox call these through Vireo.pageHook (see
// vireo-page-hooks.js); the register* calls below add the rest.
registerPageHooks({
  getActiveSelection: getActiveSelection,
  getGroupModalSelection: grmNativeMenuSelection,
  batchSetRating: batchSetRating,
  batchSetFlag: batchSetFlag,
  setRatingFor: setRatingFor,
  setFlagFor: setPipelineReviewFlag,
  revealPhoto: revealPhoto,
  copyPhotoPaths: copyPhotoPaths,
  batchAddKeyword: batchAddKeyword,
  addToCollection: addToCollection,
  openPipelineLightbox: openPipelineLightbox,
});
registerPipelineReviewScopeHook();
bindPipelineReviewSpeciesDropdown();
registerPipelineReviewHistoryHooks();
restoreGroupReviewThumbSize();
bindGroupReviewResize();
bindBurstComparison();
// The document keydown listeners are added in this order, after the navbar's:
// Group Review's, then the keyword and collection dialogs'.
bindGroupReviewKeyboard();
registerPageHooks({
  getLightboxOpenOptions: pipelineReviewLightboxOptions,
  setWildlifeExcludedFor: setWildlifeExcludedFor,
});
registerPipelineReviewLightboxBrowseHook();
bindPipelineReviewOrganizationKeyboard();
bindPipelineReviewContextMenu();
bindPipelineReviewPhotoEvents();
bindCollectionCoverage();
bindAnalysisRetryControls();

initPipelineReviewPage();
