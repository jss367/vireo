// Shared results, scope, filters, and persisted view state.
// An ES module cannot reassign another module's `let`, so the page's files
// write fields of this one object.
// ES module.

/** @type {ReviewPageState} */
export var state = {
  pipelineResults: null,
  // Bind actions to the workspace that supplied the displayed review.
  pipelineReviewWorkspaceId: null,
  activeFilter: 'all',
  minConfidence: 40,
  speciesFilter: '',
  speciesFilterText: '',
  speciesFilterSearchOptions: {matchCase: false, wholeWord: false},
  speciesDropdownSearchOptions: {matchCase: false, wholeWord: false},
  hideConfirmed: false,
  hideWithoutSuggestions: false,
  // Captured from /api/pipeline/page-init so computeReviewNow() can apply
  // the same workspace-override logic the happy path uses on page load.
  workspaceOverrides: null,
  // Captured from /api/pipeline/page-init so computeReviewNow() can re-render
  // the degraded-features banner using the current readiness snapshot
  // (regroup-live doesn't return readiness, but the missing-features set is
  // unchanged by computing the cache).
  reviewReadiness: null,
  resultsCacheInfo: null,
  cachedPipelineResults: null,
  cachedResultsCacheInfo: null,
  reviewScopeMode: 'cache',
  reviewScopeCollectionId: null,
  reviewScopeCollections: [],
  reviewScopeFolderId: null,
  reviewScopeFolders: [],
  // Folder and Collection scopes filter the saved review to these photo IDs
  // (null shows every photo). pipelineResults stays the full saved review, so
  // edits and saves keep working while the scope is narrowed.
  reviewScopePhotoIds: null,
  // Photos in the chosen folder/collection, including ones the saved review
  // does not cover, so the page can say how many were never reviewed.
  reviewScopeTotal: null,
  // True when the user asked to regroup the folder/collection on its own.
  // That view comes from regroup-live and is view-only like Workspace scope.
  reviewScopeRegrouped: false,
  reviewScopeRequestSeq: 0,
  // Separate counter for the Folder/Collection scope-photos membership load so
  // that reflow/regroup-live slider requests (which must still be cancelled by
  // a scope change through reviewScopeRequestSeq) don't invalidate an in-flight
  // membership response. If the two shared a counter, a slider moved while
  // scope membership was loading would drop the valid membership result and
  // then render the tuning response against the empty pre-fetch scope set,
  // leaving the filtered view at zero photos until the user reselected scope.
  reviewScopeMembershipSeq: 0,
  showPhotoLabels: false,
  // Survives re-renders so confirming/filtering doesn't re-expand collapsed
  // encounters. Keyed by the encounter's full sorted photo_id set so that
  // detach/regroup (which change composition) naturally invalidate the key
  // instead of letting it migrate to a sibling encounter that happens to
  // share the original first photo_id.
  collapsedEncounters: new Set(),
  // Display order for the encounter list. Does NOT reorder currentReviewResults().encounters;
  // renderResults() iterates a sorted list of original indices so every encounter's
  // canonical index (focus, detach, species overrides, GRM) stays valid.
  encounterSort: 'default',

  // The photos the last right-click on a card named (context-menu.js). The
  // shared native Photo menu resolves them through getActiveSelection() for
  // keyboard-driven actions; a deleted photo is dropped in events.js.
  pipelineReviewContextPhotoIds: [],
  // Photo IDs each rendered bulk-reject button actually represents, keyed by the
  // same 'encounter:ei' / 'burst:ei:bi' strings that group flag targets use.
  // renderResults() rebuilds this every render so hide-confirmed AND the label /
  // species-conflict filter both narrow the target to what the user can see.
  // groupFlagTarget() in flags.js reads from here so the click applies to the
  // visible set, not the raw underlying photo list.
  pipelineReviewVisibleTargets: {},
  // The encounter whose algorithm trace the sidebar shows (summary.js);
  // renderResults() moves it to a rendered encounter and a deletion clears it.
  focusedEncounterIdx: null,
  // The photo the inspector shows; the inspector's P/X shortcuts and
  // getActiveSelection() act on it.
  inspectPhotoId: null,
  // The species filter's debounced render (view-controls.js); renderResults()
  // cancels it, since it is that render.
  speciesFilterRenderTimer: null,
};

export var PIPELINE_SIDEBAR_STORAGE_KEY = 'vireo.pipelineReview.sidebarCollapsed';
export var PIPELINE_VIEW_STATE_STORAGE_KEY = 'vireo.pipelineReview.viewState';
export var PIPELINE_REVIEW_FILTERS = ['all', 'KEEP', 'REVIEW', 'REJECT', 'SPECIES_CONFLICT'];
export var PIPELINE_ENCOUNTER_SORTS = ['default', 'photos_desc', 'photos_asc', 'bursts_desc', 'time_desc', 'time_asc'];

// Rendering and group actions require the selected snapshot or member to exist.
// Keep that invariant explicit at deferred callback and indexed-read boundaries.
/** @template T @param {T | null | undefined} value @returns {T} */
export function requireReviewValue(value) {
  if (value == null) throw new Error('The selected review data is no longer available.');
  return value;
}

/** @returns {ReviewResults} */
export function currentReviewResults() {
  return requireReviewValue(state.pipelineResults);
}
