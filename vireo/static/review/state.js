// Review page state: the loaded predictions, the active view selections, and
// the load guards every decision checks. An ES module cannot reassign another
// module's `let`, so the page's files write fields of this one object.
// ES module.

/** @type {ReviewState} */
export var state = {
  // The collection-filtered view of `allPredictions`, holding the same objects.
  predictions: [],
  // Every prediction the last load returned.
  allPredictions: [],
  currentTab: 'all',
  currentModel: 'all',
  currentCollection: 'all',
  currentSort: 'filename',
  minConfidence: 0,
  // Set from ?labels_fingerprint=.
  currentLabelsFingerprint: null,
  // Set from ?photo_id= (the deep link from Browse).
  currentPhotoIdFilter: null,
  availableModels: [],
  // The photos of the active collection; null means no collection filter.
  collectionPhotoIds: null,
  thumbSize: 400,
  mode: 'review',
  // The Detection review select: 'all', 'questionable' or 'deferred'.
  reviewEvidenceFilter: 'all',

  // Bumped by every loadPredictions() call and every collection switch; a
  // response whose epoch is no longer current is dropped. The bootstrap
  // starts an unfiltered fetch and VireoFilter.init() may start a filtered
  // one: if the unfiltered fetch resolved last, it would overwrite
  // allPredictions, the grid and the filter-bar total with unfiltered rows
  // while the filter chips stayed active.
  loadPredictionsEpoch: 0,

  // True while a loadPredictions() request, or a collection switch's
  // membership fetch, is in flight. `predictions` and the action bar still
  // hold the previous response until the new one returns, so a click on
  // Accept All (or a keyboard accept/skip) in that gap would iterate the
  // stale list under the newer visible chips. renderButtons() disables
  // Accept All while this is true, every decision entry point returns early,
  // and each decision captures the epoch on entry so a mid-flight reload
  // stops it before it commits to rows that are no longer shown.
  predictionsReloading: false,
};
