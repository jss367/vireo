// Cull page state: the analysis on screen and its unfiltered source, the busy
// and pending flags, the user's pinned and applied decisions, the collection
// and species scope, the expanded species, the focused group, the favorite
// references and the open comparison, the slider debounce timers and the
// slider defaults. ES module: the page's other modules import `state` and
// read and write its fields; nothing here is a global.

/**
 * @typedef {object} CullState
 * @property {CullData | null} cullData
 *   The cull view built from `pipelineResults` (data.js).
 * @property {boolean} cullBusy
 *   An Apply, a delete preparation, an orphan restore or a history refresh is
 *   in flight.
 * @property {number} cullAnalysisPending
 *   Recompute requests in flight.
 * @property {number} cullAnalysisSeq
 *   The newest recompute; a response for an older one is dropped.
 * @property {boolean} cullDirty
 *   Some pinned decision is not saved yet.
 * @property {Record<string, CullAction>} cullManualDecisions
 *   Per-photo decisions the user made by hand this session: photo_id ->
 *   action. They outrank both the saved flag and the freshly computed label,
 *   so a slider tweak re-runs the analysis without silently undoing them.
 * @property {Record<string, CullAction>} cullAppliedDecisions
 *   Pinned decisions already written to the database, photo_id -> action.
 *   "Review" is the one decision a photo flag cannot hold, so a review pin
 *   stays after Apply (otherwise the card would snap back to the suggestion
 *   the moment it was saved); it just no longer counts as unsaved work.
 * @property {Record<string, number>} cullRejectKeepers
 *   The reference a photo was compared against when it was rejected in
 *   Compare, photo_id -> keeper photo_id. Apply records the reject in favor
 *   of that photo; a reject made any other way falls back to its scene
 *   group's best kept photo (keepers.js).
 * @property {CullOrphan[]} cullOrphans
 *   Saved rejects whose keeper has since been deleted or rejected.
 * @property {CullSourceResults | null} pipelineResults
 *   The analysis on screen. Saved photo flags always outrank its suggestions.
 * @property {CullSourceResults | null} cullSourceResults
 *   The unfiltered analysis of the collection, which the species and date
 *   filters narrow.
 * @property {number | null} cullSourceCollectionId
 *   The collection `cullSourceResults` was computed for.
 * @property {number | null} selectedCollectionId
 * @property {Map<string, string>} cullSelectedSpecies
 *   The species filter: species key -> display name.
 * @property {boolean} cullScopeFailed
 *   The filters on screen have no matching analysis yet (an invalid date
 *   range, or a scoped recompute still running or failed).
 * @property {Record<string, boolean>} expandedSpecies
 * @property {'all' | 'keep' | 'suggested' | 'review'} cullView
 *   A local review queue. It never changes the analysis or the save scope.
 * @property {boolean} groupByEncounter
 * @property {CullGroupRef} focusedCullGroup
 * @property {Record<string, number | null>} cullFavoriteReferences
 *   The favorite each species compares against: species key -> photo_id.
 * @property {{species: string, photoId: number, acceptedOnly: boolean, ready: {photoId: number, reference: number} | null} | null} cullCompareState
 *   The requested photo, and the pair available for decisions after both images are visible.
 * @property {number} cullComparisonSeq
 *   The newest comparison render; an older one stops after its await.
 * @property {CullCompare | null} browseCompare
 *   The comparison overlay's controller, built at startup (favorites.js).
 * @property {ReturnType<typeof setTimeout> | null} reflowTimer
 * @property {ReturnType<typeof setTimeout> | null} regroupTimer
 * @property {Record<string, number>} scoringDefaults
 * @property {Record<string, number>} groupingDefaults
 */

/** @type {CullState} */
export const state = {
  cullData: null,
  cullBusy: false,
  cullAnalysisPending: 0,
  cullAnalysisSeq: 0,
  cullDirty: false,
  cullManualDecisions: {},
  cullAppliedDecisions: {},
  cullRejectKeepers: {},
  cullOrphans: [],
  pipelineResults: null,
  cullSourceResults: null,
  cullSourceCollectionId: null,
  selectedCollectionId: null,
  cullSelectedSpecies: new Map(),
  cullScopeFailed: false,
  expandedSpecies: {},
  cullView: 'all',
  groupByEncounter: false,
  focusedCullGroup: { speciesIdx: null, groupIdx: null },
  cullFavoriteReferences: Object.create(null),
  cullCompareState: null,
  cullComparisonSeq: 0,
  browseCompare: null,
  reflowTimer: null,
  regroupTimer: null,
  scoringDefaults: {},
  groupingDefaults: {},
};
