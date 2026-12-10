// Page state the Process page's modules share: the source selection, the
// collection preview, the run in this tab, the run plan and the live stage
// overrides. A module cannot reassign another module's `let`, so files write
// these fields. State one file owns alone (the saved-process editor, the slot
// poller, the labels modal) stays private to that file.
// ES module.

/** @type {PipelineState} */
export const state = {
  // True until the /api/pipeline/page-init handler has run. The handler
  // assigns enableEyeKeypoints.checked from the config, so a test (or any code
  // racing the first load) that changes a stage toggle while this is true can
  // have its change overwritten.
  pageInitPending: true,
  // Why a Dashboard deep link's scope cannot be used; blocks Start while set.
  dashboardActionScopeError: '',

  // Folder paths from a ?folder= deep link, checked once the folder list loads.
  prefillFolderPaths: [],
  // 'folders' or 'collection'.
  sourceMode: 'folders',

  // True while a saved process is being applied to the stage toggles, so the
  // toggle handlers do not mark the process modified.
  applyingProcess: false,

  // The collection preview response, and which of its files are selected
  // ({filePath: true/false}).
  previewData: null,
  previewSelected: {},
  previewLoading: false,

  // The pipeline run this tab started.
  pipelineRunning: false,
  pipelineAbort: false,
  pipelineCancelling: false,
  pipelineEventSource: null,
  pipelineResolve: null,

  // Live overrides of the plan-derived pill state, keyed by card suffix.
  // runningStages is per stage because stages run concurrently (scan alongside
  // thumbnails and previews): one shared slot would let one stage's update
  // clobber another's "Running…" pill on the next refresh.
  runningStages: {},
  // suffix -> 'done' | 'warning' | 'failed' | 'cancelled' | 'skipped' | 'will-skip' | 'done-prior'
  stageOutcomes: {},

  // The response of POST /api/pipeline/plan for the current selections, keyed
  // by stage suffix: {Classify: {state, summary, detail}, Extract: ..., ...}.
  // It is the source of each pill and stage summary while no run is active,
  // so the page never calls a stage done when the next run has work to do.
  pipelinePlan: null,
  // The newest plan request; a response for an older sequence is dropped.
  planFetchSeq: 0,
  planDebounceTimer: null,
  // True while a plan refresh is debounced or in flight. updateStartButton()
  // keeps Start disabled meanwhile, so a fast click cannot start a classify
  // run the fresh plan would block.
  planRefreshPending: false,
};
