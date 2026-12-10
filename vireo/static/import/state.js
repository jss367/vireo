// Page state the Import page's modules share: sources, preview, selection,
// readiness, destination targets and the job. A module cannot reassign another
// module's `let`, so files write these fields. State one file owns alone (the
// location suggestions, the remote-target request sequence, the staging
// outcome note) stays private to that file.
// ES module.

/* Import page: adds folders in place or copies them to an archive, renders
   live progress from the job's SSE stream, and only shows safe-to-format
   messaging for verified archive-copy imports. */
/** @type {ImportState} */
export const state = {
  sources: [],
  activeJobId: null,
  es: null,
  // Card folders the finished import copied from — handed to the Card
  // cleanup page by the result card's "Free up card space…" button.
  cardCleanupImportSources: [],
  stagingResultsByPath: {},
  sourceCounts: {},
  sourceCountTickTimer: null,
  // No frame for this long from a folder that is being walked means the walk
  // is probably blocked on the storage itself (dead NAS mount, sleeping
  // removable drive) — the walker emits heartbeats while it makes progress.
  sourceScanStallMs: 15000,
  activeImportMode: 'in_place',
  importRemoteTargets: [],
  // The target list the last applied /api/remote-targets response replaced,
  // so a re-fetch can tell which saved target the selection pointed at.
  previousRemoteTargets: [],
  importRsyncAvailable: false,
  importSshAvailable: false,
  // When the after-import gate last re-fetched the remote targets (ms epoch);
  // 0 forces the next check to fetch.
  afterMoveTargetsCheckedAt: 0,
  destStructureSeq: 0,
  // Monotonic sequence for the import preview / duplicate-check flow so a
  // slow older previewImport() response can't overwrite the summary text
  // or trigger a folder-structure render on top of a newer preview's
  // results. Incremented at the top of previewImport().
  importPreviewSeq: 0,
  importPreviewTimer: null,
  // Own every request spawned by the active preview. Starting a new preview
  // aborts this controller so an obsolete byte-for-byte duplicate check does
  // not keep reading the card / archive in the background.
  importPreviewAbort: null,
  importThumbSchedulerCancel: null,
  // Last args passed to renderImportPreviewGrid, so the "Hide duplicates"
  // filter can re-render locally.
  lastImportPreviewRender: null,
  importTags: [],
  // User intent ONLY: paths the user explicitly unchecked. Duplicate verdicts
  // are a separate eligibility overlay and are never written in here — see the
  // import-file-selection spec §1. Keeping these separate is what makes the
  // checkbox state safe to re-derive on every render.
  importDeselected: new Set(),
  importPreviewedPaths: [],
  // Current preview's verified interrupted-import leftovers. They remain
  // selectable for adoption, but require no transfer.
  importRecoveredPaths: new Set(),
  importSelectionAnchor: null,
  importDayGroups: new Map(),
  importCollapsedDays: new Set(),
  newImagesSnapshotId: null,
  // New-images flow only: captured file count per folder, the capture's total,
  // and the folders the user left out of this import (sent as exclude_folders).
  newImagesFolderCounts: {},
  newImagesFileCount: 0,
  newImagesExcludedFolders: new Set(),
  // Preview lifecycle, read only by updateStartGate(). The four states below
  // must stay distinguishable — collapsing "no preview run" with "in flight"
  // is what would let a user who picked 100 of 5,000 files hit Start during the
  // disk walk and copy all 5,000, because previewImport() clears the grid
  // BEFORE the walk and the signature at that moment still matches the UI.
  //   null captured signature .. no preview has completed; Start imports
  //                              everything, which is the pre-selection
  //                              behaviour and is safe because nothing on
  //                              screen claims otherwise.
  //   captured + unchanged .... the grid on screen is what will be imported.
  //   captured + changed ...... the controls moved on; the grid is a lie.
  //   in flight / draining .... the grid is empty or incomplete.
  importPreviewInFlight: false,
  importDupStreamPending: false,
  importPreviewFailed: false,
  importPreviewCapturedSignature: null,
  // True between POSTing the import job and learning its id — activeJobId is
  // still null across that await, and without this the gate would re-enable
  // Start and allow a double submit.
  importStartPending: false,
  // Owned by the new-images (snapshot) flow: Start is blocked while the frozen
  // list loads, when the capture found nothing, and after a load failure. It
  // contributes no label — #newImagesImportSource already says why.
  newImagesStartBlocked: false,
  importExiftoolReady: null,
  importExiftoolRequired: true,
  lastFinishedImportJob: null,
  importRecoveryGeneration: 0,

  // True once initImportPage() has resolved the workspace's after-import
  // default into the select. Until then, the select still shows its HTML
  // initial value (__none__), which selectedAfterImport() would surface as
  // an explicit null. Posting `after_import: null` tells the import
  // endpoint to run import-only and skip the workspace's
  // pipeline.default_process_id. Guarding the body key with this flag makes
  // an unresolved default
  // fall back to the endpoint's "key omitted → apply workspace default"
  // branch, which is what the user actually expects.
  afterImportConfigLoaded: false,
  // True when updateAdvancedImportOptions() has visually reset the select
  // to __none__ solely because the workspace's stored default is an
  // advanced-only strategy (full / cull_ready) and advanced mode is off.
  // In that state the __none__ display is a UI artifact, not a user
  // choice, so startImport() must omit the after_import key and let the
  // server apply the workspace default rather than posting an explicit
  // null (which would run import-only). Cleared as soon as the user
  // actively changes the select.
  afterImportHidingDefault: false,
  // True once the user actively picks something in the After Import
  // dropdown. Until then the visible selection is whatever
  // initImportPage() prefilled from the CURRENTLY-active workspace's
  // default — which is the wrong basis for a new-workspace import, where
  // the server should apply the new workspace's (or global) default
  // instead. startImport() omits the after_import key for new-workspace
  // imports that this flag hasn't been set on, so the resolution happens
  // server-side after the workspace switch. An explicit user pick
  // (including "None — import only") flips this flag and gets forwarded
  // verbatim.
  afterImportUserTouched: false,
  // The unscoped global pipeline.default_process_id from /api/config, captured
  // during initImportPage. A brand-new workspace has no config_overrides yet,
  // so this is the strategy the server will apply when the new-workspace
  // import path omits `after_import`. It fills the honest "New
  // workspace default: X" placeholder so the visible dropdown selection
  // isn't misled by whatever was prefilled from the currently-active
  // workspace's (possibly-overridden) default.
  globalDefaultProcessId: null,
  // The effective pipeline.default_process_id for the CURRENTLY-active
  // workspace (global config merged with the workspace's overrides). Used
  // so updateAdvancedImportOptions() can re-derive the visible dropdown
  // selection when the user toggles "New workspace" off without touching
  // the dropdown — the underlying target reverts to the current workspace's
  // default rather than sticking on whatever placeholder was showing.
  workspaceDefaultProcessId: null,
};
