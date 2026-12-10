// Page state the Settings page's modules share: the autosave bookkeeping, the
// changed-field baselines, the editor and remote-target lists, and the
// schema-driven settings. A module cannot reassign another module's `let`, so
// files write these fields. State one file owns alone (the NAS wizard, the
// quick-filter editor, the catalog backup list, the model table) stays private
// to that file.
// ES module.

/** @type {SettingsState} */
export const state = {
  // ---------- Autosave status ----------
  // The curated forms on this page (global config and workspace overrides)
  // autosave on every change. Each save path reports its lifecycle here so
  // the pill at the top-right answers "did my edit persist?" honestly:
  //   pending  — a debounced write is queued but not yet sent
  //   inflight — the POST is on the wire
  //   ok       — the server accepted it
  //   error    — the server rejected it or the network failed
  // Paths are tracked separately so a failed config save is not masked by a
  // later successful workspace-override save (they persist to different
  // places; only a retry of the SAME path clears its failure).
  //
  // Every save carries a monotonically increasing generation token so that
  // the completion of an OLDER request cannot clear pending/inflight state
  // belonging to a NEWER edit. Without this, editing a second field while a
  // POST for the first is in flight would show "Saved" as soon as the first
  // completes — during the second edit's debounce window or even while its
  // request was already running.
  saveStatus: { pending: {}, inflight: {}, lastResult: {}, lastSavedAt: null },
  // The debounce timer of the global form's next save (saveConfig).
  saveTimer: null,
  // True while a settings import replaces the global config: saveConfig()
  // holds edits back and _saveConfigNow() refuses to post.
  autosaveSuspended: false,
  // An edit was made while autosave was suspended; it is saved if the import
  // does not go through.
  editedWhileSuspended: false,

  // The stored values each curated form was loaded with, flattened, per scope
  // ('config' and 'workspace'); null while a scope's load has not succeeded.
  // A save posts only the fields that differ from it.
  baseline: {config: null, workspace: null},
  // The keys whose last save failed, per scope; a retry posts them again even
  // when the form matches the baseline.
  failures: {},
  // The active workspace's name, for messages and override links.
  workspaceName: 'Workspace',

  // Source of truth for the external-editor list. Populated by loadConfig()
  // and read back on save through collectExternalEditors().
  editors: [],
  // Source of truth for the remote-target (SSH) editor. Populated by
  // loadConfig() and read back on save through collectRemoteTargets().
  remoteTargets: [],

  // The schema-driven settings: the schema, its category order, the default,
  // global and workspace value layers, and a counter that curated saves bump
  // so an Advanced read in flight across one is fetched again.
  allSettings: { schema: null, categories: null, values: null, curatedRevision: 0 },
};
