# Settings page JavaScript

`vireo/templates/settings.html` (the Settings page at `/settings`) is a **module
page** (`frontend-module-pages.json`): its scripts are ES modules, not classic
scripts sharing page globals. After the shared navbar scripts and the classic
`vireo-search.js`, `vireo-folder-browser.js`, `vireo-rsync-help.js` and
`vireo-filter.js`, the template loads one entry module:

```html
<script type="module" src="/static/settings/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings and exports what they use. No bundler
is involved. `vireo/static/misses/README.md` describes the module-page shape in
general; this file covers what is specific to Settings.

| File | Responsibility |
| --- | --- |
| `state.js` | The `state` object the modules share: the autosave status, the debounce timer and import suspension of the global form, the changed-field baselines and failed keys per scope, the library name, the external-editor and remote-target lists, and the schema-driven settings |
| `shared.js` | The boundary with shared code: `safeFetch`, `safeEventSource`, `showToast`, the in-page dialogs, `escapeHtml`, `escapeAttr`, `formatBytes`, the theme, clock and navigation setters, the filter bar, the folder browser, the rsync install hints, the desktop file pickers, and `registerPageHooks()` |
| `page.js` | Category routing, cross-category search, library override links, and theme selection |
| `autosave.js` | Per-scope load state, changed-field baselines, serialized writes, failure links, and retries |
| `workspace.js` | Library overrides and their debounced saves |
| `external-editors.js` | External-editor list and form serialization |
| `quick-filters.js` | Filter-shortcut editing, validation, and serialization |
| `remote-targets.js` | Remote destination editor, folder browser, and connection checks |
| `nas-setup.js` | Network-attached storage setup wizard |
| `google-photos.js` | Google Photos sign-in, account status, and automatic upload rules |
| `config.js` | Curated form loading/saving, secret-field tracking, and pipeline defaults |
| `uninstall.js` | Desktop cleanup preview, storage selection and quit confirmation |
| `system-tools.js` | System information, platform support, metadata tools, raw rendering tools, and the MCP connection snippets |
| `models.js` | Model downloads, verification, selection, and removal |
| `labels.js` | Species lists, taxonomy, place search, and embedding precomputation |
| `maintenance.js` | Cache management, scan roots, and keyword cleanup |
| `catalog-backups.js` | Catalog backup list, Back up now, and preparing or cancelling a restore |
| `desktop.js` | Desktop update channel and native file pickers |
| `all-settings.js` | Schema-driven settings, scope selection, resets, and settings import |
| `events.js` | The delegated listeners for markup the page renders after load |
| `boot.js` | The entry module: the page hook, the `data-settings-on` handler table, the initial requests, one-time setup, and the storage-wizard deep link |

## State

State more than one file reads or writes lives on the exported `state` object
in `state.js`; a module cannot reassign another module's `let`, so files write
its fields (`state.autosaveSuspended = true`). State one file owns stays a
private variable of that file: the wizard (`nas-setup.js`), the quick-filter
rows and field specs (`quick-filters.js`), the backup list and its watched job
(`catalog-backups.js`), the selected place (`labels.js`), the model table
(`models.js`), the saved credentials (`config.js`), the override timer and its
loaded flag (`workspace.js`), the Advanced scope, row statuses and save
generations (`all-settings.js`), and the save chains and generation counter
(`autosave.js`). The shared folder browser manages the active destination
input for remote targets, backups and custom models.

## The shared-code boundary

Page files import shared code from `shared.js` and never reach for a global
(ESLint's `no-undef` fails on a bare `safeFetch`). Its forwarders look the
global up at call time, so one replaced at runtime (a test stubbing
`window.isVireoDesktop` or `window.pickDirectory`) is the one called. `escapeHtml`,
`escapeAttr`, `formatBytes` and `VireoPipelineConfig` come from
`vireo-utils.js`, which `_navbar.html` loads first, and are bound once.
`showToast`, `invalidateEditorsCache`, `checkPendingSync` and `isTauri` are
guarded: called where the navbar or the desktop shell has not published them,
they do nothing (`isTauri` answers false).

The other direction: shared code calls the page through two page hooks that
`boot.js` registers with `registerPageHooks()`, the page's `pageHooks`
entries. The native menu's Verify Models command calls `verifyAllModels`. The
desktop app's Find (`vireo-page-find.js`, from Cmd/Ctrl+F or Edit > Find)
calls `openSettingsFind`, which focuses the Settings search instead of opening
the find panel. The page writes no `window` globals, so `sharedWrites` is
empty.

## Controls and rendered markup

The template has no inline handlers. A control names its handlers in
`data-settings-on="event:name"` (several, space-separated:
`data-settings-on="input:showPercent input:saveConfig"`), and `boot.js` binds
each from its `SETTINGS_HANDLERS` table in the order listed; an unknown name
throws. A handler that takes an argument reads it from the control's
`data-settings-arg`: the id of the label a slider's readout writes to
(`showPercent`, `showHundredths`, `showThousandths`, `showPixels`,
`showSeconds`, `showValue`), the setting key of an override checkbox
(`toggleWsOverride`), the id of the snippet to copy (`copyMcpSnippet`), the id
of the hidden file input a button opens (`openFilePicker`), or the scope of an
Advanced tab (`setSettingsScope`). A slider's readout and its save are separate
listeners, readout first.

Markup the page renders as HTML strings names its action in a data attribute,
and `events.js` handles it with one listener per container, so a re-render
needs no rebinding:

| Container | Attribute | Action |
| --- | --- | --- |
| `#themePicker` | `data-theme-id` | Switch the theme. The picker redraws on the navbar's `themechange` event, which the navbar's ? menu also fires |
| `#cfgCardFieldsContainer` | a checkbox's `change` | Save the global form |
| `#scanRootsContent` | `data-scan-root-index` | Remove that saved scan folder |
| `#pipelineModelsContainer` | `data-pipeline-model-action`, `data-model-id`, `data-model-name` | Download or delete a processing model |
| `#modelsContent` | `data-model-action`, `data-model-id` | Download, verify, activate, or remove a species model |
| `#labelsContent` | `.label-active-cb`, `data-label-action` | Save the active species lists, or delete one |
| `#placeDropdown` | `data-place-id`, `data-place-name` | Highlight the row under the pointer; select the clicked place |
| `#taxonomyContent` | `data-taxonomy-action` | Download the taxonomy |
| `#allSettingsCategories` | `data-input-key`, `data-list-key`, `data-setting-reset` | Save or reset an Advanced row |

A typed Advanced field (number, secret, text) carries `data-dirty` while it
holds unsaved typing: `input` sets it, and `change` or `focusout` clears it.
`rerenderSettingRow()` leaves a row alone while its focused field is dirty, so
a save that lands late does not replace what the user is typing.

Markup the modules build as DOM nodes (external-editor and remote-target cards,
quick-filter rows, the wizard's steps, backup rows, failure links, the reload
and retry buttons) binds its own listeners with `addEventListener`.
`quick-filters.js` binds its field and operator selects with named functions,
so binding the same select again adds no second listener.

## Load order

Module scripts are deferred: `boot.js` runs after the document is parsed and
before `DOMContentLoaded`, so every element the page looks up exists. The
browser evaluates the imported modules first, dependencies before dependents.
They only declare functions and initialize passive state, so the import cycles
between them (`config.js` ↔ `autosave.js` ↔ `all-settings.js`, ...) are safe:
no module calls an import while it is being evaluated. One initializer reads
another module at evaluation: `_nwInputCss` in `nas-setup.js` is built from
`_rtInputCss` in `remote-targets.js`. Only `boot.js` imports `nas-setup.js`,
so `remote-targets.js` has finished evaluating by then; keep `nas-setup.js`
out of the import cycles.

Boot then registers the page hook, binds the `data-settings-on` controls and
the delegated listeners, clears both baselines, and starts the page's requests
in this order: models, taxonomy, system information, the MCP snippets, the
global form, the library overrides, the saved scan folders, the version, the
theme picker, the Advanced rows, the computation cache, the catalog backups and
the location-write status. It then sets up the settings search and the folder
browser, opens the wizard for a `#nas-setup` link, loads the species lists, the
taxon groups and the observation filters, and sets up the native file pickers.

A new file is loaded by importing it from the file that uses it; a file
nothing imports never runs (`test_module_pages.py` fails on one).

`maintenance.js` holds readers for cache panels that are on the Storage page,
not in `settings.html`. `loadPreviewCacheStatus()` (called after a global save)
and `loadEmbeddingMatrix()` (called after a species-list fetch or an embedding
precompute) return as soon as they find their element missing.
`loadDetectionCacheStats()`, `loadEmbeddingCache()`, `clearPreviewCache()` and
`clearEmbeddingCache()` are exported and have no caller on this page.

## Tests

Browser tests cannot read `state.remoteTargets` or call `renderRemoteTargets()`
as globals. They import the modules they need with
`import_page_modules(page, "settings", ["state", "remote-targets"])`
(`tests/e2e/module_pages.py`), which publishes them to the test as
`pageModules.<file>` (`pageModules.state.state` is the state object,
`pageModules['nas-setup'].nwSave()` the wizard's save).
Tests wait for `data-settings-ready="true"` on `<body>` before touching a
field; `autosave.js` sets it once the global form and the library overrides
have both loaded or failed. `tests/e2e/test_settings_bindings.py` drives the template controls and the
delegated listeners with real events. Node tests run a module as a script
through `tests/frontend/module-source.mjs`, which drops its `import`s and
`export`s, and supply the imported names in the script's context.

## Guards

Autosave is shared across both settings forms and library overrides. Keep
these intact when changing those flows:

- Every save carries a generation (`_nextSaveGen()` in `autosave.js`). The
  completion of an older request must not clear the pending or in-flight state
  of a newer edit, so the pill never reads "Saved" while a later edit is
  unsaved.
- Writes to one path are serialized through `_serializedSave()`: a second POST
  for `/api/config` waits for the first, so an older form snapshot cannot land
  after a newer one.
- A save posts only the fields that differ from `state.baseline[scope]`, plus
  the keys in `state.failures[scope]`. A scope whose load failed has a null
  baseline and refuses to save until it is reloaded.
- Settings import in `all-settings.js` sets `state.autosaveSuspended`, waits
  for pending writes, and refreshes the curated form through `loadConfig()`
  before re-enabling autosave. `saveConfig()` records an edit made meanwhile in
  `state.editedWhileSuspended`, and `_saveConfigNow()` refuses to post.
- The wizard's Save calls `_saveConfigNow()` and awaits it, keeping the dialog
  open until the write lands, and takes the new target back out of
  `state.remoteTargets` when the write fails.
- A curated save bumps `state.allSettings.curatedRevision`, so an Advanced read
  that was in flight across it is fetched again.
