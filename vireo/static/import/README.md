# Import page JavaScript

`vireo/templates/import.html` (the Import page at `/import`) is a **module
page** (`frontend-module-pages.json`): its scripts are ES modules, not classic
scripts sharing page globals. After the shared navbar scripts and the classic
`vireo-rsync-help.js`, `vireo-folder-browser.js` and `import-recovery.js`, the
template loads one entry module:

```html
<script type="module" src="/static/import/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings and exports what they use. No bundler
is involved. `vireo/static/misses/README.md` describes the module-page shape in
general; this file covers what is specific to Import.

The shared `/static/import-recovery.js` helper also serves the Jobs page. It
recognizes failures before copying begins so the result shows the error and
offers "Retry import", including for disk-space failures saved by older releases.
Before any local files have landed, "Retry directly to NAS" preserves the
selection and destination while bypassing temporary originals storage; the
selected process then runs on the archive copy.
The direct option stays hidden until the server confirms current recovery
eligibility, refreshes when the tab regains focus, and is checked again on click.

| File | Responsibility |
| --- | --- |
| `state.js` | The `state` object the modules share: sources and their scan counts, the preview lifecycle and its request sequence, the file selection, readiness, remote targets, the after-import defaults, and the job |
| `shared.js` | The boundary with shared code: `formatBytes`, `preferredScrollBehavior`, `confirmInPage`, `rsyncInstallHint`, the folder browser and native picker (`createFolderBrowser`, `hasPickDirectory`, `pickDirectory`, `isTauri`), and the `import-recovery.js` helpers |
| `readiness.js` | Metadata-tool readiness, installation, and repair |
| `form.js` | Import mode, file types, tags, validation, and the Start button gate |
| `destinations.js` | Archive targets, folder templates, recent paths, and destination preview |
| `sources.js` | Source folders, streamed scan counts, and stalled-scan progress |
| `folder-browser.js` | Native folder pickers and the page's shared folder-browser instance |
| `after-import.js` | Process defaults and classifier names, local processing, and archive transfer options |
| `staging.js` | Old staging folders: the byte-for-byte comparison with the archive, the cleanup job and its question, and paused-job polling |
| `preview.js` | Preview scheduling, cancellation, signatures, and duplicate checks |
| `preview-grid.js` | Cards, duplicate visibility, capture-day groups, and thumbnails |
| `selection.js` | Individual, range, folder, and select-all file selection |
| `jobs.js` | Import submission, progress, completion, and failed-file retries |
| `results.js` | Result presentation and the card-cleanup handoff |
| `parts.js` | An import that does not fit on this computer: the question before it runs in parts, each part's outcome, and importing the photos left |
| `new-images.js` | Captured new-image lists and their import deep links |
| `locations.js` | GPS location suggestions and the choices sent as `location_choices` |
| `clock-check.js` | The camera-clock warning from the duplicate-check stream's `clock_problems` frame |
| `loading.js` | Initial configuration, form wiring, library defaults, and deep links |
| `boot.js` | The entry module: the `data-import-on` handler table, folder-browser construction, return/mode listeners, and page startup |

## State

State more than one file reads or writes lives on the exported `state` object
in `state.js`; a module cannot reassign another module's `let`, so files write
its fields (`state.sources = [path]`). `state.js` documents each field,
including the four preview states `updateStartGate()` tells apart and the
after-import flags that decide whether a request sends `after_import`.

State one file owns stays a private variable of that file: the location
suggestions and choices (`importLocations` in `locations.js`), the
remote-target request sequence and the "destination edited" flag
(`destinations.js`), the throttled target refresh and the classifier warning
(`after-import.js`), the NAS-unchecked flag (`preview.js`), the staging outcome
note (`staging.js`), and the folder-browser instance (`folder-browser.js`).
Nothing the page declares is a global.

## The shared-code boundary

Page files import shared code from `shared.js` and never reach for a global
(ESLint's `no-undef` fails on a bare `formatBytes`). Its forwarders look the
global up at call time, so one replaced at runtime (a test's
`window.pickDirectory`) is the one called. `formatBytes` comes from
`vireo-utils.js`, which `_navbar.html` loads first, and is bound once. The
native picker exists only in the desktop shell, so `hasPickDirectory()` and
`isTauri()` keep the `typeof` guards.

The page's requests are plain `fetch()` and `EventSource` calls, looked up at
call time, not the navbar's `safeFetch`.

Nothing in the navbar or the lightbox calls into Import, so the page registers
no page hooks (`pageHooks` is empty) and `shared.js` has no
`registerPageHooks()` forwarder. The page writes no `window` globals, so
`sharedWrites` is empty too.

## Controls and rendered markup

The template has no inline handlers. A control names its handler in
`data-import-on="event:name"`, and `boot.js` binds each from its
`IMPORT_HANDLERS` table; an unknown name throws. Most entries call the page
function of the same name with no arguments. Four differ:

- `sourceInputKeydown` adds the typed folder on Enter and prevents the key's
  default action.
- `fileTypePresetChange` runs `updateFileTypeControls()` and then
  `refreshSourceCounts()`.
- `handleImportTagKeydown` passes the keyboard event.
- `retryFailedImport` reads `data-import-retry`: the "Retry directly to NAS"
  button carries `data-import-retry="direct"` and calls
  `retryFailedImport(true)`; "Retry failed files" calls it with no argument.

Markup the modules build is DOM nodes, not HTML strings, and each node binds
its own listener with `addEventListener`: source rows, tag chips, staging
buttons, preview cards, location rows, the "Use … over SSH" button. A source
row's button has one listener: it removes the folder, or, for a captured
new-images list, leaves the folder out of the import or puts it back
(`configureNewImagesFolderRow()`).

## Load order

Module scripts are deferred: `boot.js` runs after the document is parsed and
before `DOMContentLoaded`, so every element the page looks up exists. The
browser evaluates the imported modules first, dependencies before dependents.
They only declare functions and initialize passive state, so the import cycles
between them (`form.js` ↔ `preview.js` ↔ `destinations.js` ↔
`after-import.js`, ...) are safe: no module calls an import while it is being
evaluated.

Boot then runs in this order:

1. It binds the `data-import-on` controls. This comes first so a control's own
   handler runs before the listeners `initImportPage()` adds to the same
   control (`wireDestStructureInvalidation()`, `wireImportSelectAll()`).
2. `createImportFolderBrowser()` builds the folder browser.
3. `bindAfterImportEvents()` and `bindImportRecoveryRefresh()` register the
   return-to-tab, mode and recovery listeners.
4. `initImportPage()` starts page initialization.

A new file is loaded by importing it from the file that uses it; a file
nothing imports never runs (`test_module_pages.py` fails on one).

## Tests

Browser tests cannot read `sources` or call `previewImport()` as globals.
`tests/e2e/test_import_page.py` installs
`install_page_module_exposure(page, "import", "importState")`
(`tests/e2e/module_pages.py`), which after every navigation publishes the
page's modules to the test as `pageModules.<file>` (camel-cased:
`pageModules.previewGrid`) and its state as `importState`. A test cannot
replace a module export, so tests that must keep the debounced preview from
running drop the page's 350 ms timers (`_suppress_auto_preview()`), and tests
that must keep a job stream silent replace `window.EventSource`.
`tests/e2e/test_import_controls.py` drives the template's controls with real
events.

Node tests (`tests/frontend/import-location-choices.test.cjs`,
`import-clock-stream.test.mjs`) run a module as a script through
`tests/frontend/module-source.mjs`, which drops its `import`s and `export`s,
and supply the imported names, `state` among them, as context globals.

## Guards

Keep the lifecycle boundaries intact when changing this code:

- Recovery checks send every selected source root with the destination to
  `/api/import/check-duplicates`, including when duplicate skipping is off.
  This lets the shared import collision policy verify off-card symlinks and
  reject links into any selected source. Older clients without roots retain
  conservative recovery checks. Destination listings retain occupied names,
  are read once per planned folder, and yield during long scans so closing a
  preview stops further work.
- `preview.js` owns request generations and cancellation
  (`state.importPreviewSeq`, `state.importPreviewAbort`). Source counts,
  destination previews, duplicate results, the `clock_problems` frame and
  thumbnails must reject stale work when the form or source list changes.
- `selection.js` tracks deliberate exclusions separately from duplicate
  eligibility. `updateStartGate()` in `form.js` combines preview, readiness,
  snapshot, and submission state so Start cannot import an unintended list.
  `state.importStartPending` closes Start between the job POST and its answer,
  so one click starts one import.
- `after-import.js` distinguishes library defaults from explicit choices
  and coordinates target refreshes with `destinations.js`. Preserve its
  response sequencing and selection checks.
- `locations.js` reads suggestions only for a settled preview, keyed by its
  signature, and `updateStartGate()` refreshes it and holds Start while GPS
  is read, so the import applies exactly the choices on screen. Choices are
  keyed by GPS cell, not path: after cataloging, each new photo takes the
  choice for its own cell. A group Google names only by county or broader
  lists `nearby_places`; clicking one records it as the row's `pick`, which
  sends that Google place only while the box still holds its name. The
  server splits such spots into outings and offers only places whose pin
  reaches every photo, so a pick, like any choice, covers the whole group.
- An import with local processing sends `split_to_fit`, so the server divides
  one that does not fit. Splitting frees space only by sending photos to the
  NAS. When “Keep photos local” is on, the server refuses with
  `split_needs_transfer`, and `launchImport()` turns the box off only after the
  user agrees in `agreeToParts()`.
- `loading.js` binds invalidation and selection handlers before its first
  await. Remote targets and metadata readiness start independently; slow
  readiness must not block the rest of the form or snapshot deep links.
