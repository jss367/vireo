# Process page JavaScript

`vireo/templates/pipeline.html` (the Process page at `/pipeline`) is a **module
page** (`frontend-module-pages.json`): its scripts are ES modules, not classic
scripts sharing page globals. After the shared navbar scripts and
`pipeline-messages.js`, the template loads one entry module:

```html
<script type="module" src="/static/pipeline/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings and exports what they use. No bundler
is involved. `vireo/static/misses/README.md` describes the module-page shape in
general; this file covers what is specific to Process.

| File | Responsibility |
| --- | --- |
| `state.js` | The `state` object the modules share: the source mode and deep-link prefill, the collection preview and its selection, the run this tab started, the run plan with its request sequence, and the live stage overrides |
| `shared.js` | The boundary with shared code: `safeFetch` (typed per endpoint), `safeEventSource`, `showToast`, `escapeHtml`, `formatBytes`, `preferredScrollBehavior`, `splitPipelineMessages`, and `registerPageHooks()` |
| `page-init.js` | `/api/pipeline/page-init`, `state.pageInitPending`, and the classify and dashboard-action deep links |
| `legacy-detections.js` | Upgrade nudge, affected-folder list, and queued Reclassify using the selected models and species lists |
| `sources.js` | Source mode, the collection picker, the folder scope list, and the source summary |
| `processes.js` | Connects the shared process editor to the page and its plan |
| `preview.js` | Collection preview: fetching, rendering, thumbnails, and per-file selection |
| `start-gate.js` | The Start button gate and stage toggles |
| `slots.js` | Pipeline slot polling, the queued/running status line, and the link to the run this tab started |
| `run.js` | Starting and stopping a pipeline run, and the Start button's click |
| `progress.js` | Stage-to-card maps and live stage progress, ETA, notes, and errors |
| `completion.js` | Terminal results: step outcomes, failure errors, and the completion handoff |
| `models.js` | Loads classifier models and connects the shared model picker to the plan |
| `labels-modal.js` | The species-label download modal: place search, filters, and fetch |
| `readiness.js` | Classification readiness and the exiftool install |
| `steps.js` | Standalone Classify and Extract step runs; no control on the page starts them |
| `extract-config.js` | Extract model config, SAM2 variant warnings, readiness, and mask coverage |
| `plan.js` | Card toggles, the run plan, status pills, and card states |
| `subject-counts.js` | The "Library subject evidence" disclosure, its counts request and the filtered Library handoff for mismatched masks or scores |
| `events.js` | The delegated click listener for the readiness panel's rendered Install button |
| `boot.js` | The entry module: the page hook, the `data-process-on` handler table, the load handlers, and starting the slot poller |

## State

State more than one file reads or writes lives on the exported `state` object
in `state.js`; a module cannot reassign another module's `let`, so files write
its fields (`state.sourceMode = mode`). State one file owns stays a private
variable of that file: the saved-process editor and its dialog
(`../process-settings/fields.js`), the preview's abort controller and thumbnail scheduler
(`preview.js`), the job id of the run in flight (`run.js`), the saved Extract
config (`extract-config.js`), the slot poller (`slots.js`), the labels modal
(`labels-modal.js`), the readiness sequence (`readiness.js`), the legacy
folders (`legacy-detections.js`) and the subject-counts sequence
(`subject-counts.js`). Nothing the page declares is a global.

## The shared-code boundary

Page files import shared code from `shared.js` and never reach for a global
(ESLint's `no-undef` fails on a bare `safeFetch`). Its forwarders look the
global up at call time, so one replaced at runtime (a test stubbing
`window.safeFetch`) is the one called. `escapeHtml` and `formatBytes` come from
`vireo-utils.js`, which `_navbar.html` loads first, and are bound once.
`splitPipelineMessages` comes from the classic `pipeline-messages.js`, which
the template loads before the entry module.

The other direction: the native menu's Run Pipeline command calls the page.
`boot.js` registers `startPipeline` through `registerPageHooks()`, and it is
the page's one `pageHooks` entry. The page writes no `window` globals, so
`sharedWrites` is empty.

## Controls and rendered markup

The template has no inline handlers. A control names its handlers in
`data-process-on="event:name"` (several, space-separated:
`data-process-on="change:stageToggle click:stopPropagation"`), and `boot.js`
binds each from its `PROCESS_HANDLERS` table; an unknown name throws. Handlers
that need an argument read it from the control: `data-card` on a card header,
`data-source-mode` on a source option, `data-stage` on a stage's enable
checkbox.

The Start button has one handler, `onStartButtonClick()` in `run.js`. While
this tab's run is live (`state.pipelineRunning`, from `preparePipelineRun()`
until `startPipeline()`'s `finally` block) the button reads "Stop Process".
A click stops that run. When idle, a click starts one.

Markup the modules build as DOM nodes (folder, model and label checkboxes,
preview thumbnails, place options, Set active buttons) binds its own listeners
with `addEventListener`. The readiness panel is built as an HTML string, so its
Install button carries `data-process-install-exiftool` and `events.js` handles
it with one listener on the panel.

## Load order

Module scripts are deferred: `boot.js` runs after the document is parsed and
before `DOMContentLoaded`, so every element the page looks up exists. The
browser evaluates the imported modules first, dependencies before dependents.
They only declare functions and initialize passive state, so the import cycles
between them (`plan.js` ↔ `start-gate.js` ↔ `sources.js` ↔ `preview.js`, ...)
are safe: no module calls an import while it is being evaluated. Three
initializers run at evaluation and each depends only on its own file:
`_savedModelConfig` reads the model selects in `extract-config.js`, and
`_cardToStages` (`progress.js`) and `_STAGE_ENABLE_BY_SUFFIX` (`plan.js`) are
built from the tables declared just above them.

Boot then registers the page hook, binds the `data-process-on` controls and the
readiness panel's listener, queues the `DOMContentLoaded` handlers in this
order (page-init, legacy detections, the first plan render, the advanced
options, saved processes), and starts the slot poller and the subject-counts
listener. The slot poller follows tab visibility: it starts when the page is
visible, stops when the tab is hidden, and starts again when it is shown.

A new file is loaded by importing it from the file that uses it; a file
nothing imports never runs (`test_module_pages.py` fails on one). `steps.js`
has no caller, so `boot.js` imports it for its side effect of being loaded.

## Tests

Browser tests cannot read `_pipelinePlan` or call `refreshPipelineUI()` as
globals. `tests/e2e/test_pipeline.py` installs
`install_page_module_exposure(page, "pipeline", "processState")`
(`tests/e2e/module_pages.py`), which after every navigation publishes the
page's modules to the test as `pageModules.<file>` (camel-cased) and its state
as `processState`. Node tests run a module as a script through
`tests/frontend/module-source.mjs`, which drops its `import`s and `export`s.

## Guards

Keep these request-ordering rules intact when changing this code:

- `refreshPipelinePlan()` in `plan.js` owns `state.planFetchSeq`. A plan
  response for an older sequence must be dropped, and anything that changes the
  selection (`preview.js` included) bumps the sequence.
  `state.planRefreshPending` keeps Start disabled while a refresh is debounced
  or in flight, so a fast click can't start a classify run the plan would
  block.
- `fetchFolderPreview()` aborts the previous preview request through
  `_previewAbort`.
- `updateReadiness()` (`readinessRequestSequence`), the label place search
  (`pipelineLabelsSearchRequestId`) and the subject counts
  (`subjectCountsRequest`) drop responses that a newer request superseded.
- `refreshSlotInfo()` shows a tracked run's status only if the tracked job is
  still the one it asked about.
- Tests wait on `processState.pageInitPending` before touching stage toggles,
  because the page-init handler overwrites some of them.

## Shared process editor

The Process page and Library use the same saved process picker, dialogs,
stage dependencies, classifier models, species lists and run settings.
`../process-settings/fields.js` exposes those controls through `processEditor`.
Its `runSettings()` is the source of stage options for both planning and
launching. Each host supplies its own photo scope and confirmation flow.
Saved processes store the stage choices and classifiers. Species lists,
reclassification, taxonomy downloads and RAW exposure analysis apply to
the current run. Extraction defaults apply to the whole catalog.
