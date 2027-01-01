# Rapid Review page JavaScript

`vireo/templates/pipeline_rapid_review.html` (Rapid Review, at
`/pipeline/rapid-review`) is a **module page** (`frontend-module-pages.json`):
its scripts are ES modules, not classic scripts sharing page globals. The
template loads one entry module after the shared navbar scripts:

```html
<script type="module" src="/static/pipeline-rapid-review/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports page code from its siblings (`import { rapid } from './state.js'`)
and exports what they use. See `vireo/static/misses/README.md` for the module
page rules.

This is not Pipeline Review. `pipeline_review.html` (`/pipeline/review`) has
its own scripts in `vireo/static/pipeline-review/`; Rapid Review is the
one-burst-at-a-time view that `openClassic()` hands back to it.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state: the `rapid` object (results, photo map, sessions, the open burst's staged decisions, zoom, `openToken`, the queue) and `QUEUE_FILTERS` |
| `shared.js` | The boundary with shared code: the navbar, Keymap and `vireo-utils.js` globals the page uses, the shortcut labels, and `registerPageHooks()` |
| `shortcuts.js` | `RAPID_SCOPE`, the shared photo bindings and staged decision shortcuts (`loadRapidShortcuts`), and the buttons' key caps |
| `photo-urls.js` | Preview and original URLs, and `burstIds()` |
| `species-list.js` | The species field's list encoding (`parseSpeciesList`, `joinSpecies`, `speciesKey`), override vs encounter precedence, and `locateBurstByPhotoIds()` |
| `sessions.js` | `buildSessions()` from the results, `sessionKey()`, and the per-photo flag and species readers |
| `queue-filters.js` | The queue predicates (`needsSpecies`, `cullingState`, `unreviewed`, `reviewPicks`, `hasMixedSpecies`), `sessionReasonChips()`, `rebuildFilteredSessions()` |
| `queue.js` | Session lookup by key and raw index, the `?enc=&burst=` deep link, `hasStagedChanges()`, the queue controls, the staged-decisions prompt (`bindQueuePromptChoices`), `changeQueue()` |
| `loading.js` | The undo/redo hooks (`registerRapidHistoryHooks`), `initRapidReview()`, `showEmptyQueue()`, `openSession()`, `retryRapidReview()` |
| `render.js` | The burst sidebar, `renderAll()`, the current photo, and review progress |
| `comparison.js` | The Rapid Review adapter for `../burst-review/previews.js`, which draws the preview tiles, eye crops, panning and inspector outline |
| `workspace.css` | Layout of the queue, comparison area, inspector, and footer |
| `events.js` | Delegated clicks on burst rows and Retry |
| `zoom.js` | 1:1 zoom: layout, toggle, and pointer drag panning of the stage |
| `decisions.js` | `currentPhoto()`, zones, pick/reject/review, clear, undo, `advanceToNext()`, `selectPhoto()` |
| `species-keywords.js` | The seeded per-frame keyword snapshot and its debounced refetch as the species field changes |
| `apply-diff.js` | `rapidComputeApplyDiff()`, the Apply / Apply & Next labels and titles, `renderApplyState()` |
| `apply.js` | `applyCurrent()`: the flags-only `/group/apply` request, the `/api/encounters/species` requests, the cache save, and the next burst; `openClassic()` |
| `boot.js` | The entry module: the Keymap scope, the `data-rapid-on` handler table, the listener and hook bindings, the shortcut and results fetches, and the stage's pointer listeners |

## State

Page state lives in one exported object, `rapid` in `state.js`. An ES module
cannot reassign another module's binding, so files write its fields
(`rapid.seeded = true`) and never rebind it. `species-keywords.js` keeps its
refetch timer and token private. Nothing the page declares is a global.

## The shared-code boundary

Page files never reach for a navbar or `vireo-utils.js` global directly
(ESLint's `no-undef` fails on a bare `showToast`); they import it from
`shared.js`, which is the one list of what the page uses from shared code:
`safeFetch` (typed per endpoint), `showToast`, `escapeHtml` / `escapeAttr`,
`thumbnailUrl`, `renderHistoryControls`, `formatShortcut`, and the Keymap calls
(`setKeymapScope`, `registerScopedShortcut`, `pushEsc`, `popEsc`). The
forwarders look the global up at call time, so a function a test replaces is
still the one called.

`loadShortcutLabels()` imports `../shortcuts/labels.js`, the shortcut editor's
definitions the navbar also loads, so the scoped shortcuts inherit the shared
photo bindings from one place.

The page writes one `window` value, from `shared.js`:
`publishKeyboardShortcuts()` merges the configured shortcuts into the navbar's
`_vireoShortcuts` (its `?` sheet and hotkeys read them). It is the page's only
`sharedWrites` entry in `frontend-module-pages.json`.

The navbar asks Rapid Review to handle navigation, lightbox actions and history changes.
`registerRapidHistoryHooks()` hands them to `registerPageHooks()` in
`shared.js`, which registers them with `Vireo.registerPageHooks`
(`vireo-page-hooks.js`):

- `navigateFromPage` protects staged decisions on tab shortcuts, command palette and desktop navigation.
- `localHistoryStatus` and `changeLocalHistory` keep undo inside the queue.
  Leave the queue to undo a saved catalog edit.
- `beforeHistoryChange`: refuses undo/redo while loading, applying, staged or
  prompting
- `afterHistoryChange`: `refreshRapidReviewFromServer()`

These names are the page's `pageHooks` in `frontend-module-pages.json`, which
`vireo/tests/test_module_pages.py` checks against the registration.

## Load order and events

Module scripts are deferred: `boot.js` runs after the document is parsed and
before `DOMContentLoaded`, so the queue prompt and every other element it
looks up exist. The imported modules only declare functions and initialize
passive state, so the import cycles between them (render, decisions, zoom,
queue, loading, apply) are safe. Boot then, in order:

1. sets the Keymap scope to `RAPID_SCOPE`,
2. binds the template's controls. A control names its handler in
   `data-rapid-on="event:name"`, and `bindRapidMarkup()` looks the name up in
   `RAPID_HANDLERS`; an unknown name throws,
3. binds the delegated listeners for rendered markup (`events.js`) and the
   queue prompt's choices,
4. registers the history hooks,
5. loads the shortcuts and then the results (`initRapidReview` runs even when
   the shortcuts fail to load), and binds the stage's pointer listeners.

`events.js` delegates queue and Retry clicks to the burst list and subtitle.
The page's `shared.js` re-exports the shared burst modules used by Process
Review and Rapid Review. The comparison toolbar, filmstrip, and tile markup
keep a stable frame order. Votes on tiles stay on the clicked frame. Decision
keys advance to the next unmarked frame in the current comparison. Compare
picks freezes the visible subset while Apply still covers the full burst.

## Tests

Browser tests cannot read `rapid` or call `applyCurrent()` as globals.
`tests/e2e/module_pages.py`'s `import_page_modules()` imports the page's
modules from the test (`import()` returns the instances the page loaded), and
the tests read `pageModules.state.rapid` and call
`pageModules.<file>.<export>`.

`tests/frontend/rapid-review-bursts.test.mjs` runs the modules as scripts in a
`node:vm` context (`tests/frontend/module-source.mjs` strips `import` and
`export`), which is why `rapid` is declared with `var`: a stripped `var` is a
property of the context the test reads.

`vireo/tests/test_species_identity.py` runs `hasMixedSpecies()` under node by
slicing `queue-filters.js` from `function hasMixedSpecies` to
`function needsSpecies`; keep those two adjacent and neither exported, so the
slice holds no `export` keyword.

## Guards

This page writes flags and species keywords. Keep these guards intact when
changing this code:

- `openSession()` bumps `rapid.openToken` before its `/group/state` fetch and
  drops the response if the token moved: seeding burst A's flags into burst
  B's queue would mis-flag photos on Apply. `afterHistoryChange` bumps it too.
- `decideCurrent()` and `clearCurrent()` return until `rapid.seeded` is true.
  Deciding before the seed lands would let the seed loop add a flag for a
  photo already rejected by hotkey, so it appears in two zones and Apply
  fails.
- `rapid.applying` disables the decision buttons, Apply, undo and queue
  changes while a request is in flight; `renderApplyState()` is the one place
  that reads it for the buttons.
- `applyCurrent()` snapshots the session, items, picks and rejects before its
  first `await`, and reads the already-confirmed species from `rapid.results`
  before any server response can rebuild the queue, so species edits that
  regroup bursts cannot change the target mid-save. Turning off Confirm
  species restricts Apply to flags. The species POST requires a set change or
  frames missing a keyword because a no-op `keyword_add` would be undoable and undo
  would strip the existing keywords.
- Species requests go to `/api/encounters/species` one at a time, unpaired
  removes first, then replacements, then adds; each response's `encounters`
  is adopted and the burst relocated by photo ids (`locateBurstByPhotoIds`)
  before the next request, and the first failure stops the loop and reports
  what did and did not land.
- `rapidRefreshSpeciesKeywordState()` ignores a response whose refetch token,
  `openToken` or session index is stale, so a slow keyword lookup cannot
  overwrite a newer burst's snapshot.
- Reselecting the current burst does nothing. Queue changes, burst
  navigation, Process Review, Escape and in-app navigation use the same Apply,
  Discard or Stay prompt. They wait for a successful Apply before leaving
  and refuse to switch during a save. Apply stays on the current burst if
  saving fails and keeps a species edit made while leaving. Apply & Next
  follows photo IDs through queue changes and stops at the end. Back, reload
  and close use the browser's unsaved-work warning. `beforeHistoryChange`
  refuses undo and redo while loading, applying, staged or prompting.
- The scoped shortcuts yield to overlays, suppress decisions during the queue prompt, and the dispatcher
  ignores `INPUT`, `SELECT`, `TEXTAREA` and contenteditable targets (the
  `#queueFilter` select needs its arrows and Enter).

## Type checking

The page has its own strict program in
`tsconfig.frontend-pages/pipeline-rapid-review.json`, with API/state shapes
and the shared globals `shared.js` reads in
`types/pages/pipeline-rapid-review.d.ts`. It checks every module, including
boot, and the compile-only negative contracts in
`tests/frontend/rapid-review-type-contracts.ts`. It inherits every strict
option, including unchecked indexed access, without implementation suppressions.

Annotations on indexed reads describe the existing dense-array loop bounds,
nonempty history checks, and seeded-session invariants. The DOM assertions refer
to elements required by this page's template; pointer listeners are bound to the
photo stage. Numeric textContent writes use the DOM setter's existing string
coercion. These annotations do not change executable JavaScript.
