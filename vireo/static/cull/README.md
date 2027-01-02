# Cull page JavaScript

`vireo/templates/cull.html` (Cull, at `/cull`) is a **module page**
(`frontend-module-pages.json`): its scripts are ES modules, not classic
scripts sharing page globals. The template loads one entry module after the
shared navbar scripts and the shared `vireo-browse-compare.js`:

```html
<script type="module" src="/static/cull/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings (`import { state } from './state.js'`)
and exports what they use. No bundler is involved; the files are served as
they are. `vireo/static/misses/README.md` describes the module-page shape in
full.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state: the `state` object (the analysis on screen and its unfiltered source, the busy and pending flags, pinned and applied decisions, the collection and species scope, expanded species, the focused group, favorite references and the open comparison, the slider timers and defaults) |
| `shared.js` | The boundary with shared code: every navbar, lightbox, `vireo-utils.js`, `vireo-browse-compare.js`, `vireo-time.js` and `keymap.js` global the page uses, and `registerPageHooks()` |
| `collections.js` | The collection picker and the slider defaults from the pipeline config |
| `settings.js` | The scoring and grouping sliders: request configs, defaults, resets, Save grouping defaults, and the debounced recompute |
| `analysis.js` | Storing results, the request body for the current scope, the pending state behind Apply, reflow and regroup, and loading the cached results |
| `history.js` | The undo/redo page hooks (`beforeHistoryChange`, `afterHistoryChange`) |
| `keepers.js` | Relational rejects: the kept photo a reject loses to (`resolveCullKeeper`: the Compare reference, else the scene group's best kept photo, else the species' reference favorite), the measurement both share (`cullComparison`; across encounters the fixed-scale subject detail), the cross-encounter quality order and card line (`cullQualityOrder`, `cullDetailLine`), the `rejections` Apply records, and the orphan banner and dialog (saved rejects whose keeper was deleted or rejected since) |
| `decisions.js` | Species names (`speciesListForPhoto` / `speciesListForEncounter`: every species a photo counts under), flag and label to action, pin counts, `resolveCullDecision`, encounter labels |
| `data.js` | `pipelineToCullData`: species groups, scene groups, each photo's decision, and the summary totals (`cullPhotoTallies`, once per photo) |
| `render.js` | The summary's decision stats and actions, `renderCulling`, and the lightbox photo list of each scene group on screen (`cullLightboxPhotos`) |
| `focus.js` | The focused scene group and arrow-key movement |
| `actions.js` | Expanding a species, changing, releasing and clearing decisions, and Apply |
| `inspection.js` | The burst and pair inspector: frames, focus crops, the flip view and the filmstrip. Its dialog elements, object URLs and Esc token are private to the file |
| `favorites.js` | Scope filters, favorites, photo cards, comparison, the rejected-photos dialog and `recomputeCulling` |
| `events.js` | The delegated click listeners on `#cullSummary` and `#cullContent` for rendered markup |
| `boot.js` | The entry module: registers the page hooks, binds the inspector, the comparison controls, the template's `data-cull-on` controls, the delegated listeners and the arrow keys, and loads the page on `DOMContentLoaded` |

## State

Page state lives in one exported object, `state` in `state.js`. An ES module
cannot reassign another module's `let`, so files write fields
(`state.cullBusy = true`) instead of rebinding variables. Nothing the page
declares is a global: a top-level `var` or `function` in a module stays in
that module. The inspector's own state (the open pair's cleanups, the flip
index, the Esc token) is private to `inspection.js`, and `render.js` keeps the
lightbox photo lists.

## The shared-code boundary

Page files never reach for navbar or shared-script globals directly (ESLint's
`no-undef` fails on a bare `showToast`); they import them from `shared.js`,
which is the one list of what the page uses from shared code. Its forwarders
look the global up at call time, so one replaced at runtime (tests stub
`safeFetch`) is still the one called, and `showToast` no-ops where the navbar
has none. The escape helpers and `VireoPipelineConfig`, which `_navbar.html`
loads first and nobody replaces, are bound once.

The other direction: the navbar calls two page functions around an undo or
redo. `boot.js` hands them to `registerPageHooks()` in `shared.js`, which
registers them with `Vireo.registerPageHooks` (`vireo-page-hooks.js`):

- `beforeHistoryChange` — refuses while culling is busy or has unsaved pins
- `afterHistoryChange` — reloads the photos' flags in place

These names are the page's `pageHooks` in `frontend-module-pages.json`, which
`vireo/tests/test_module_pages.py` checks against the registration. The page
writes no `window` globals: `sharedWrites` is empty, and ESLint rejects any
`window` write in the page's files.

## Load order

Module scripts are deferred: `boot.js` runs after the document is parsed and
before `DOMContentLoaded`, so every element the page looks up exists
(`inspection.js` looks up its dialog's elements when it is evaluated). The
imported modules only declare functions and initialize passive state, and
import cycles between them are safe because no module calls an import while
it is being evaluated. Boot then:

1. registers the page hooks,
2. binds the inspector (`bindCullInspection()`) and the comparison overlay's
   controls (`bindBrowseCompareControls()`),
3. binds the template's `data-cull-on` controls and the delegated listeners
   for rendered markup,
4. adds the document `keydown` listener that moves the focused scene group,
5. registers two `DOMContentLoaded` listeners: the first loads the slider
   defaults, the collections, the cached results and then the orphans; the
   second runs `initializeCullFavorites()`, which builds the comparison
   controller and adds its own document `keydown` listener after the one from
   step 4.

A new file is loaded by importing it from the file that uses it; a file
nothing imports never runs (`test_module_pages.py` fails on one).

## Markup handlers

The template carries no inline `on*=` attributes. A control names its handler
in `data-cull-on="event:name"`; `boot.js` binds it from `CULL_HANDLERS`,
passing the element (the sliders hand themselves to `onScoringChange` /
`onGroupingChange`). An unknown name throws.

## Review flow

A fixed selection opens with filters collapsed. The header describes the
photos in the result using their camera-local dates. A spinner identifies a
running analysis. A finished analysis can legitimately have no suggestions.

**All photos** shows keepers first. **Keepers**, **Suggested rejects** and
**Undecided** change `state.cullView` locally without a pipeline request.
The grid and the comparison use the same candidate filter. **Group by
encounter** enables encounter headings and left/right keyboard navigation.
The flat grid preserves each photo's original group for View and Inspect burst.

The bulk action accepts only suggestions in the selected tab, including
collapsed species. **Save flags** covers pending choices across tabs for the
current collection, species and dates. **Review rejected** lists accepted
rejects only and offers a separate file deletion confirmation.

In **Compare with favorite**, click a detail in either photo to see both
at **100% (1:1)**. Each original pixel occupies one physical display pixel.
Click again for **Fit**. Use the slider or scroll for continuous zoom, or
jump to **200%** or **400%**. Dragging either image pans both. Cull keeps
the zoom and relative position through decisions, navigation and reference
changes. Closing the comparison restores Fit for the next session. The
**Preview only** label means the original could not be loaded for that pane.

## Rendered markup

`render.js` and `favorites.js` build the summary, the species sections and the
photo cards as HTML strings with data attributes, not inline handlers. An
element names its action in `data-cull-action`; `events.js` resolves a click
to the innermost such element:

| `data-cull-action` | On | Runs |
| --- | --- | --- |
| `view-queue` | review tabs and review shortcuts | `switchCullView()` |
| `group` | Group by encounter | toggles `state.groupByEncounter` |
| `clear-pinned` | the summary's Clear N pinned link | `clearPinnedDecisions()` |
| `accept-suggestions` | the summary's Accept suggestions button | `acceptCullSuggestions()` |
| `review-rejected` | the summary's Review rejected link | `reviewCullRejected()` |
| `toggle-species` | a species header (`data-cull-species`) | `toggleSpecies()` |
| `cycle` | a card's decision badge | `toggleCullAction()` |
| `release` | a card's Pinned label | `releaseCullDecision()` |
| `select-reference` / `compare` | a favorite's / another card's image | `selectCullReference()` / `openCullComparison()` |
| `set` (`data-cull-decision`) | Accept, Keep, Undecided, Reject | `setCullAction()` |
| `inspect` | Inspect burst | `openCullInspection()` |
| `view` | View | `openLightbox()` with `cullLightboxPhotos()` |

A card carries `data-photo-id`, `data-filename`, `data-cull-species` and
`data-cull-group` (the species and scene group it is listed under), which its
buttons act on. `cycle` and `release` stop the click's propagation, so
nothing above `#cullContent` reacts to it. Elements the page creates with
`createElement` (the species checkboxes, the dialogs' rows, the comparison
buttons) bind their own listeners.

## Tests

Browser tests cannot read `cullAnalysisPending` or call `setCullAction()` as
globals. `tests/e2e/module_pages.py` imports the page's modules from the test
(`import()` returns the instances the page loaded): the Cull tests install
`install_page_module_exposure(page, "cull", "cullState")` (or call
`expose_page_modules` after a `goto`) and read
`cullState.<field>` and call `pageModules.<file>.<export>`. The node tests
(`tests/frontend/cull-*.test.cjs`) run the modules as scripts through
`tests/frontend/module-source.mjs`, supply the `shared.js` names as context
globals, and read state as `ctx.state`.

## Guards

- An unconfirmed catalog flag appears as a suggestion only when the server
  supplies a matching live `flag_suggestion`. The card shows any available
  source and reason. A confirmed decision, including a clear, or a session
  pin wins. Complete analysis can suggest a reject with measured reasons or
  fill a species' daily shortlist to three from the encounter rankings.
  A relative ranking never establishes that a frame is in focus.
- Suggestions appear in comparisons. They stay out of saved flags, keeper
  records and deletion until the photographer accepts them. Accepting one
  or all in the current tab stages pins. **Save flags** writes the choices
  as one undoable edit.
- A reject is recorded in favor of a photo that is kept. The keeper chosen
  in Compare (`state.cullRejectKeepers`) is remembered only while the decision is
  a reject; changing or releasing the decision drops it, and Apply moves the
  record onto the source photo as `reject_keeper`. Only pinned (this
  session's) rejects get an entry (keeper null when nothing is kept to
  compare against); an already-saved reject is sent as a flag alone and the
  server preserves the record it has. `cullComparison` records the scorer's
  own evidence when both photos are in one encounter (the focus evidence
  when they share its basis (eye, detail or subject), else the composite quality; both are relative
  to that encounter's frames and are never compared across two). Across
  encounters it records the subject detail (`comparable_quality.detail`,
  Tenengrad at a fixed 512 px subject scale, `docs/comparable-quality.md`)
  with each photo's cross-encounter quality beside it, or null while either
  photo is unmeasured. `cullQualityOrder` puts measured cards first, sorted
  by that quality. Unmeasured cards follow, sorted by the encounter rank.
  Equal qualities also fall back to the encounter rank. Partitioning by
  measurement before comparing is what keeps the sort transitive on a day
  mixing the two scales (see the comment above the function).

- Your pins (`state.cullManualDecisions`) outrank saved flags and fresh suggestions,
  so a slider tweak never silently undoes a decision. Review pins stay pinned
  after Apply (`state.cullAppliedDecisions`) but stop counting as unsaved work.
- `cullOperationPending()` disables Apply and refuses undo/redo while an
  analysis, a debounced recompute, a delete or a history change is in flight.
- `state.cullAnalysisSeq` / `state.cullAnalysisPending` drop superseded recompute
  responses (see `recomputeCulling` in `favorites.js`).
  `state.cullComparisonSeq` does the same for a comparison render that was
  replaced while its photos loaded. The viewer sets the filenames before the
  images finish loading. Cull hides a changing image and enables decisions
  only after both photos decode and the browser has a chance to paint them.
  `cullCompareState.ready` identifies the displayed candidate and keeper.
  A failed image offers a retry and leaves navigation available.
- A photo can show more than one species. It is listed (and filterable)
  under each: all its confirmed species, else each detected subject's top
  prediction, else its single top prediction, else its encounter's species.
  Each species' counts include it; the page-wide Photos, Favorites,
  Undecided and Reject totals, the rejected-photos dialog and Apply count it
  once (`cullPhotoTallies`, `cullDistinctPhotos`). It has one flag, so a
  favorite suggested under one species is shown as that suggestion under the
  others (`shareCullSuggestedFavorites`), and its card says where else it is
  listed.

From a photo card, **Inspect burst** opens the unedited frames and native focus
windows. The initial comparison uses the other burst frame with the highest
available whole-animal detail, falling back to a neighbor. **Inspect pair** in
Compare uses the chosen favorite. Filmstrip buttons compare adjacent frames.
Click either full frame to place a manual center, or press F to alternate the
crops at the same point. The yellow rectangle marks the displayed window. A turquoise box outlines the measured eye region when its bounds were recorded.
Measurements are hidden until requested so the photographer can judge focus
first. Edge hints refer to the detected animal’s box. Grid, Pair and Single use the shared burst comparison view. Keep, Reject and
Clear pin the same photo decisions as the overview, with the favorite or
pinned reference recorded for a rejection. Release pin restores the previous
suggestion or saved flag. Use **Save flags** on the overview to write these decisions.
Inspecting focus never changes subject choices or edits.
