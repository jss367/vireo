# Pipeline Review page JavaScript

`vireo/templates/pipeline_review.html` (Pipeline Review, at `/pipeline/review`)
is a **module page** (`frontend-module-pages.json`): its scripts are ES
modules, not classic scripts sharing page globals. The template loads one
entry module after the shared navbar scripts and the sync panel:

```html
<script type="module" src="/static/pipeline-review/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings (`import { state } from './state.js'`)
and exports what they use. No bundler is involved; the files are served as
they are.

This is not Review. `review.html` (`/review`) has its own scripts in
`vireo/static/review/`. Both pages have a Group Review burst modal with
similarly named `grm*` functions, but the two are separate implementations: a
fix in one does not reach the other.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state: the `state` object (results, scope, filters, persisted view preferences, the inspector's photo) and the `currentReviewResults()` / `requireReviewValue()` invariant helpers |
| `shared.js` | The boundary with shared code: every navbar, lightbox, sync-panel and `vireo-utils.js` global the page uses, the native menu's photo override, and `registerPageHooks()` |
| `action-markup.js` | `renderedAction()`, which writes the `data-pr-*` attributes rendered markup carries, and the readers the delegated listeners use |
| `rendered-actions.js` | The delegated listeners for rendered markup: encounter cards, species menus, the inspect panel, the algorithm trace, the collection list, and the Group Review cards and detail panel |
| `view-controls.js` | Sidebar, sorting, search, filters, and display controls |
| `summary.js` | Review totals and the focused encounter algorithm trace |
| `coverage.js` | Stable import provenance, current membership and defined review coverage |
| `analysis-retry.js` | Current stage explanations, exact selected-photo retry, progress/cancellation, and analysis refresh preserving staged decisions |
| `species-conflicts.js` | Species identity comparison, evidence, and warnings |
| `results.js` | Encounter grid reconciliation and photo cards |
| `tuning.js` | Scoring/grouping controls, defaults, reflow, and regrouping |
| `inspection.js` | Photo lookup and the inspection overlay |
| `flags.js` | Photo/group flags and coordination of in-flight writes |
| `scope.js` | Saved review, folder/collection filters, regrouped views, and read-only guards |
| `loading.js` | Initialization, empty states, readiness, and Browse handoff |
| `species-editor.js` | Species menus, search, confirmation, and history hooks |
| `species-preview.js` | Live photo/species matrix, subject outlines, frame selection, explicit add/replace and transition split |
| `group-session.js` | Group Review state (`grmState`), opening, seeding, closing, and detaching |
| `group-render.js` | Group Review cards, subject selection, and loupe selection |
| `group-comparison.js` | Connects Browse and Process Review to the grid, Pair, Single, and filmstrip controls in `../burst-review/` through `shared.js` |
| `group-changes.js` | Staged decisions, keyboard actions, and apply |
| `group-resolution.js` | Image resolution and loupe zoom levels |
| `group-viewport.js` | Group Review view state (`grmView`), thumbnail sizes, transforms, pan, and loupe interaction |
| `metadata.js` | Species predictions, consensus, and photo metadata |
| `photo-actions.js` | Selection, ratings, reveal/copy, wildlife exclusion, and editing |
| `organization.js` | Collection/keyword dialogs and their ownership state |
| `context-menu.js` | Photo context menu construction and event routing |
| `lightbox-integration.js` | Page-specific options and guards for the shared lightbox |
| `events.js` | Photo deletion and life-list change reconciliation |
| `boot.js` | The entry module: the template's `data-pipeline-review-on` bindings, the rendered-markup listeners, the page hooks, every other listener, and page startup |

## Controls on a burst row

An encounter's header names its species and carries **Reject encounter**. A
burst row repeats a control only when it acts on something else. With several
bursts, each row has its label, its species widget and **Reject burst**. With
one burst, the row shows a species widget only when the burst's species or
confirmed state differs from the header's
(`burstSpeciesDiffersFromEncounter`), and **Reject burst** only when the burst
holds fewer visible photos than the encounter. Group Reject buttons take the
danger color under the pointer or keyboard focus, and while they read **Clear
rejects**.

## Comparing a burst

Browse selections and Process Review bursts open the same Group Review dialog.
The grid keeps the original frame order. Eye alignment starts automatically
for groups with a usable detection. Frames without one show the full photo.
The inspector outlines the crop in the active frame. Pair keeps one reference
while the arrow keys step through the other frames. Grid, Pair, and Single
share pan, zoom, and pending decisions.

Compare picks freezes the set of visible picks so that changing a decision
does not remove its frame. Only navigation and display use this subset.
Applying flags and confirming species use the full session and the existing
membership rules.

## State

Page-wide state lives in one exported object, `state` in `state.js`. An ES
module cannot reassign another module's `var`, so files write fields
(`state.activeFilter = 'KEEP'`) instead of rebinding variables. Nothing the
page declares is a global: a top-level `var` or `function` in a module stays
in that module.

`state.pipelineResults` is the saved review (or a regroup-live result, see
below), and `state.inspectPhotoId` is the photo the inspector shows, which
`getActiveSelection()` and the inspector's P/X shortcuts act on. Required
snapshot and indexed-member reads go through `currentReviewResults()` /
`requireReviewValue()` from `state.js`, including reads inside deferred
callbacks. Tests that extract a single page function must load these two
small invariant helpers as well.

Domain state stays beside its functions, and importers read it through its
live binding each time, never keeping a copy:

- `grmState` in `group-session.js`, shared by Group Review's rendering,
  staging and viewport files. `openGroupReview()` replaces the object.
- The Group Review zoom, pan-offset, hover and drag state on the `grmView`
  object in `group-viewport.js`, also written by the session and resolution
  files. `GRM_CARD_W` and `GRM_CARD_H` are reassigned only there,
  and `grmResolutionIdx` only in `group-resolution.js`.
- The collection and keyword dialogs' captured photo ids, the picked and
  created collection, and the active dialog in `organization.js`. Each dialog
  owns its own selection, so opening one cannot overwrite the photos the other
  is about to submit.
- The in-flight flag writes in `flags.js`
  (`pipelineReviewGroupFlagInFlight`, `pipelineReviewGroupFlagInFlightPhotoIds`,
  `pipelineReviewDirectFlagWritesByPhoto`).
- `reviewAnalysisRetry` in `analysis-retry.js` and the rendered-card cache
  `pipelineReviewRenderedCards` in `results.js`.

## The shared-code boundary

The navbar and lightbox are ES modules whose bridge (`navbar-globals.js`)
publishes the functions pages use as globals; the sync panel, `vireo-utils.js`,
`vireo-time.js` and `tauri-bridge.js` are classic scripts that publish
globals. Page files never reach for them directly (ESLint's `no-undef` fails
on a bare `showToast`); they import them from `shared.js`, which is the one
list of what the page uses from shared code. It reads the globals rather than
importing the navbar's modules, so the page's type-check project stays its
own.

The forwarders there look the global up at call time, so a shared function
that may be absent keeps its `typeof` guard there (`hasLightbox()`,
`hasContextMenu()`, `isTauri()`, the menu-item builders
that return an empty list) and one replaced at runtime is still the one called
(tests replace `window.safeFetch`). The escape helpers, `VireoTextSearch`,
`VireoPipelineConfig` and `loadingPhotos`, which `_navbar.html` loads first
and nobody replaces, are bound once.

The other direction: the shared navbar, lightbox and native menu call page
functions. They are registered with `registerPageHooks()` in `shared.js`
(`Vireo.registerPageHooks`, `vireo-page-hooks.js`); shared code asks for them
with `Vireo.pageHook(name)` instead of looking for a global:

- `getActiveSelection`, `getGroupModalSelection` — the photos a native menu
  command acts on, on the page and while Group Review is open
- `batchSetRating`, `batchSetFlag`, `setRatingFor`, `setFlagFor`,
  `setWildlifeExcludedFor` — the native menu's and the lightbox's rating,
  flag and wildlife-exclusion writers
- `revealPhoto`, `copyPhotoPaths`, `batchAddKeyword`, `addToCollection`,
  `openPipelineLightbox` — the native menu's photo commands
- `getLightboxOpenOptions`, `getLightboxBrowseDisabledHint`
  (`lightbox-integration.js`) — the lightbox's read-only state and its
  View in Browse guard
- `getPhotoExternalEditDisabledHint` (`scope.js`) — why editing is off in a
  read-only view
- `beforeHistoryChange`, `afterHistoryChange` (`species-editor.js`) — the
  Undo/Redo guard and the reload after it

These names are the page's `pageHooks` in `frontend-module-pages.json`, which
`vireo/tests/test_module_pages.py` checks against the registrations. The page
writes one shared latch on `window`, the native menu's
`_vireoNativeMenuPhotoIdsOverride` (`setNativeMenuPhotoIdsOverride()` in
`shared.js`), listed as its `sharedWrites`; ESLint rejects any other `window`
write in the page's files.

## Events

Nothing in the template or in rendered markup carries an `on*=` attribute.

- A template control names its handlers in
  `data-pipeline-review-on="event:name"` (several pairs separated by spaces,
  as on the loupe), and `bindPipelineReviewMarkup()` in `boot.js` binds each
  from the `PIPELINE_REVIEW_HANDLERS` table. A name missing from the table
  throws at startup. A handler that reads its control's value or checked
  state gets the element, and a control that passes a literal (a filter
  button's filter, a search option, a Group Review checkbox) carries it in
  `data-pipeline-review-arg`. A dialog's backdrop and Enter handlers are the
  table's `…OnBackdrop` and `…OnEnter` entries.
- Rendered markup names its action in `data-pr-click`, `data-pr-input` or
  `data-pr-keydown`, written by `renderedAction()` (`action-markup.js`) with
  the action's arguments beside it (`data-pr-enc`, `data-pr-burst`,
  `data-pr-photo`, `data-pr-species`, `data-pr-option`,
  `data-pr-detection`, `data-pr-collection`). One listener per container
  (`rendered-actions.js`) walks from the event's target up to the container
  and runs each named action, innermost first, so a chevron's click collapses
  its encounter and then the header's click focuses it. `data-pr-stop`, or an
  action that stops the event itself, ends the walk. An unknown action name
  throws. An action reads its indices and ids from the element that names it,
  so a click acts on the encounter, burst or photo that element was rendered
  for.
- The three Group Review strips hear their cards' `mousedown`, `click` and
  `dblclick`, and their images' `load` in the capture phase, since `load` does
  not bubble.
- Everything else is bound by a `bind*()` function that `boot.js` calls.

## Load order

Module scripts are deferred: `boot.js` runs after the document is parsed, the
sync panel's deferred classic scripts have run, and before
`DOMContentLoaded`. A module's imports are evaluated before it, in dependency
order, not in a listed order, so the other files only declare functions and
initialize their own state at load; none calls an imported function then,
which is what makes their import cycles safe.

`boot.js` runs the page's load-time work in this order:

1. `bindPipelineReviewMarkup()` and `bindPipelineReviewRenderedMarkup()`, so
   a control's own handler runs ahead of every listener added later to the
   same element.
2. `loadPipelineReviewTuningDefaults()`.
3. The page hooks, the scope hook, the species menu's outside-click listener
   and the history hooks.
4. Group Review's stored thumbnail size and resize listener.
5. The document `keydown` listeners, which run after the navbar's: Group
   Review's (`bindGroupReviewKeyboard()`), then the keyword and collection
   dialogs' (`bindPipelineReviewOrganizationKeyboard()`), with the lightbox's
   hooks registered between them. The inspector adds its own when it opens
   and removes it when it closes.
6. The context menu, the photo-deleted and life-list listeners, collection
   coverage and the analysis-retry controls.
7. `initPipelineReviewPage()`, which starts the requests.

Keep requests, DOM listeners, and shared hook registration in setup functions
called from boot, preserving their order there. A new file needs no template
tag: import it from the file that uses it, and add it to
`tsconfig.frontend-pages/pipeline-review.json`.

## Scope and write guards

Folder and Collection scopes filter the saved review in place:
`state.pipelineResults` stays the whole saved review and `renderResults` hides
photos outside `state.reviewScopePhotoIds`, so edits keep their encounter
indices. Because that view stays editable, a hidden photo must never become a
write target. `isPhotoActionableInReviewScope()` / `photoIdsInReviewScope()` in
`scope.js` are the one rule for that, applied at the shared choke points:
`openInspect`, `openPipelineLightbox`, `getActiveSelection`, the context-menu
builder, and the writers (`setPipelineReviewFlag`, `setPipelineReviewRating`,
`setPipelineReviewGroupFlag`, `setWildlifeExcludedFor`, the collection and
keyword dialogs, `openPipelinePhotoEditor`, `detachPhoto`). Route any new
entry point that acts on a photo ID through them rather than re-checking
scope in the caller; `reconcileReviewScopeTargets()` re-applies the rule to
remembered targets after a scope load or membership refresh. Members of the
open Group Review session are exempt, because Group Review deliberately edits
the whole burst. `vireo/tests/pipeline_review_scope_guard.cjs` drives every
entry point with a hidden photo's ID.

Whole library scope and the Regroup button replace `state.pipelineResults`
with a regroup-live result; `isScopedReviewView()` makes those views
read-only. Scope changes in `scope.js` protect writes across the page; Group
Review's session checks protect asynchronous seeding and apply. Flag writes in
`flags.js` coordinate direct and group edits. Keep these guards intact when
changing callers. The shared lightbox implementation remains in
`vireo/static/lightbox/`; this directory only supplies Pipeline Review's
integration hooks.

## Strict page checks

`tsconfig.frontend-pages/pipeline-review.json` lists every file in this
directory and checks them together as modules. Endpoint and shared-helper
contracts live in `types/pages/pipeline-review.d.ts`: the response type of
each endpoint the page calls (`ReviewSafeFetch`), the shape of the `state`
object (`ReviewPageState`) and of `grmView` (`ReviewGroupView`), the rendered
actions' arguments (`ReviewActionArgs`), and the shared globals `shared.js`
reads.

## Tests

The browser tests reach the page's modules through
`tests/e2e/module_pages.py`: a `page` fixture in each test file publishes them
as `pageModules.<camelCasedFile>` and the state object as
`pipelineReviewState`. A module's exports cannot be reassigned from a test, so
a test that needs different behavior replaces what the page calls on `window`
(`safeFetch`, `requestAnimationFrame`), routes the request, or drives the
page's own entry point. The Node harnesses (`vireo/tests/*.cjs`,
`tests/frontend/*.test.cjs`) run the files with their `import` and `export`
statements stripped, with a `state` object in scope.

## Species confirmations

Species confirmations from the grid and Group Review first open the same
native dialog. Add is the default, preserving confirmed species on other
subjects. Replace names only the species the reviewer intends to remove.
The per-photo matrix uses current catalog keywords and preserves subject IDs;
latest stored label sets are visible and superseded sets stay in a separate
collapsed history disclosure. Evidence below the library detector threshold
is marked explicitly. A frame range or individual checkboxes narrows the write;
only the explicit transition checkbox separates frames into another encounter.
The server previews additions/removals without writes, then revalidates its
returned token under the grouping and decision locks on Apply. A changed
membership, keyword identity/provenance, subject or prediction decision blocks
the apply. Scoped confirmations rebuild labels from every actual group member,
so selected frames cannot accidentally confirm the rest. Species and optional
membership changes share one durable undo entry.

When both Group Review checkboxes are selected, the preview carries the complete
staged pick/reject/removal plan. Apply sends one species request that validates
the plan and preview together, writes both halves under the same regroup and
database locks, saves the cache once, and records one Undo entry. Cancellation
saves nothing; failure at any write, history, cache save or commit stage rolls
back both species and cull decisions. The flags-only endpoint remains available
for culling without a species edit.

## Species conflict warnings

A photo gets a conflict warning when its classifiers favor another species
over the one suggested for its burst or encounter (`species-conflicts.js`
holds the thresholds). The warning questions a suggestion, so a burst or
encounter whose species the reviewer confirmed gets none
(`reviewUnitSpeciesConfirmed`). Its photos carry no conflict evidence, and the
photo cards, the burst marker, the encounter tally, the **Species conflicts**
count and filter, and the inspector all read that same evidence. Confirming a
species from the grid redraws the encounter when it shows a warning, so the
warnings leave with the confirmation.
