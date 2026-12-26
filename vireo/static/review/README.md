# Review page JavaScript

`vireo/templates/review.html` (Review Predictions, at `/review`) is a **module
page** (`frontend-module-pages.json`): its scripts are ES modules, not classic
scripts sharing page globals. The template loads one entry module after the
shared navbar scripts, the filter bar and the sync panel:

```html
<script type="module" src="/static/review/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings (`import { state } from './state.js'`)
and exports what they use. No bundler is involved; the files are served as
they are.

This is not Pipeline Review. `pipeline_review.html` (`/pipeline/review`) has
its own scripts in `vireo/static/pipeline-review/`. Both pages use the shared burst toolbar,
filmstrip, layouts, and eye transforms in `../burst-review/`. Identify keeps
prediction evidence and the observed-status check on its own page. The
combined action flags photos, decides predictions and tags picks. Turning
off the prediction checkbox sends `flags_only` so statuses and tags stay
unchanged. Clearing a frame's flag sends it in `clears`, which removes a
saved flag; frames left untouched keep theirs. Removing a prediction from
the group is a separate explicit edit.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state: the `state` object (the loaded predictions, the active view selections, and the two load guards) |
| `shared.js` | The boundary with shared code: every navbar, lightbox, filter-bar, sync-panel and `vireo-utils.js` global the page uses, the navbar's shortcut latch, and `registerPageHooks()` |
| `detection-boxes.js` | Show/Hide Boxes, species box colors, and re-syncing boxes after an edit |
| `collections.js` | The collection picker and `switchCollection()` |
| `loading.js` | `loadPredictions()`, its sequence check, and the loading line (`reviewLoadStatus()`, shown from page start through the bootstrap requests, with a retry when a load fails) |
| `deep-links.js` | `?model=`, `?labels_fingerprint=` and `?photo_id=` deep links and their filter pills |
| `controls.js` | `renderAll()`, the toolbar (confidence, model, sort, photo size), the heading's pending count, the status tabs in the sticky header, and Accept All |
| `cards.js` | Which rows share a card, the card member index, card counts, and the request body a decision sends |
| `grid.js` | Filtering and sorting the grid, building its cards in batches, prediction cards, burst-group buttons, and grid clicks |
| `evidence.js` | Combined suggestions, relative scores, subject-specific disagreement, geographic context, questionable-detection filters and durable subject assessments |
| `decisions.js` | Accept, reject, accept an alternative, and Accept All |
| `events.js` | The delegated listeners for rendered markup: the status tabs, a card's Tag / Not / alternative Accept buttons, and the Group Review cards |
| `keyboard.js` | The accept, reject, and skip shortcuts for the first visible pending card |
| `photo-actions.js` | Rating, flag, reveal, copy path, lightbox, and keeping Representative badges current |
| `context-menu.js` | Right-click menus for review cards and Group Review cards |
| `comparison.js` | Shared burst adapter, eye alignment and layout sizing |
| `group-session.js` | `grmState`, opening and closing Group Review, and loading a burst |
| `group-render.js` | Ordered prediction frames, selection, and the loupe's photo and predictions |
| `group-resolution.js` | Group Review view state (`grmView`), thumbnail size, image resolution, and loupe zoom and 1:1 |
| `group-loupe.js` | Loupe lock, eye crosshair, hover zoom, align drags, card transforms, and strip 1:1 |
| `group-cards.js` | Card pan drags, selection clicks, offset resets, and box sharpness |
| `group-changes.js` | Zone moves, the Apply label, applying the burst, and the modal's keyboard |
| `identity-alternatives.js` | Catalog-backed unresolved identities, evidence, and reversible single-species resolution; `bindIdentityAlternatives()` binds the panel at `DOMContentLoaded` |
| `queue-state.js` | Browser-local, workspace-and-filter-scoped resume state; unique-photo inspection progress, separate from catalog flags |
| `queue-coverage.js` | Per-animal inspection notes, region generation history, and neighboring burst selections |
| `queue-focus.js` | Upright full-frame/manual center and native 512-pixel crop inspection; source and pixel-scale headers |
| `queue.js` | Sequential per-photo inspection, retained subjects and explicit conflict-checked catalog flag changes |
| `tool-reorder.js` | Moving an opened review tool to the end of `.review-tools`, so tab order follows what is on screen |
| `boot.js` | The entry module: the page hooks, the template's `data-review-on` bindings, the shortcut config fetch, the bootstrap requests and filter bar, and every listener |

## State

Page-wide state lives in one exported object, `state` in `state.js`. An ES
module cannot reassign another module's `var`, so files write fields
(`state.currentTab = 'pending'`) instead of rebinding variables. Nothing the
page declares is a global: a top-level `var` or `function` in a module stays
in that module.

`state.predictions` is the collection-filtered view of `state.allPredictions`
and holds the same objects, so a status written to a row shows in both, but a
burst member outside the collection is only in `state.allPredictions`:
decision handlers walk both lists. The two load guards are fields too
(`state.loadPredictionsEpoch`, `state.predictionsReloading`), because the
collection switch, the queue and every decision read or write them.

Domain state stays beside its functions, and a file that must change another
file's private state calls a function its owner exports:

- `_switchCollectionEpoch` in `collections.js`.
- The shortcut config in `keyboard.js`, set by `setReviewShortcuts()`.
- The card member index in `cards.js`: `adoptReviewCardIndex()` and
  `invalidateReviewCardIndex()`.
- The per-render row cache and the skip order in `grid.js`:
  `openReviewVisibleRowsCache()`, `closeReviewVisibleRowsCache()` and
  `skipReviewPrediction()`.
- `grmState` in `group-session.js`. `openGroupReview()` replaces the object,
  so importers read it through the live binding each time and never keep a
  copy of it.
- The Group Review zoom, pan-offset and drag state on the `grmView` object in
  `group-resolution.js`, written by the session, loupe and card files.
  `GRM_CARD_W`, `GRM_CARD_H` and `grmResolutionIdx` are reassigned only there
  and read elsewhere through their live bindings.

## The shared-code boundary

The navbar and lightbox are ES modules whose bridge (`navbar-globals.js`)
publishes the functions pages use as globals; the filter bar, the sync panel,
`vireo-utils.js`, `vireo-predictions.js` and `tauri-bridge.js` are classic
scripts that publish globals. Page files never reach for them directly
(ESLint's `no-undef` fails on a bare `showToast`); they import them from
`shared.js`, which is the one list of what the page uses from shared code. It
reads the globals rather than importing the navbar's modules, so the page's
type-check project stays its own.

The forwarders there look the global up at call time, so a shared function
that may be absent keeps its `typeof` guard there (`hasContextMenu()`,
`photoHasOrientationEdit()`, the menu-item builders that return
an empty list, and `showToast` that no-ops) and one replaced at runtime is
still the one called. The escape helpers, `VireoViewPreferences`,
`VireoLoadingStatus` and `loadingPhotos`, which `_navbar.html` loads first and
nobody replaces, and `VireoFilter`, which `_filterbar.html` loads before the
page, are bound once.

The other direction: the shared navbar and lightbox call a few page
functions. `boot.js` hands them to `registerPageHooks()` in `shared.js`, which
registers them with `Vireo.registerPageHooks` (`vireo-page-hooks.js`); shared
code asks for them with `Vireo.pageHook(name)` instead of looking for a global:

- `getPhotoMenuOptions` — retain the review queue's workspace and flag checks
- `getLightboxBrowseDisabledHint` — protect pending Group Review decisions when leaving the page
- `getGroupModalSelection` — the native menu's selected photos while Group
  Review is open
- `getPredictions` returns the same eligible cards in visible order as the
  keyboard, and an empty list during refresh or outside prediction review.
- `setReviewRating`, `setReviewFlag`, `revealReviewPhoto` — the native menu's
  and the lightbox's rating, flag and reveal commands
- `acceptPrediction`, `rejectPrediction`, `acceptAllPending` — the native
  menu's review commands

These names are the page's `pageHooks` in `frontend-module-pages.json`, which
`vireo/tests/test_module_pages.py` checks against the registration. The page
writes one shared latch on `window`, the navbar's `_vireoShortcuts`
(`publishKeyboardShortcuts()` in `shared.js`), listed as its `sharedWrites`;
ESLint rejects any other `window` write in the page's files.

## Events

Nothing in the template or in rendered markup carries an `on*=` attribute.

- A template control names its handlers in `data-review-on="event:name"`
  (several pairs separated by spaces), and `bindReviewMarkup()` in `boot.js`
  binds each from the `REVIEW_HANDLERS` table. A name missing from the table
  throws at startup. A handler that reads its control's value gets the
  element.
- Rendered markup carries data attributes read by the delegated listeners in
  `events.js`: `data-tab` on a status tab, `data-review-accept` /
  `data-review-reject` (the prediction id) on a card's Tag and Not buttons,
  `data-review-alternative` with `data-review-parent` on an alternative's
  Accept, and `data-photo-id` on a Group Review card. The three Group Review
  strips hear their cards' `mousedown`, `click` and `dblclick`, and their
  images' `load` in the capture phase, since `load` does not bubble.
- Everything else is bound by a `bind*()` function that `boot.js` calls.

A decision button's handler looks the prediction up by the id on the button
and checks `state.predictionsReloading` itself, so a click acts on the card it
was made on or on nothing.

## Load order

Module scripts are deferred: `boot.js` runs after the document is parsed, the
sync panel's deferred classic scripts have run, and before
`DOMContentLoaded`. A module's imports are evaluated before it, in dependency
order, not in a listed order, so the other files only declare functions and
initialize their own state at load. Two initializers run then and each depends
only on its own file: `reviewDetectionBoxesVisible` (`detection-boxes.js`)
reads localStorage through `_reviewStoredBool`, and `GRM_CARD_W`/`GRM_CARD_H`
(`group-resolution.js`) come from `_grmInitialThumbSize()`. The files import
each other in cycles (`controls.js`, `grid.js` and `evidence.js`, for one), which is safe
only while nothing calls an imported function at load.

`boot.js` runs the page's load-time work in this order:

1. `registerPageHooks()`.
2. `bindReviewMarkup()`, so a control's own handler is registered ahead of
   the view-preference listener the bootstrap adds to the sort select and the
   photo size slider.
3. The `DOMContentLoaded` handlers: the identity panel's
   (`bindIdentityAlternatives()`), then the boxes button's.
4. The `/api/config` fetch that sets the shortcuts.
5. The bootstrap (`initializeReviewPage()`): view preferences, sort, photo
   size, deep-link params, the queue, `loadCollectionFilter()`,
   `VireoFilter.init()`, `switchCollection()`, then the queue and tool-reorder
   bindings.
6. The edit-history listener.
7. `bindReviewRenderedMarkup()` ahead of the grid's other click listeners,
   then the remaining `bind*()` functions and the resize listener.

A link from the Library names the photos to show: `library_scope=all` for the
whole library, or `library_review` with a `collection_id` for one fixed review
set. `libraryHandoff()` (`vireo-library-links.js`) then makes `initializeReviewQueue()` restore only the
sort and the queue mode, and starts the filter bar empty (`startEmpty`), so no
collection, photo, model, status, score or filter saved on an earlier visit
hides any of those photos.

A new file needs no template tag: import it from the file that uses it, and
add it to `tsconfig.frontend-pages/review.json`.

## Decision guards

This page records prediction review decisions. Keep these guards intact when
changing this code:

- `loadPredictions()` advances `state.loadPredictionsEpoch`. A response for an
  older epoch is dropped, so the unfiltered bootstrap fetch can't overwrite
  the filtered one that `VireoFilter.init()` starts.
- `state.predictionsReloading` is true while a load, or a collection switch's
  membership fetch, is in flight. `renderButtons()` shows Accept All as
  "Reloading…", and every decision entry point returns early: the card
  buttons, the alternatives, Accept All, and the A/S keys.
- Each decision captures `state.loadPredictionsEpoch` on entry and checks
  `_predictionEpochStale(epoch)` after its request. A stale accept or reject
  leaves local state alone, and Accept All stops its loop.
- `switchCollection()` owns `_switchCollectionEpoch` and drops superseded
  membership responses. The edit-history listener goes through
  `switchCollection()`, not `loadPredictions()`, so the membership snapshot is
  refreshed too.
- Accept and reject mark every row the response names, burst siblings
  included. Accept All uses `groupedDecisionTracker()` (`shared.js`, from
  `vireo-predictions.js`) so it doesn't re-send a row an earlier accept in the
  same run already decided.
- Accept All acts on `visiblePendingCards()`, the pending cards the filters
  show whose evidence does not block an accept (`reviewEvidenceBlocksAccept`),
  and stops when the card scope changes during the run.
- `grmApply()` sends the statuses the modal displayed as `observed`. When the
  server reports `already_decided`, it reloads instead of patching statuses
  locally.
- The A/S handler (`keyboard.js`) ignores text inputs, browse mode, a missing
  shortcut config, a reload in flight, and any open overlay, Group Review
  included. The Group Review handler (`group-changes.js`) acts only while
  `#grmOverlay` is open and the lightbox is not. Boot registers the A/S handler
  first; keep both guard lists and that order.

## Tests

Module functions are not globals, so tests reach them explicitly:

- Node tests (`tests/frontend/review-*.test.mjs`,
  `prediction-evidence.test.mjs`) run a file in `node:vm` through
  `moduleAsScript()` (`tests/frontend/module-source.mjs`), which drops its
  imports and `export` keywords; the harness supplies `state` and the imported
  names as context globals.
- `vireo/tests/test_app.py` runs the accept handlers under node the same way,
  from the page as `page_with_scripts` inlines it (each module in its own
  tag).
- Browser tests import the page's own module instances through
  `tests/e2e/module_pages.py`: `install_page_module_exposure(page, "review",
  "reviewState")` publishes `pageModules.<camelCasedFile>` and `reviewState`
  after every navigation, and `import_page_modules()` imports named files
  once. Read `grmState` as `pageModules.groupSession.grmState` each time.

## Grid batches

`renderGrid()` builds 60 cards (`REVIEW_GRID_BATCH`) and `showMoreReviewCards()`
appends the next 60 when the line under the grid (`#gridMore`) comes within
1,500 pixels of the viewport, or when its button is pressed. The line says how
many cards are built and how many the view holds. A whole-workspace queue is
about 100,000 cards, and every decision re-renders the grid, so building them
all blocks the page for minutes on each accept.

`reviewGridItems` holds every card of the view in display order. Read it, not
the DOM, for anything that must cover the whole view: the lightbox's photo list
comes from `reviewGridPhotoList()`. A re-render of the same view (status tab,
model, label set, confidence, evidence filter, sort, collection and
deep-linked photo) keeps the number of cards already built, so a decision
leaves the reader where they were; a different view starts at one batch.

`renderAll()` opens the row cache (`openReviewVisibleRowsCache()`) for its own
duration and closes it when it ends. The heading,
tabs, Accept All and the grid each ask `getVisibleItems()` for the rows, and one
render filters, sorts and indexes them once per status view. Outside a render
the cache is null and every call reads the rows again, so a status written
between renders is never served from an older copy. `reviewPredictionById()` is
an id index rebuilt when `state.predictions` is replaced; replace the array, do
not push to it.

## Cards shared by classifier models

`GET /api/predictions` retains individual prediction rows and attaches a
`card_id`. The server connects burst groups and singletons with the same
`consensus_species_key`, review status, and overlapping detected subjects,
including transitive overlaps. A component containing distinct detections
from one photo falls back to one card per detection: the burst links cannot
establish which animal continues across frames. Model and fingerprint
filters preserve these subject boundaries. Species identity is the one Accept applies;
raw per-frame labels and stored per-model `group_id`s remain evidence.

`cards.js` indexes visible members within these card boundaries. Model or
fingerprint filters show per-model cards; a confidence filter that removes a
connecting frame splits the remaining components. Cards show each model's
best relative score and its burst votes separately. The tag button counts
distinct visible photos, and the status counts refer to cards. The existing
Questionable detections view remains per detected subject.

Card accept/reject and Accept All send `review_prediction_ids` and
`observed_workspace_id` to the existing single-decision routes. Under the
shared writer lock, `services/review_cards.py` verifies that every submitted
row is visible, pending, current for its model, and part of one species card.
Only those member rows are targets; ordinary alternative-candidate resolution
still applies within each target's model/detection/fingerprint. A changed
member or workspace refuses the entire decision. Deferred subjects block
acceptance of the whole card. Keyword aliases, prior decisions, and every
accepted/rejected model scope are recorded for undo/redo. The per-model Burst
Group buttons retain their existing explicit group-edit scope.

Compare's additional-subject accept also uses resolved species identity for
model agreement, scoped to current pending rows on that same detection.

## Unresolved species alternatives

The independent `identity-alternatives.js` panel loads workspace-wide review
groups from `GET /api/identity-alternatives`, including when classification
has no prediction rows. Each group contains `group_id`, `photo_ids`,
`candidates`, `reason`, and `missing_evidence`; the response also names its
`workspace_id`. The form's photo chooser takes
the displayed cards and their burst members within the current collection;
the user explicitly selects the frames before saving.

`POST /api/identity-alternatives` creates a group. Updating an existing group
also sends its observed `group_id`; stale membership returns 409. Resolving
through `POST /api/identity-alternatives/resolve` sends that group ID, a
`photo_ids` subset, and one candidate `species`. Each group's resolution chooser starts with
no frames selected; candidate buttons become available after selecting frames.
The explicit Select all frames to resolve button includes the whole group.
Unselected frames retain their alternatives and evidence in unresolved review.
Both writes carry `observed_workspace_id`; under the writer lock the request
checks both its cached workspace and the persisted latest activation. A switch
in another tab returns 409 without touching tags or review state. The page pins
its initial workspace and disables edits if a refresh detects a switch.
Catalog mutations use the shared decision lock. After commit, the refresh
visits every workspace containing the affected photos (including photo-only
grants), takes only that cache's regroup lock, and rereads global species.
Undo and redo use the same refresh; a failed cache does not prevent attempts
to update the remaining workspaces. The catalog's `identity_alternatives` edit
history action replays the uncertainty and candidate-keyword delta together,
including XMP keyword intents and original association provenance. Other
confirmed species and flags are outside that delta.

## Subject evidence and uncertain identifications

Review requests `GET /api/predictions?evidence=1`. Each row's `evidence`
separates the candidate-relative softmax score from its raw match score and
model-specific match-threshold assessment. None is a calibrated probability
that the species is correct. Missing raw scores and candidate counts remain
unknown. Cross-model comparisons use each model's top raw candidate on the
same detection, with canonical species identities; other animals in the
photo do not count as disagreement. Sibling evidence is fetched without
the grid's row filters so a hidden model cannot suppress a disagreement.

The Questionable detections view shows one card per region, including model
or keyword disagreements, weak/full-image subject evidence, below-threshold
raw matches, regions that score like background, saved deferrals, pending
relative scores of at least 95% for auditing, and pending predictions of a
species that is not on iNaturalist's list for the photo's location. The
filter is "the card has at least one review reason" (`filterReviewRows` in
`grid.js`), and the reasons are written by the server
(`services/prediction_evidence._review_reasons`); there is no separate
server-side count of questionable cards, so the heading, tabs and Accept All
count what the filter shows. These are review heuristics, not calibrated
error judgments.
The detector-score heuristic uses 0.50, independently of the workspace's
existing detector visibility floor.

The photo's position (reviewed GPS, catalog GPS or a location keyword's
coordinates) supplies geographic context and a nearby-observations link.
`evidence.geography` also says whether iNaturalist has research-grade
observations of the predicted species within 50 km of that position rounded
to a half-degree grid, read from lists a Process run stored
(`services/species_locations.py`); opening Review makes no request. The card
shows the server's `explanation` sentence as it is, and a "What Vireo checked"
link to the same query on iNaturalist; both links open in the system browser
through `openExternalLink` (`shared.js`). The statement is context: a species
missing from the list is never excluded, and the state changes no card's
order, status, Accept button or keywords. It has one effect on the queue: a
pending prediction that is `not_recorded_nearby` carries the review reason
"Not on iNaturalist's list of species recorded near this photo's location",
which lists its card under Questionable detections. Accepted and rejected
predictions and `unknown` results get no such reason, and with the "Check
species against nearby observations" setting off nothing below appears.

A `not_recorded_nearby` explanation also says which species of the same genus
are on that list (`geography.nearby_relatives`, at most five, most observed
first). It is a statement about the list. The card offers no action for a
relative: do not add an accept or tag control for one.

For eligible animal regions the comparison includes a combined suggestion
or an explanation of uncertainty (`evidence.consensus`). The suggestion uses
stored geographic evidence only when both checks and picks are enabled.
It never selects a prediction. See [How to read the combined suggestion](../../../docs/species-review-evidence.md#how-to-read-the-combined-suggestion).

The model comparison box (`reviewModelEvidenceHtml`, shown for two or more
model candidates) keeps the server's order of `model_candidates` and shows
each candidate's `geography.summary` beside its species ("212 research-grade
observations nearby", "not on iNaturalist's nearby list", nothing when the
state is unknown), with a note saying what "nearby" means. When the
candidates name different species and the lists hold one and not another,
the server adds `evidence.location_comparison` and the box shows its
`sentence` as written. The box preselects and reorders nothing.

The server ends that sentence by saying what the comparison led to: nothing,
a stored location pick ("Because of that, Highlights, the lightbox caption
and the iNaturalist prefill name this subject X instead of Y"), or a pick the
user's score floor withheld. A stored pick also puts `evidence.location_pick`
on the chosen and the displaced prediction (`role`, `explanation`, both
guesses); the model comparison box shows its `explanation` when the card has
no comparison sentence to carry it. The pick changes which species other
pages name for the region, never this page: no card's order, status or
Accept target follows it. See "Nearby observations deciding between models"
in `docs/species-review-evidence.md`.

`POST /api/detections/<id>/evidence-review` accepts `decision`,
`observed_revision` and `observed_workspace_id`. Decisions are `unreviewed`,
`subject_valid`, `invalid_subject` and `not_enough_evidence`. The serialized
writer rejects stale revisions, a switched workspace and invisible detections.
Assessments live in `detection_evidence_reviews` per detection and workspace;
they never change prediction statuses, species keywords, XMP intents or flags.
Deleting a detection removes its assessment. Clear assessment / revisit
retains the row and increments its revision so old clients stay stale.

An acceptance checks every actual target's subject assessment before any
keyword or prediction writes. A deferred region, including one reached only
through burst expansion, returns `409 identification_deferred`; batched
acceptance rolls back any earlier changes in that transaction. The grid and
keyboard also skip deferred or currently-saving regions. Explicitly clear
the assessment before reviewing species again. Browser inspection positions
are scoped separately for each evidence filter; catalog assessments survive
browser reloads.
Keyword intents are reconciled in every workspace containing the photo, so
syncing a sibling workspace cannot replay an older opposite decision. Each
queue retains an explicit final intent, with captured-write compensation and
immutable-token cleanup handled by the normal pending-change helpers.
An identity history entry superseded by a newer decision or candidate-tag
change is retired after replay rolls back; the request returns 409 and the
user reviews the next history action. Visibility loss and transient failures
retain the entry for retry.
Duplicate-photo collapse transfers identity and its audit to the survivor.
Distinct decisions on both rows abort the catalog merge and ask for explicit
reconciliation in Review, preserving both sets of evidence.

Candidates and evidence are shared catalog identity state, visible wherever
the photo appears; they are not written as confirmed species keywords. Use the panel's explicit Resolve controls to close the uncertainty.
Its groups stay separate from the prediction status tabs and genuine
multi-species confirmations. `boot.js` calls `bindIdentityAlternatives()`, which
binds the panel at `DOMContentLoaded`; the panel
refetches after edit-history changes, and drops stale GET responses.

## Photo action feedback

Rating and flag helpers return promises resolving to a confirmed boolean result.
They own their success/error toast, including calls from the native Photo menu
and shared lightbox. Callers must not announce success before the promise settles.
An undo/redo `history_busy` rejection retains the shared transport's warning
without adding a second notification. Only a confirmed reject clears local
Representative badges.

`enqueueReviewPhotoAction` keeps pending actions private. Writes serialize per
photo and field; consecutive identical pending choices share one request and
notification. Other photos and fields remain independent. A failure releases
the queue so the user can retry. Copy Path uses one ordered lane across photos
and confirms only after a nonempty path has actually reached the clipboard.
Lookup failures, missing paths and unavailable/denied clipboard access show errors.

`tests/frontend/review-photo-actions.test.mjs` exercises complete action helpers,
request ordering, duplicate clicks, failed confirmations, badge preservation,
clipboard completion and native-menu adapters.
`tests/e2e/test_review_photo_actions.py` covers real grid, Group Review, lightbox
and native-menu entry points, failed requests and retry recovery in Chromium
and WebKit.

## Resumable photo inspection

The optional side-by-side inspection panel includes every matching photo,
including burst members that the grid collapses. A photo with several matching
predictions is counted once. `rqScopeKey()` includes workspace, collection,
model, status tab, confidence, label fingerprint, deep-linked photo and the
universal filter's effective rules and visual clause. Sort changes retain the
photo anchor. The universal filter already persists its expression per workspace;
`vireo:review-view:<workspace>` remembers the additional Review controls and
the effective filter expression alongside the photo anchor. Explicit filter
deep links take precedence over that snapshot.

`vireo:review-queue:<workspace>:<scope JSON>` stores the selected photo and
per-photo inspection/follow-up, subject and normalized manual center. It never
replays flag or prediction decisions. Transfer-blocked flag choices are stored
separately as unsaved intent and displayed with an explicit discard button.
These notes are explicitly local to this browser and scope, not a durable
library-wide review ledger. Storage failure is
visible. Merely entering or navigating the queue does not count as inspection;
Mark inspected, Needs follow-up, or a successful explicit flag write does.
Decided counts catalog keep/reject flags at the last refresh; follow-up remains
independent and can overlap prior decisions.

Animal coverage includes retained and filtered candidates. Each inspection note
can reference a region, a shared region in an overlapping pair, or a visual
observation without a box. Whole-frame confirmation requires a loaded preview
and a disposition for every entry. Earlier observations remain available when
source or region evidence changes. A crop comparison identifies the selected
region and checks overlap against the previous burst frame's local selection
or catalog primary. A photo opened by ID can be inspected with zero predictions
in the unfiltered workspace view. The crop uses the chosen box's center or a manual
center in the upright, unedited source frame. It does not run or imply new RAW
analysis. A native crop is not enlarged or fitted; a narrow panel scrolls.
Source, decoded raster dimensions and decoded-to-original scale come from the
existing focus-crop response headers; cached box analysis is described as cached,
without claiming current analysis availability. Missing subjects/crop pixels
are visible and manual centering remains available with a usable full frame.

Flag changes reuse the normal undoable single-photo endpoint with
`observed_flag` and `observed_workspace_id`. The flag baseline is compared under
the existing writer lock; a stale change returns 409 and the user must refresh
before choosing again. A `workspace_busy` conflict preserves the unsaved choice
in this browser and scope, including across reloads; it never changes catalog
flags, counts as inspection, or retries automatically. Refresh and a new explicit
flag click are required once the workspace is available.

During a NAS transfer, flags and ratings save to the catalog immediately.
Undo and redo work when the next history entry is a flag or rating. Sidecar
changes follow the usual sync settings and stay queued during the copy.
An exclusive operation such as source cleanup still blocks edits.
Every filter/catalog reload invalidates in-flight
inspection responses. Response epochs also prevent a late crop from replacing
the current photo.


Archive collision reconciliation carries alternative candidates, evidence,
revision markers and identity undo/redo items onto the surviving photo before
removing the duplicate row. Identical batch snapshots collapse to one item.
Conflicting identity revisions, candidate confirmations or snapshots stop catalog
reconciliation with an explicit error and roll back its photo changes; neither
row's evidence is silently chosen or discarded. Matching uses the same taxonomy
aliases and source identities as normal species decisions. Unrelated species
and their pending writes remain independent. Review both rows before retrying.

### Identity integration audit: photo removal and collapse

All production `photos` deletes pass through `PhotoRowDeletion.delete`; its
static contract test rejects additional direct deletion sites. Identity state
and history-item photo foreign keys cascade on a genuine deletion. A survivor
mapping instead keeps live identity revisions/evidence and retargets history;
only identical batch items deduplicate. Current candidate associations are
carried from live rows, never reconstructed blindly from audit snapshots.

| Entry point | Identity integration invariant |
| --- | --- |
| `folders._fold_source_photos` / `_drop_merged_photos` | Validate both rows before copying tags; carry current candidate provenance (including redo-only history), move candidate intents and remap history before association deletion. Identity conflicts roll back the folder fold savepoint while preserving the caller's transaction. |
| `moves_merge._drop_staged_photo` | Real and intra-staged collisions validate before copying/deleting, reconcile dated keyword edits, carry compatible species, visibility and pending work, then use the shared deletion point. |
| `moves_merge._replace_phantom_target` | Apply the same identity/review/intent contract with the staged photo as survivor; genuine phantoms without a survivor cascade normally. |
| `scanner.companions._merge_companion_into_primary` / `_delete_companion_row` | Validate live identities before metadata/tag transfer; preserve candidate provenance, move and retoken candidate intents before deleting JPEG links; retain the existing scan transaction and deferred filesystem cleanup. |
| `photos.delete_photos` (also folder/trash deletion) | Map to no survivor: remove only deleted photos' live states, pending work and history items through the existing foreign keys. Other batch items remain replayable. |
| `audit.remove_orphan_rows` | Same genuine-deletion contract in the repair caller's transaction. |
| Folder relocation, `batch_update_photo_folder`, and ordinary file moves | Retain the photo ID; identity rows/history do not need reassignment. Staged collision branches above handle the cases that collapse IDs. |

A previously drained source queue does not prove the destination sidecar has
its confirmed species. Generic collapse therefore queues the retained catalog
identity for every visible survivor workspace. Relevant moved intents keep
captured-write flags but receive fresh tokens: an old-path writer cannot clear
the replacement work. Existing unresolved/candidate, homonym and distinct-revision
conflicts remain explicit refusals. Regression coverage exercises actual folder
and RAW/JPEG collapse, pending and drained queues, stale acknowledgments, shared
workspace sync/re-import, undo/redo, redo-only decisions, provenance, flags,
visibility, genuine deletion and conflict rollback.

Identity name resolution is reused only within one save, resolution replay
phase, or history batch under the writer transaction. Resolution creates or
promotes the chosen keyword before that phase begins; no cache survives into
a later service call, even in the same transaction. Live per-photo visibility,
revision and association/provenance checks still run for every item. An offline
20-photo/2,000-species regression measured full keyword scans dropping from
61/62/60/60 to 3/2/1/1 for save/resolve/undo/redo (including authoritative alias validation). Higher-rank keywords cannot
claim a candidate spelling and suppress species-only common-name fallback;
their own photo associations remain independent metadata.


Candidate aliases that share a known authoritative species identity are rejected
before photo associations, evidence, history or XMP intents change. The core save
service applies normalized-name and count validation as well as taxon validation,
so API and direct callers share the same rule. Genuinely unknown distinct names
remain valid; an existing unresolved group collapsed to one candidate by taxonomy
maintenance stays editable and still requires explicit confirmation.

Automatic RAW/JPEG pairing keeps an identity-conflicting pair separate and logs
both photo IDs with the reconciliation reason. Each attempt has a savepoint;
rollback also discards that pair's pending collection remap and deferred
filesystem actions. Unrelated pairs and the scan continue. Non-domain failures
still abort the batch, and explicit folder/archive merges retain their atomic
rejection contract. Collection rewriting stays batched across successful pairs.

Resolved collision comparisons fetch authoritative identities only for the
union of linked keyword IDs, using bounded parameter chunks and primary-key
searches. Pending-intent remapping performs no identity scan with empty candidate
names and reuses duplicate pending-name lookups only within that call.

Generic collision sidecar repair includes the survivor's actual candidate-linked
keyword names, not just the group's candidate spellings. This matches service
reconciliation and repairs carried scientific/common/source-only aliases even
when the source queue already synced and drained. Coverage includes staged,
phantom, intra-staged, folder and companion paths, visible shared workspaces,
destination sync/re-import, history/provenance, and retained higher-rank metadata.
