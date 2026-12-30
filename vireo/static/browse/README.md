# Browse page JavaScript

`vireo/templates/browse.html` (Browse, at `/browse`) is a **module page**
(`frontend-module-pages.json`), like Misses: its scripts are ES modules, not
classic scripts sharing page globals. The template loads one entry module
after the shared navbar, the filter bar and the classic helper scripts it
uses:

```html
<script type="module" src="/static/browse/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings and exports what they use. No bundler
is involved.

| File | Responsibility |
| --- | --- |
| `state.js` | Photo data, scope, sidebar and panel load generations, stack caches, colour labels, `browseLimits`, `PREDICTION_COLLAPSE_AT`, and cache helpers |
| `shared.js` | The boundary with shared code: every navbar, lightbox, filter-bar, sync-panel and classic-helper global the page uses, and `registerPageHooks()` |
| `markup.js` | The `data-browse-on` handler table and `bindBrowseMarkup()` (see Markup below) |
| `boot.js` | The entry module: composing the filter bar's row, binding the markup and the compare overlay, registering the page hooks, bootstrap, the folder-health subscription, infinite scroll, and the photo deep link (one `BrowsePhotoDeepLink` record per attempt; `deepLinkStop` says whether a folder-health refresh or a newer selection has taken the page over) |
| `config.js` | The `/api/config` read (`_cfgPromise`), shortcut defaults, `applyBrowseConfig` |
| `loading.js` | The loaded window, paging, `loadPhotos`, `resetAndLoad`, filter changes. A reload and an in-place refresh each carry their working state in one record (`BrowseReload`, `BrowseWindowRefresh`) passed to the steps that run them |
| `window-requests.js` | Private grid-request ownership; claims invalidate previous callbacks, observations follow the current dataset |
| `grid.js` | Grid rendering, appending and prepending pages, card refreshes, and the message an empty grid shows: no match for the filters, every photo offline, or an empty library |
| `cards.js` | Card markup: fields, badges, colour labels, detection boxes |
| `stacks.js` | Burst stacks: membership, badges, trays, cover reconciliation |
| `anchors.js` | Keeping the selected photo or viewport in place across reloads |
| `scroll.js` | Infinite scroll (`observer`, `infiniteScroll`) and keeping the focused card visible |
| `selection.js` | Click, range, select all and clear workflows, `getActiveSelection`, and selection UI effects |
| `selection-state.js` | Private focus, batch membership, range anchor, click snapshots and pending selection ownership |
| `pagination.js` | Private page range, page size, totals, readiness and loading ownership |
| `keyboard.js` | Shortcuts and arrow-key navigation |
| `lightbox.js` | Opening the shared lightbox from the grid and reconciling its events |
| `../species-evidence/forms.js` | Per-species evidence display and editing, including supporting-frame links |
| `detail.js` | The single-photo detail panel, metadata, the summary panel, undo/redo |
| `histogram.js` | RGB histogram and near-clipping feedback sampled from the current detail preview, refreshed on image loads and source changes |
| `edit-actions.js` | Detail-panel edits and the batch inspector |
| `location.js` | Detail-panel location editing (Google Places, keywords, EXIF suggestion) |
| `photo-pins.js` | Open the shared photo pin editor for the Browse selection and refresh the grid after a save. |
| `../photo-pins/editor.js` | Manual coordinate entry, selection across pages, and pin removal. Writes use the original preview and the server rechecks it before saving. |
| `../photo-pins/map.js` | On-demand Leaflet street and satellite maps, click placement, and dragging. Closing the dialog discards pending map loads. |
| `batch-bar.js` | The floating batch bar (`batchBarTiming`) |
| `batch-actions.js` | Batch edits over the selection |
| `best-batch.js` | Opening the selection in Best Batch |
| `selection-panel.js` | The multi-selection panel: paste edits, compare, keyword and wildlife state |
| `selection-panel-state.js` | The selection panel's row snapshots (`selectionPanel`) |
| `selection-panel-events.js` | The panel's delegated action listener (`bindSelectionPanelActions`) |
| `prediction-panels.js` | Prediction panel actions for detail and selection views with rows shared by Library, `afterHistoryChange` |
| `panel-requests.js` | Request lanes for the panels (`panelRequests`, below) |
| `panel-loaders.js` | The typed panel loaders (`panelLoaders`, below) |
| `sidebar-folders.js`, `sidebar-keywords.js`, `sidebar-collections.js` | The three sidebar trees and their loaders |
| `collection-editor.js` | Refresh and focus after using the shared collection rule editor |
| `folder-health.js` | Refreshing Browse when folder health changes |
| `calendar.js`, `view-controls.js`, `layout.js` | The calendar heatmap, the view controls, the resizable panes |
| `context-menus.js` | Right-click menus for cards, folders and collections, plus the clickable Kept Locally badge menu; retained import folders open the existing NAS transfer controls through `vireo:show-pending-archive` |
| `export.js` | The export modal, offline copies, full-resolution preparation |
| `keyword-autocomplete.js` | Keyword autocomplete for the keyword inputs |

## State

`selection-state.js` exports `selection`, a frozen API over private focus,
batch membership, the range anchor and pre-double-click snapshots. Use
`selectSingle`, `selectBatch`, `toggle`, `extendRange` and `clear` for selection
transitions. `batchIds` is a live iterable view with `size`, `has` and `forEach`;
it exposes no backing Set or mutators. `ids()` returns a copied action snapshot.
`beginSelectAll()` returns a predicate invalidated by subsequent selection
changes, including changes made outside the click handler.

`pagination.js` exports `pagination`, which owns page size, first/next page,
totals, dataset readiness and the loading mutex. Its properties are read-only.
`place`, `append` and `prepend` publish a coherent window; `setTotals` preserves
item and underlying-photo counts separately. `beginLoad()` returns an idempotent
completion that can release only its own load. `cancelLoad()` retires a replaced
load. `reset()` resets page metadata while preserving a setup load, as required
by photo deep links.

Photo rows, scope and render caches remain in `state.js`. The photo array's
identity still matters to the shared lightbox and is preserved when extending
or refreshing a loaded window. Test tuning knobs remain separate small exported
objects such as `browseLimits`, `batchBarTiming` and `infiniteScroll`.

Grid-request ownership lives in `window-requests.js`, which imports no page
modules. Dataset replacements call `claimBrowseWindow()`; selection, stack and
paging requests call `observeBrowseWindow()`. Both return a predicate to check
after asynchronous work before rendering or releasing a load. The owner is
private and cannot be reset through `state`. `browseWindowSequence()` exposes
only the monotonic sequence needed by server-side search cancellation.

## The shared-code boundary

Page files never reach for shared globals directly (ESLint's `no-undef` fails
on a bare `showToast`); they import them from `shared.js`. Its function
forwarders look the global up at call time, as the classic page did, so a
shared function replaced at runtime (tests stub `window.safeFetch` and
`window.showToast`) is still the one called; controller objects and pure
helpers are bound once. Values the navbar owns are read through getters
(`lightboxSession()`, `editNav()`, `nativeMenuPhotoIdsOverride()`, ...). The
three window writes Browse makes are latches shared scripts own, listed as
the page's `sharedWrites` and made only from `shared.js`: the native menu's
photo override, the navbar's keyboard shortcut config, and the Google Maps
callback name the Maps script calls.

The other direction: `boot.js` registers the functions the shared navbar and
lightbox call (the native menu's photo commands, the lightbox's
rating/flag/label/export menu and Delete, undo/redo) with
`registerPageHooks()`, which hands them to `Vireo.registerPageHooks`; see
`vireo/static/vireo-page-hooks.js` and `types/page-hooks.d.ts`. It also
registers the export modal's callbacks (`applyExportPreset`,
`updateExportPreview`, `buildExportPreflightRequest`, ...), which the shared
`vireo-export-presets.js` and `vireo-export-collisions.js` call on Browse and
the Photo Editor alike. These names are the page's `pageHooks` in
`frontend-module-pages.json`.

## Markup

No markup carries an inline `on*=` handler. Each control names its handlers
in `data-browse-on="event:name"` (several space-separated pairs allowed), and
its arguments in data attributes: `data-browse-arg` for the template's
constants (`setFlag` with `rejected`), `data-id`, `data-cover-id`,
`data-rule-path` and the like for rendered rows. `bindBrowseMarkup(root)`
attaches each handler to the element itself, as the inline handler was, so it
runs at the same point in the event's path; an element is bound once, so
code that renders markup into a container binds that container right after
(`bindBrowseMarkup(grid)`). `boot.js` binds the document once.
`vireo/tests/test_browse_modules.py` holds the handler table to the names the
markup uses. The comparison overlay (`_photo_compare.html`, shared with Cull)
uses `data-compare-control`, bound by `VireoBrowseCompare.bindControls`.

## Load order

The shared `vireo-utils.js` script shows the startup notice at
`DOMContentLoaded` if the entry module never cleared `data-startup-fallback`.
The marker covers script loading and synchronous setup only. Pending catalog
requests can take longer, and their own error handlers show the same notice.

The Manage videos dialog is `../videos/dialog.js`, shared with the Library.
`boot.js` loads it through `videoDialog()` in `shared.js`, dynamically, so the
photo grid can start even when the dialog is unavailable. `media-grid.js` owns the mixed grid and
the video-only empty state. Commands to open the dialog wait for its module.

Module scripts are deferred: `boot.js` runs after the document is parsed,
after the deferred classic scripts before it, and before `DOMContentLoaded`.
The imported modules evaluate first, dependencies before dependents. Their
top-level code only declares, builds controllers (dialogs, the folder
browser, the panel loaders, the compare controller), and registers listeners
that no other Browse module also registers on the same target and event, so
their evaluation order does not change listener order. Import cycles between
them are safe because no module calls an import while it is being evaluated.

## Tests

Browser tests reach the page's modules through `tests/e2e/module_pages.py`:
the `page` fixture publishes every Browse module as `pageModules.<file>`
(camelCased: `pageModules.selectionPanel`) and the state object as
`browseState` after each navigation to Browse. Browser tests read the owners through `pageModules.selectionState.selection`
and `pageModules.pagination.pagination`. Node UI fixtures load the complete
owner implementations into their isolated VM contexts.

## Panel requests

Panel request ownership is private to `panel-requests.js`, exported as
`panelRequests`:

| Lane | Owner |
| --- | --- |
| `keywords` | Multi-selection keyword suggestions in `selection-panel.js` |
| `predictions` | Multi-selection predictions in `prediction-panels.js` |
| `detailPredictions` | Single-photo predictions in `prediction-panels.js` |
| `predictionPhotos` | The prediction row's Show photos action |
| `wildlife` | Multi-selection wildlife inclusion state |

`lane.begin(key)` returns a request with `isCurrent()` and `fail()`. Repeating
the same key returns `null`, both during a request and after success. A current
failure releases the key so the same selection can retry; a stale failure
cannot clear a newer request's cache. Omit the key when every call should
supersede the previous one.

After each asynchronous read, check `request.isCurrent()` before changing
the panel. In a catch block, `request.fail()` returns true only for the current
request. `lane.invalidate()` drops pending results and cached selections;
call it when leaving a panel or when a mutation changes its data.

The Show photos action also captures `predictions.observe()` so a selection
change invalidates a pending lightbox open. It checks both owners between
500-photo batches. Single-photo predictions are invalidated when loading a
different detail view or entering batch mode. These lanes govern reads and
rendering; they do not cancel writes or server-side work.

Request races are tested against the actual controllers in
`vireo/tests/browse_panel_requests.cjs`, run by pytest's browser state tests.

## Panel loading and Retry

`/static/vireo-panel-loader.js` owns the read lifecycle; `panel-loaders.js` wires
typed instances for selection keywords, selection predictions, and single-photo
predictions, exported as `panelLoaders`. Existing `loadSelectionKeywordSuggestions`,
`loadSelectionPredictions`, and `loadDetailPredictions` entry points forward to
these instances so their callers retain the same API.

A current failure shows a named Retry button inside that panel. The controller
owns a private copy of the failed input and an observation of its request lane
after failure. Retrying requires both that observation and the current selection
or photo to match; changing or invalidating the panel retires its retry. Starting
a retry immediately removes the old action, paints loading, and clears stale
row state. Keyboard focus moves to the container while it loads, without a late
response moving focus back from another control.

Panel ownership uses `getBrowseSelection()`, which reads the actual grid selection.
`getActiveSelection()` additionally honors temporary native-menu action targets;
that override must not cause a still-current panel response to be discarded.

The loader and its Browse wiring use strict type, undefined-name, and unused-name
checks. The selection response fields are typed; nested detail prediction payloads
remain opaque at the legacy renderer boundary. Browser recovery tests in
`tests/e2e/test_browse_panel_retry.py` run in Chromium and Mac WebKit CI.

## Releasing cached originals

**Local storage** in the photo menu shows how many selected photos a release
covers. The folder menu includes visible subfolders. Storage can release cached
originals for the entire library.

`/static/vireo-release-originals.js` requests a count and size estimate from
`/api/storage/release-preview` before confirmation. The estimate uses catalog
records. The `release-local-originals` background job checks readable source
files before removing managed original, companion, and XMP copies. Source
images must match the cached size and modification time. Missing or changed
source images retain their copies, with reasons in the job details. A newer
source XMP is allowed; a missing source XMP retains its cached snapshot.
Other generated assets, photo metadata, and processing results remain intact.

Release and preparation share the per-photo preparation guard. Release checks
the selected source identity again under a catalog writer transaction before
removal, and pauses or cancels between photos. Results show how much space
was freed and how many copies were released or kept. They also count photos
without cached copies, failed checks and photos still unchecked.

## Selection-panel state and actions

`selection-panel-state.js` owns the keyword and prediction row snapshots in
`selectionPanel`. Keyword ids and prediction row indexes resolve
through this store; photo-id arrays are copied and frozen. Starting a new
suggestion request, leaving batch mode, or exceeding the selection cap clears
the old rows immediately. Prediction resets also retire the payload used by
Show more, while keeping the user's expanded/collapsed viewing preference.

`selection-panel-events.js` binds one delegated click listener to
`#selectionPanel` through `bindSelectionPanelActions()`, called from `boot.js`
before bootstrap. Rendered buttons carry `data-selection-action` and a keyword id or
prediction row index. Species names and photo-id arrays stay in the store.
The listener ignores disabled buttons, detached elements and missing rows.
Rebinding is safe and does not install a second listener.

`selection-panel.js` renders keyword and wildlife controls and applies their
changes; `prediction-panels.js` renders prediction controls and performs their
actions. Existing grid selection and single-photo detail state still live in
`state.js`; these are separate from the batch panel's row snapshots.

## Dialog focus and keyboard lifecycle

Collection editing, batch keyword entry, and batch collection selection use
`VireoDialog.create(overlay, {initialFocus, onDismiss})` from
`/static/vireo-dialog.js`, a classic script loaded before the page's modules.
The templates provide `role="dialog"`, `aria-modal`, and a title via
`aria-labelledby`. The controller moves focus inside on `open()`, recomputes
the Tab order as controls change, makes the background inert, and restores the
opener on `close()`. It preserves pre-existing inert state and uses Keymap's
shared Escape stack and scroll locks, including when managed dialogs stack.

Each owner's `onDismiss` calls its normal hide/cleanup function, which calls
`close()`. Save, Cancel, Escape, and other close paths must use that same function;
removing the `open` class directly would leave focus/inert/scroll state behind.
`open(returnFocus)` accepts an explicit opener for actions that fetch data before
opening and for pointer clicks (WebKit may not focus the clicked button). Focus is
synchronous, so no delayed callback can steal it after closing.
Existing batch collection choices are native buttons with `aria-pressed` state.

The lifecycle follows the [W3C modal dialog pattern](https://www.w3.org/WAI/ARIA/apg/patterns/dialog-modal/).
Real-DOM and Browse integration regressions live in
`tests/e2e/test_dialog_accessibility.py` and run in the Linux/Windows Chromium and
Mac WebKit PR browser gate.
