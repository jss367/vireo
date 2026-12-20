# Review Photo Locations page JavaScript

`vireo/templates/location_review.html` (Review Photo Locations, at
`/locations/review`) is a **module page** (`frontend-module-pages.json`; see
`vireo/static/misses/README.md` for the pattern). After the shared navbar and
the sync panel partial (`_sync_panel.html`), the template loads one entry
module:

```html
<script type="module" src="/static/location-review/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings and exports what they use.

| File | Responsibility |
| --- | --- |
| `state.js` | `state`: the review source, the options read from the URL, the group queue, candidates, the map, the assignment, and what the rendered thumbnails and candidates were built from |
| `shared.js` | The boundary with shared code: the escape helpers, `safeFetch`, `showToast`, `captureDateTime` (`VireoTime`), the lightbox (`hasLightbox`, `openLightbox`, `closeLightbox`), the sync panel (`checkPendingSync`, `openSyncPreview`), the loaded Google Maps and Leaflet objects, `setGoogleMapsCallback`, and `registerPageHooks()` |
| `format.js` | Number, date, capture-range, and distance formatting, and `distanceBetween()` |
| `source.js` | Back to Browse, `parseSource()`, the collection picker, changing review options, and pruning a deleted photo from a selection source |
| `queue.js` | The current group, its facts and recomputed metadata, the progress bar, the empty state, `renderCurrentGroup()`, and Previous/Next |
| `assignment.js` | Assignment progress, the navigation lock, deletion reconciliation, place hydration and normalization, and `assignCurrentGroup()` |
| `photos.js` | Thumbnails, the time-review sample, `splitTimeGroup()` (split and review-separately), and the lightbox preview |
| `map.js` | Loading Google Maps or Leaflet, `initMap()`, photo and candidate markers, and the Google place search box |
| `candidates.js` | Place-type tables, candidate merging, grouping, and filtering, `selectChoice()`, `renderCandidates()`, and the suggestion-mode buttons |
| `suggestions.js` | Saved-location suggestions, Google nearby search and reverse geocoding, broader areas, and the time-review saved list |
| `discrepancies.js` | GPS discrepancy review: rendering a group's photos, the selection, and keeping or correcting GPS |
| `initialize.js` | `initialize()`: applies the URL options, loads collections, config, and the map, then requests the preview; `refreshLocationReview()` |
| `gpx.js` | `bindGpxDialog()`: the Geotag from GPX dialog, whose reviewed-preview state is private to it |
| `gpx-clock.js` | Clock correction from a duration or two wall-clock readings, plus the UTC track range and match counts |
| `gpx-matches.js` | Paged matches, camera selection, corrected times, and comparison with uncorrected points and saved places |
| `gpx-map.js` | The optional route map and focused comparison of a track position with a saved place |
| `events.js` | `bindRenderedMarkup()`: the delegated listeners on the thumbnail strip and the candidate list |
| `boot.js` | The entry module: binds the template's `data-location-on` controls, the rendered-markup listeners, the GPX dialog, every control bound by id and the `lightbox:photodeleted` listener, calls `initialize()`, and registers the page hooks |

## State

Page state is the one exported `state` object in `state.js`; files write its
fields, since a module cannot reassign another module's binding. `state` reads
the URL when the module is evaluated. During initialization, `parseSource()`
looks up a Browse selection in `sessionStorage` using both the active
workspace and the token in the URL. Each tab keeps its 12 most recent
selections with their own return addresses. A missing or expired token
stops the review, including in modes that otherwise default to all photos.

Nothing the page declares is a global. The Leaflet loader's promise is private to `map.js`, and
the GPX dialog's reviewed preview is private to `bindGpxDialog()`.

## The shared-code boundary

Page files reach the navbar, the lightbox, `vireo-utils.js`, `VireoTime`, the
sync panel and the map scripts only through `shared.js` (ESLint's `no-undef`
fails on a bare `showToast`). Its forwarders look the global up at call time,
so a browser test that replaces `window.safeFetch` or `window.showToast` is
the one called, and `hasLightbox()` and `closeLightbox()` keep the `typeof`
guards for a lightbox that is not there.

Google Maps and Leaflet are loaded on demand by `map.js`. Code that runs on a
Google map takes the API from `googleMaps()` (`var google = googleMaps();`),
and code that runs on a Leaflet map from `leaflet()`; the loaders use
`googleMapsIfLoaded()` and `leafletIfLoaded()`, which return undefined until
the script has run. The Maps script calls back a global by the name in its URL
(`&callback=_gmapsCallback`), so `setGoogleMapsCallback()` makes the page's
one `window` write (`sharedWrites`); Browse and Keywords set the same name for
their own loaders.

The sync panel stays classic: its deferred scripts sit before `boot.js` in the
document, so `checkPendingSync` and `openSyncPreview` exist when the page
calls them. The sync panel calls nothing on this page by name; it registers
its own `runSync` page hook.

The other direction: the navbar's undo/redo calls two page functions, which
`boot.js` hands to `registerPageHooks()` (`vireo-page-hooks.js`), the page's
`pageHooks` in `frontend-module-pages.json`:

- `beforeHistoryChange` refuses an undo or redo while an assignment is in
  flight or a partial batch is waiting for retry.
- `afterHistoryChange` rebuilds the queue with `refreshLocationReview()`.

## Load order

Module scripts are deferred: `boot.js` runs after the document is parsed and
before `DOMContentLoaded`, after the navbar's module entry and the sync
panel's deferred scripts, which come first in the document. The browser
evaluates the imported modules first; they only declare functions and
initialize passive state (`state`, and the place-type tables in
`candidates.js`), so the import cycles between them are safe. Boot then:

1. binds the template's `data-location-on` controls (`bindLocationMarkup()`),
   the delegated listeners for rendered markup (`bindRenderedMarkup()`), and
   the GPX dialog (`bindGpxDialog()`),
2. binds the controls it looks up by id and the `lightbox:photodeleted`
   listener, in a fixed order,
3. calls `initialize()`,
4. registers the page hooks.

A new file is loaded by importing it from the file that uses it; a file
nothing imports never runs (`test_module_pages.py` fails on one).

## Markup and events

The template carries no `on*=` attributes. The two Review queued metadata
changes buttons name their handler in `data-location-on="click:openSyncPreview"`,
which `boot.js` binds from its `LOCATION_HANDLERS` table (an unknown name
throws). Every other template control is bound by id in `boot.js`.

Rendered markup carries data attributes, read by the delegated listeners in
`events.js`:

- `#locationReviewThumbnails`: a click on `[data-photo-id]` or
  `[data-gps-preview]` opens the photo preview, and one on
  `[data-split-before]` or `[data-review-separately]` calls
  `splitTimeGroup()`; a change on `[data-gps-select]` updates the GPS
  discrepancy selection; an image marked `data-hide-on-error` is hidden when
  it fails to load (the `error` event does not bubble, so that listener
  captures).
- `#locationReviewCandidates`: a click on `[data-candidate-index]` selects
  that candidate.

A click acts on what the markup on screen was built from, not on what the
queue holds by then: the render functions record the group in
`state.thumbnailGroup` and the candidate list in `state.renderedCandidates`,
and the listeners read those.

## Tests

`tests/e2e/test_location_review.py` drives the page through its controls and
stubs `window.safeFetch`, `window.showToast`, Leaflet and the Google Maps
script (whose stub calls `window._gmapsCallback()`). A test that needs module
state imports it with `tests/e2e/module_pages.py`'s `import_page_modules()`
(`pageModules.state.state.groups` in `test_history_coverage.py`).

## Guards

Keep these ordering and locking rules intact when changing this code:

- `renderCurrentGroup()` bumps `state.renderToken`. Saved and Google
  suggestion responses (`loadSavedSuggestions`, `loadGoogleSuggestions`,
  `finishSuggestionRender`) for an older token are dropped, so a slow lookup
  can't paint candidates onto the next group. Google suggestions load once
  per group (`state.googleCandidatesLoaded`).
- `state.isAssigning` (a batch is in flight) and
  `hasPartialAssignmentProgress()` (a batch failed after committing some
  chunks) lock everything that would change the group or the choice: source
  and option changes, Skip, Previous/Next, suggestion modes, split and
  review-separately, choosing a different candidate, and opening the
  lightbox. Any new control that changes the group or the choice must check
  both.
- `renderCurrentGroup()` sets `state.assignment` to null. Never call it while
  a partial assignment is pending, or Retry would resubmit chunks that are
  already committed. The `lightbox:photodeleted` handler in `boot.js` updates
  the group quietly in that case.
- `assignCurrentGroup()` snapshots the group's photo ids into
  `state.assignment.photoIds` and tracks sent ids in `processedIds`. Each
  chunk is rebuilt from set membership, and `reconcileAssignmentForDeletion()`
  removes a deleted id from the snapshot so a retry can't 404 the batch.
- Assigning and resolving discrepancies close an open lightbox first, so a
  delete there can't reset the assignment mid-batch.
