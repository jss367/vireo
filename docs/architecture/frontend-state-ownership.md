# Frontend state ownership

The browse page and shared navbar are being split by responsibility. Each
controller's factory builds one state record, never hands it out, and exposes
frozen methods bound to it; the functions that read and write the record sit
beside the factory and take it as their first argument. Loading a controller
script defines its factory without registering listeners or starting requests.
No build tool or framework is required.

| Controller | Owns | Receives from its host |
| --- | --- | --- |
| `VireoBrowseCompare` in `static/vireo-browse-compare.js` | Selection snapshot, pair navigation, zoom and pan, request generations, original-image probes, Escape token and interaction listeners | `open(ids)`, `findPhoto(id)`, `fetch`, `showToast`, and the browser window/Keymap |

Library holds the active view and selection in `static/library/boot.js`.
When a user opens Compare, Library passes a snapshot of the selected IDs.
Compare never reads or changes the page's selection globals. Closing it invalidates
pending results, detaches listeners and image callbacks, clears dragging, and
balances its Escape token and scroll lock. Reopening installs one set of listeners.

The Library stores the current view per browser tab. `static/vireo-library-links.js`
maps pages to Library tools. The navbar lists pages that follow the current
view separately from pages such as Audit that run across the library.

`tests/e2e/test_frontend_controllers.py` loads complete modules against real browser
DOMs with controlled asynchronous dependencies. It covers stale responses,
selection snapshots, close/reopen cleanup, and the real template entry points.
Existing Compare and Library navigation journeys cover ordinary interactions.

Remaining responsibilities include browse query/pagination, selection and
inspector panels, and the lightbox's editor state. Further extractions should
move state and lifecycle together, inject dependencies, and replace cross-owner
writes with methods. Avoid introducing a shared mutable state bag or exporting
private variables just to preserve their old names.

## Library grid requests and selection

`static/library/boot.js` coordinates the view, requests, paging, and selected
photo IDs. `grid.js` handles keyboard and pointer interactions. When changing
membership, revalidate checked photos against the current view before applying
an action. Closing Inspect reconciles the grid with the last displayed photo.
Old `/browse` bookmarks redirect to `/library` with their query string intact.

## Lightbox navigation and loading

`VireoLightboxSession` in `static/lightbox/session.js` owns requested and displayed
photo identity, navigation generations, initial-load handoff callbacks, source-swap
timers and image listeners, and the adjacent/original preload cache and queue.
Its factory is inert and returns frozen methods bound to one private state record;
`session-requests.js` and `session-preloads.js` hold the functions that work on it.
`lightbox/state.js` constructs the
shared instance with callbacks for source URLs, geometry, cached metadata and the
page's navigation list. Viewport state belongs to `VireoLightboxViewport`;
rendering and editing state stay with their existing owners.

`begin(photoId)` retires the previous photo's pending callbacks and returns an
opaque request token. Metadata and image completions must check `isCurrent(token)`;
`commit(token)` advances the displayed identity only for the current request.
`close()` invalidates tokens, detaches owned handlers, cancels timers and returns
the last displayed photo so Browse reconciles to what the user actually saw.
Closing and reopening the same photo never revalidates an old request.

Preloads already transferring or decoding retain their slot and estimated bytes
until they settle, even after navigation or close removes them from the cache.
Retired bitmaps are then released; only an open session may resume the queue.
`preloadStatus()` returns frozen diagnostic values without exposing Image objects,
callbacks or writable caches. Constructor options allow controlled browser and
preload-limit dependencies in tests.

The navigation list remains page-owned and live: Browse appends/prepends pages to
it and deletion reconciles it with the grid. The session reads it through the
injected `photos()` callback. This extraction does not change that list's identity
or move viewport, edit-save, flag or upload ownership into the session.

`vireo/tests/lightbox_session.cjs` exercises the complete controller with controlled
images and timers. Browser tests cover real navigation, metadata and image races,
source fallback, preload budgets, and page integrations.

## Lightbox viewport

`VireoLightboxViewport` in `static/lightbox/viewport.js` owns zoom, pan, fit and
native scale, deferred 1:1 intent, per-photo saved views and eye-alignment anchors.
It also owns zoom controls, wheel and drag listeners, its resize timer and the
wrap's `ResizeObserver`. Its state is one private record, worked on by the
`viewport-*.js` modules (geometry, zoom, zoom control, saved views, interaction).
`lightbox/state.js` injects current photo geometry, source
selection callbacks and eye metadata. The factory also accepts controlled browser
dependencies for tests. Source loading still belongs to the session and loader;
the viewport requests source changes through callbacks rather than changing their
state directly.

The factory is inert. `beginPhoto(id, options)` copies restoration intent, retires
dragging and pending resize work, and attaches listeners once. Navigation leaves
the outgoing bitmap's transform frozen until the loader commits the incoming
image and applies the pending view. A resize during that transition defers layout
and source selection until the handoff completes. Closing detaches listeners,
disconnects the observer and cancels deferred work. Callbacks from an earlier open
cannot act on a reopened viewport. Saved views survive close/reopen; returned
views are copies, and diagnostic snapshots are frozen.

Page and template controls call methods on `vireoLightboxViewport`; they do not
write zoom or restoration variables. `controls.js` retains the existing button
entry points as thin adapters. The complete-controller browser tests in
`tests/e2e/test_frontend_controllers.py` cover cursor anchoring, saved-view
isolation, close/reopen cleanup, navigation/resize deferral and cancellation of
late eye alignment after manual panning. Existing lightbox journeys cover source
fallback, native zoom, edits, navigation and page integrations.
