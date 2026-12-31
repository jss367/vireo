# Map page JavaScript

`vireo/templates/map.html` (Map, at `/map`) is a **module page**
(`frontend-module-pages.json`; see `vireo/static/misses/README.md` for the
conventions). The template loads Leaflet and Leaflet.markercluster from unpkg
as deferred classic scripts, then one entry module:

```html
<script defer src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script defer src="https://unpkg.com/leaflet.markercluster@1.5.3/dist/leaflet.markercluster.js"></script>
<script type="module" src="/static/map/boot.js"></script>
```

| File | Responsibility |
| --- | --- |
| `state.js` | The `state` object: the map and its marker cluster group, the legend element, species colors, the markers by photo id, the active photo, the sidebar's photos and virtual-list bookkeeping, the deep link's photo, the Browse selection, and the load epoch |
| `shared.js` | The boundary with shared code: Leaflet (`leaflet()`), the filter bar (`filterBar()`), `safeFetch`, `showToast`, `captureDateTime`, `escapeHtml`, `escapeAttr`, `photoThumbnailUrl` |
| `container-size.js` | `createMapWithContainerResize`: a Leaflet map that re-measures its container when the bottom panel resizes it |
| `leaflet-map.js` | `createMap()` (tile layers, layer switcher, marker cluster group) and the `mapView()` / `markerGroup()` accessors |
| `species.js` | The species color palette, `assignSpeciesColors`, `getSpeciesColor`, and the circle marker icon |
| `legend.js` | The species legend control: `addLegend()` and `updateLegend()` |
| `format.js` | `buildStars` and `formatDate`, shared by cards and popups |
| `sidebar.js` | The virtualized photo list, `setActiveCard`, `openPhotoMarker`, and the scroll listener |
| `cluster-preview.js` | The thumbnail preview shown while the pointer is over a cluster |
| `markers.js` | A photo's marker and popup, and `renderPhotoMarkers`, which adds markers in batches |
| `images.js` | The capturing `error` listener that hides thumbnails that fail to load |
| `selection.js` | Selection mode (`?source=selection`): reading the Browse selection, its scope label, and the POST request for it |
| `status.js` | `mapStatusHtml`: the status line's text for a `/api/photos/geo` response |
| `gps-review.js` | GPS jump comparison and correction for a saved Audit finding |
| `gps-stuck.js` | Choosing a location for photos that repeat an old position: a tagged place, typed coordinates or a click |
| `gps-correction.js` | Saving or restoring a correction, then following the finding into a new report |
| `gps-pins.js` | The labeled pins both GPS reviews draw |
| `focus.js` | The notice for a `?photo_id=` deep link to a photo the map cannot place |
| `loading.js` | `loadPhotos()`: the request, then markers, sidebar, legend and status line |
| `boot.js` | The entry module: reads the URL, builds the map and legend, binds the listeners, and starts the filter bar |

The page registers no page hooks and writes no `window` globals.

## State

Page state lives in the exported `state` object in `state.js`; other modules
write its fields. `state.map` and `state.markers` are null until `createMap()`
runs. Code that draws reads them through `mapView()` and `markerGroup()`,
which throw if the map has not been created.

## The shared-code boundary

`shared.js` is the only file that reads globals: Leaflet's `L`, the filter
bar's `VireoFilter`, `VireoTime`, and what `vireo-utils.js` and the navbar's
bridge publish. `leaflet()`, `filterBar()`, `safeFetch` and `showToast` look
the global up on each call, so a test that replaces Leaflet or `safeFetch` is
the one called, and `loadPhotos()` keeps its checks that the filter bar and
its optional methods exist.

## Load order

Deferred classic scripts and module scripts run in document order once the
document is parsed. The navbar's entry module comes first, so a slow CDN does
not hold up the navbar; then the filter bar's scripts, both Leaflet scripts,
and `boot.js` last. Leaflet has therefore run before any page code, and every
element the page looks up exists. Importing a page module only declares
functions and passive state; nothing touches Leaflet or the DOM until
`boot.js` calls it.

`boot.js` creates the map and binds the broken-image and sidebar scroll
listeners. A link from Audit (`?gps_job=…&jump=…`) opens the indexed finding
in that saved GPS report, preserving the Library review. It bypasses the
filter bar and library query. The saved camera positions stay visible after
a correction. Only a current report can offer a repair. A repair starts a
new GPS check and follows the same evidence key into the new report.

For regular map visits, startup reads the deep link or Browse selection,
adds the legend and cluster previews, and registers a `DOMContentLoaded`
listener to start the filter bar. It calls `loadPhotos()` when
`VireoFilter.init()` settles, whether it resolved or rejected.

`boot.js` runs before `DOMContentLoaded`, so that listener always fires. If
the CDN does not deliver Leaflet, `leaflet()` throws `L is not defined` from
`createMap()`, nothing after it runs, and the status line stays at
"Loading...". The user-first Map scenario
(`vireo/testing/userfirst/scenarios/map_geo.py`) recognizes that message as a
CDN outage.

## Rendered markup

Sidebar cards and the legend title bind their click listeners when they are
built. Images are rendered as markup with `data-if-broken="hide"` (sidebar
cards and the cluster preview: keep the space, hide the image) or
`data-if-broken="collapse"` (marker popups: take the image out of the
layout). An image's `error` event does not bubble, so `images.js` listens on
`document` in the capture phase, which also reaches the popups Leaflet builds.

## Guards

Keep these intact when changing this code:

- `loadPhotos()` bumps `state.loadPhotosEpoch` and drops a response, a marker
  batch or a failure whose epoch is no longer current. Without it a slow
  request can overwrite the markers, sidebar and total of a newer one while
  the filter chips show the newer rules.
- `state.requestedPhotoId` is taken and cleared by the first `loadPhotos()`.
  That one request skips the filter bar's rules, so a saved rule cannot hide
  the photo a deep link asks for; later filter changes load normally.
- When a deep link's photo cannot be plotted, the response has no photos and
  an `unplottable_focus`. The page shows the notice from `focus.js` and never
  the rest of the library. Every load hides a notice left by an earlier one.
- The status line says what is on screen: `mapStatusHtml()` is written only
  after `renderPhotoMarkers()` finished for the current epoch, and it is
  skipped when a deep link's photo has no marker among the photos returned.
- A Browse selection travels in a POST body (`fetchMapSelection`), and its
  status line accounts for every selected photo the map leaves off.
- `renderPhotoMarkers()` adds at most 100 markers per frame and the sidebar
  renders only the cards in view, so a large library does not block the page.

## Tests

`vireo/tests/map_focus.cjs` unit-tests `describeUnplottableFocus`. Browser
tests (`tests/e2e/test_map_deep_link.py`, `test_map_panel_resize.py`,
`test_map_controls.py`) read `state` and call `loadPhotos()` through
`import_page_modules(page, 'map', [...])` in `tests/e2e/module_pages.py`.
Most replace Leaflet with `tests/e2e/leaflet_stub.py`; the panel-resize and
controls tests run the vendored Leaflet with a small stand-in for the cluster
plugin.
