# Shared photo lightbox

The lightbox is a set of ES modules in this directory, part of the shared
navbar's module graph: `vireo/static/navbar-boot.js` imports every one of them
(see CLAUDE.md, "`_navbar.html`"). Each file imports what it uses from its
siblings and from the navbar modules, and exports what they use. The session
controller encapsulates navigation identity and asynchronous loading resources.
The viewport controller owns zoom, pan, saved views and interaction lifecycle.

| File | Responsibility |
| --- | --- |
| `shared-state.js` | `lbState`, the lightbox state more than one module writes (imports nothing, so it evaluates first) |
| `session.js` | `VireoLightboxSession`: factory owning photo identity, request tokens, load callbacks, timers and preloads |
| `session-requests.js` | The session's request tokens, source-swap timer, image listeners and initial-load handoff |
| `session-preloads.js` | The session's adjacent-photo and original preload cache and queue |
| `viewport.js` | `VireoLightboxViewport`: factory owning viewport geometry, saved views, eye alignment, zoom controls and interaction listeners |
| `viewport-geometry.js` | The viewport's layout box, fit and native scales, transform and pan clamp |
| `viewport-zoom.js` | Anchored zoom, the source tier a zoom needs, deferred 1:1 and the zoom commands |
| `viewport-zoom-control.js` | The zoom limit, slider mapping, badge and popover |
| `viewport-views.js` | Per-photo saved views, the view restored after navigation, and eye alignment |
| `viewport-interaction.js` | What a new photo inherits, the wheel, drag and resize listeners, and close |
| `state.js` | Controller wiring (`vireoLightboxSession`, `vireoLightboxViewport`, `lbViewportHost`), shared render/edit caches, and read-only guards |
| `curation.js` | Species representatives and highlights |
| `edits.js` | Render URLs, RAW/JPEG source selection, saved edit recipes, and render refreshes |
| `details.js` | Persistent sidebar and section visibility, camera, location, keyword entry, analysis and eye inspection |
| `identification.js` | Photo summary, legacy photo-level review and refreshing the viewer after a save |
| `inspector.js` | Subject selection, identification requests, write guards and targeted undo |
| `inspector-frame.js` | Verified original crops, numbered markers and subject zoom |
| `inspector-view.js` | Evidence, species search and per-subject decision forms |
| `ratings.js` | Visible star rating, pending writes and confirmed per-photo values |
| `flags.js` | Confirmed, pending, and provisional review flags |
| `overlays.js` | View-menu preferences (`lbOverlays`), detections, eye markers, and masks |
| `crop.js` | Crop-editor interaction and saves |
| `../photo-viewer/fullscreen.js` | Pointer, keyboard and temporary toolbar behavior shared by Library and Inspect |
| `navigation.js` | `openLightbox` (the steps of opening a photo, in order), arrow navigation, edit-cache refresh, and fullscreen |
| `open-image.js` | The incoming photo's first image: the handoff of visible identity and viewport when it decodes, and source fallbacks when it fails |
| `open-detail.js` | The incoming photo's detail request: pair, recipe, geometry, flag and overlays |
| `controls.js` | Zoom button adapters, closing, and context menus |
| `delete.js` | Deletion confirmation, job progress, and lightbox reconciliation |
| `inat.js` | iNaturalist upload/export queues, modal lifecycle and return from the editor |
| `inat-duplicates.js` | Possible duplicates among existing observations, rechecked as the details change |
| `inat-preview.js` | Original and outgoing previews, automatic edit selection and retry |
| `keyboard.js` | Lightbox keyboard handling (`bindLightboxKeyboard()`) and the shortcut helpers |
| `source-loading.js` | Image-load status (`lbDetailStatus`), source selection and source-tier presentation |

## Viewing photos

The same controls open from every page. **Details** (I) toggles the sidebar
and **H** toggles the interface. **F** shows just the photo in fullscreen.
Move the pointer to an edge to reveal the controls temporarily, or press
**F** or **Escape** to restore the previous layout. The sidebar and each disclosure remember their
state in local storage. On narrow displays the sidebar sits below the image.
The photo viewport owns the remaining space, including the detection overlays.
**Eye** uses the existing eye tracking and actual-size zoom. **Edit** takes
the current image and navigation order to the full editor. **More** shares
the photo context menu, including export, sharing and deletion.

## Identifying animals

Open **Identify** in the sidebar or click the species in the bottom bar.
The tab stays open across photos. Select a numbered marker or crop to inspect
one animal. **Photo → Manage subjects** controls the primary subject separately.
A crop or paired JPEG can have different geometry, so the inspector shows the
original crop there and hides the markers.

**Confirm ID** records a species for the selected animal. **Save possibilities**
records tentative names and notes. **Leave unknown** records a review without
assigning a species. These decisions leave the prediction queue and photo flags
alone. The inspector keeps draft forms while switching subjects on the same
photo. Saving, reloading or leaving the photo discards unsaved forms.

The decision request carries the version and catalog key from the read, plus
either the saved observation ID or the current detection ID. A conflict
requires a fresh review. Detached observations keep their own original box.
Only the matching verified frame can supply a crop, marker or editable form.
**Undo last ID** supplies the edit ID so a later unrelated change stays safe.

## State

An ES module cannot assign another module's variable. State that more than
one module writes lives on `lbState` in `shared-state.js`
(`lbState.visualTransitionPending = true`); a module that alone writes a
variable keeps it as a plain module variable and exports it, and importers read
its current value through the live binding. `lbOverlays` (the view-menu
preferences and the mask URL) and `lbDetailStatus` (the detail chip's timing
and state) are objects for the same reason: browser tests set them.

## Controllers

`session.js` and `viewport.js` each build one state record in `create()` and
return frozen methods bound to it. The record is never exported or returned, so
nothing outside the controller can write its fields. The functions that read
and write it live in the `session-*.js` and `viewport-*.js` modules and take
the record as their first argument (`vp`, `session`); other lightbox modules
call the controller's methods, never those functions. These modules import only
each other, which lets a test load a controller without the rest of the
lightbox.

## Load order and listeners

Modules evaluate in dependency order: a module's imports run before it, and
import cycles between lightbox files are safe because no module calls an
import while it is being evaluated (top-level code only declares, reads its own
module, or reads `lbState`). Listeners that share an event with another navbar
module's and may stop it reaching the next (the lightbox's document `keydown`
handlers) are not attached at evaluation: `navbar-boot.js` calls
`bindLightboxKeyboard()` after the command palette's and the shortcuts sheet's
binders, the order the classic scripts attached them in.

`openLightbox` builds one record per call (`LightboxOpenContext`: the photo,
its session token, its navigation-list entry, and the three image callbacks)
and passes it to each step, so a late image or detail callback acts on the
open that started it. The session compares the initial-load callbacks by
identity, so they are created once per open, on that record.

Preserve request generation checks when moving behavior: requested photo
identity and the photo currently visible on screen can differ during
navigation. Edit-save and upload ownership checks similarly prevent stale
completions from changing newer state.

`navbar-lightbox-subjects.js` is a separate integration module of the navbar.
Page-specific integrations, such as `library/boot.js`, run after the navbar
and reach the lightbox through `navbar-globals.js` (classic pages) or by
importing it (module pages).

## Tests

Pure-helper and state-regression tests (`vireo/tests/navbar_pure_functions.cjs`,
`browser_state_regressions.cjs`, `lightbox_session.cjs`) lift functions out of
these files and run them in `node:vm`; `tests/frontend/module-source.mjs`
strips `import`/`export` for that. Browser tests reach the modules' internals
through `tests/e2e/navbar_modules.py`, which the e2e `page` fixture runs after
every navigation: it imports the page's own module instances and defines window
accessors for the exports and for the old global names of state that moved
onto `lbState`, `lbOverlays` and `lbDetailStatus`. A test that replaces
`vireoLightboxSession` or `vireoLightboxViewport` goes through
`replaceLightboxControllers()`; one that stubs a viewport host callback
replaces it on `lbViewportHost`.

## Photo menus

`../navbar-photo-menu.js` builds the commands shared with photo cards.
`controls.js` supplies the visible photo ID and adds lightbox tools and
view controls. The menu resolves page hooks and checks write access
again when a command runs. Shared rating and color writers emit
`photo:metadatachanged` only after the server confirms every target.
See [the page integration guide](../misses/README.md#right-clicking-a-photo)
for the card markup and extension points.

## Page hooks

The lightbox is on every page, but some of its actions belong to the page
that opened it: a rating or flag goes through the page's own model so its
grid stays current, Delete removes the photo from the page's grid, and a page
may open photos read-only. The lightbox asks for those functions with
`Vireo.pageHook(name)` (`vireo/static/vireo-page-hooks.js`) and falls back to
the shared API when the page registered none. It never looks for a page
global by name. The hooks it uses:

| Hook | Used by |
| --- | --- |
| `setRatingFor` / `setReviewRating` | Stars, keyboard shortcuts, native menu commands and context menu ratings |
| `setFlagFor` / `setReviewFlag` | `_lbApplyFlag` (flag buttons, keys, context menu); without one it POSTs the shared flag endpoint |
| `handleMissesLightboxFlagShortcut` | The flag keys and buttons on Misses, which keep unflag-as-miss local |
| `copyPhotoPaths`, `revealPhoto` / `revealReviewPhoto` | Local handling for the shared commands, with API fallbacks |
| `openPhotoExportModal`, `batchAddKeyword`, `addToCollection` | Open the page’s own dialog when registered. Otherwise Browse opens the form for the displayed photo. |
| `setWildlifeExcludedFor` | The context menu's wildlife toggle |
| `removeDeletedLightboxPhoto` | Delete: drops the photo's row, and its companion's when the server deleted both, from the page's grid before the lightbox moves on |
| `getLightboxListPosition` | The counter: the photo's place in the whole result when the lightbox's list is a loaded window of it (Browse) |
| `getLightboxOpenOptions` | The read-only state for the next photo after navigation or Delete. `marksEditable` beside `readOnly` leaves the rating, flag and color label editable, as the Library does for a photo whose original is offline. |
| `getLightboxBrowseDisabledHint` | Edit Photo and Open in Browse, disabled while the page has unsaved work |
| `getDetailPhotoId` | Refreshing the page's detail-panel image after an edit |
| `loadHighlights` / `updateHighlightsLightboxControls` | Reloading Highlights after a curation change |

`types/page-hooks.d.ts` gives each hook's signature, and
`tests/e2e/test_page_hooks.py` lists which page registers which.

