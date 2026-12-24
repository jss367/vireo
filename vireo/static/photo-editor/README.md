# Photo Editor page JavaScript

`vireo/templates/photo_editor.html` (the Photo Editor, at `/edit` and
`/edit/<photo id>`) is a **module page** (`frontend-module-pages.json`): its
scripts are ES modules, not classic scripts sharing page globals. The template
loads one entry module after the shared navbar, folder-browser, export and
batch-edit scripts:

```html
<script type="module" src="/static/photo-editor/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. Each file
imports what it uses from its siblings (`import { state } from './state.js'`)
and exports what they use. See `vireo/static/misses/README.md` for the module
page rules.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state (the `state` object), the loading freeze, dirty tracking, and status text |
| `shared.js` | The boundary with shared code: the navbar, `vireo-utils.js`, `tauri-bridge.js` and export-modal globals the page uses, and `registerPageHooks()` |
| `recipe.js` | Recipe values, save normalization, dirty state, the summary, and control sync |
| `sections.js` | Adjustment section eye buttons, temporary comparisons, and storage of disabled values |
| `zoom.js` | Zoom levels, fit/actual sizing, orientation, and the before/after toggle |
| `preview.js` | Histogram feedback, progressive preview queue, bounded latency samples, and histogram/mask scheduling |
| `crop-geometry.js` | Crop clamping and how rotation, flip, and straighten carry a crop |
| `crop.js` | Crop box, crop fields, rotate/flip/straighten, aspect ratios, and committing a crop |
| `crop-ratio.js` | The remembered crop ratio (`rememberedCropRatio`), its revisions, and cross-tab sync through localStorage |
| `crop-drag.js` | Pointer dragging of crop handles, panning the zoomed image, and Space-to-pan (`setEditorSpacePan`) |
| `adjustments.js` | Basic, tone curve, color mixer, color grading, manual lens corrections, defringing, and detail (denoise) controls |
| `optics.js` | Per-photo automatic lens-profile status, the rendered-source receipt and the footer's source line, and calibrated inverse brush geometry |
| `presets.js` | Edit presets: loading, applying, saving, and deleting |
| `local-adjustments.js` | Subject/background adjustments, the mask snapshot, and the mask overlay |
| `range-masks.js` | Named brightness, hue and eye selections, mask combinations, and per-range tone and detail controls |
| `mask-brush.js` | Add/subtract mask painting, inverse geometry, immutable correction requests, and the brush's listeners (`bindMaskBrush`) |
| `auto-tone.js` | Auto Tone requests (Balanced, Subject and Gentle styles) and their result messages |
| `color.js` | Point curves and sampled Point Color, and their listeners (`bindPointColorEditor`) |
| `history.js` | Undo/redo of unsaved edits, one step per gesture, and the undo/redo key and pointer listeners (`bindEditorHistoryEvents`) |
| `versions.js` | The compact copy selector, named snapshots, and version switching; copies are created in Browse |
| `save.js` | Resetting all edits and saving the recipe |
| `checkpoints.js` | Edit History checkpoints and the saved-edit undo/redo hooks |
| `export.js` | The Export dialog: its folder browser, presets, filename preview, preflight, and starting the job |
| `navigation.js` | Back to Browse, the unsaved-edits guard, and Prev/Next photo navigation |
| `search.js` | The editor's photo search box and its results |
| `context-menu.js` | Copy settings, revert, export, iNaturalist, and the right-click menu |
| `keyboard.js` | Editor keyboard shortcuts |
| `loading.js` | Loading a photo, the empty state, and `initEditor()` |
| `boot.js` | The entry module: the page hooks, the `data-editor-on` handler table, the listener bindings in their fixed order, and page startup |

## State

Page state lives in one exported object, `state` in `state.js`. An ES module
cannot reassign another module's binding, so files write its fields
(`state.recipe = recipe`) and never rebind it. State one controller owns stays
in that controller's module as an exported object whose fields other files
read or replace: `editorPreviewQueue` (`preview.js`), `rememberedCropRatio`
(`crop-ratio.js`), `maskBrush` (`mask-brush.js`), `colorEditor` (`color.js`)
and `editorHistory` (`history.js`). Nothing the page declares is a global.

## Section comparisons

Click an eye to switch a section off or on. Hold it to see the opposite
state until release. A press requests the preview immediately. Only a short
release or keyboard activation records a working edit. The preview queue
retains one alternate frame for repeated comparisons of the same photo.

The working recipe keeps all control values together and tracks switched-off
sections in `disabledSections`. For storage, `recipeForSave` moves their
values into `disabled.adjustments` or `disabled.local`. Only active values
reach the preview, clipboard and presets. The server validates both sets of
values and retains disabled mask references. The layout test checks each
heading’s keys against `ADJUSTMENT_SECTIONS` in `edit_recipe.py`.

## The shared-code boundary

Page files never reach for a navbar or `vireo-utils.js` global directly
(ESLint's `no-undef` fails on a bare `showToast`); they import it from
`shared.js`, which is the one list of what the page uses from shared code:

- from the navbar: `safeFetch`, `showToast` / `hasToast`, `openContextMenu` /
  `hasContextMenu`, `renderHistoryControls`, `doUndo` / `doRedo`, `editNav()`
  (the edit navigation: photo list, last photo, copied recipe),
  `refreshEditRecipeCache`, `refreshNavigationHrefs` and `submitToInat`
- from `vireo-utils.js` and `vireo-time.js`: `confirmInPage`, `promptInPage`,
  `VireoViewPreferences` and `VireoTime`
- from `tauri-bridge.js`: `pickDirectory` / `hasDirectoryPicker` and `isTauri` (wrapping `window.isVireoDesktop`)
- the classic scripts the template loads before the page: `VireoFolderBrowser`,
  `VireoExportPresets`, `VireoExportCollisions`, `VireoExportJob` and
  `VireoBatchEdits`

The functions are forwarders that look the global up at call time, so a
function a test replaces (`safeFetch`, `submitToInat`) is still the one
called, and a navbar function that may be absent keeps its guard there. The
page writes no `window` value, so its `sharedWrites` in
`frontend-module-pages.json` is empty.

The other direction: shared code calls page functions. `boot.js` hands them to
`registerPageHooks()` in `shared.js`, which registers them with
`Vireo.registerPageHooks` (`vireo-page-hooks.js`):

- `localHistoryStatus` and `changeLocalHistory`: the navbar's undo/redo asks
  the editor's working history before it undoes a saved edit
- `beforeHistoryChange` and `afterHistoryChange`: the saved-edit undo/redo
  guards and reload in `checkpoints.js`
- `openExportModal`: the navbar's native Export command
- `applyExportPreset`, `markExportCustom`, `updateExportFormatControls`,
  `updateExportPreview`, `selectedExportMetadataFields` and
  `buildExportPreflightRequest`: the export modal's shared controllers
  (`vireo-export-presets.js`, `vireo-export-collisions.js`)

These names are the page's `pageHooks` in `frontend-module-pages.json`, which
`vireo/tests/test_module_pages.py` checks against the registration.

## Load order and events

Module scripts are deferred: `boot.js` runs after the document is parsed and
before `DOMContentLoaded`, so every element it looks up exists. The imported
modules only declare functions and initialize passive state, so the import
cycles between them are safe and their evaluation order does not matter. Boot
then, in order:

1. registers the page hooks,
2. binds the template's controls (`bindEditorMarkup()`). A control names its
   handler in `data-editor-on="event:name"` (several pairs separated by
   spaces), and the name is looked up in `EDITOR_HANDLERS`; an unknown name
   throws. A handler with a fixed argument reads it from the control's
   `data-editor-arg` (`data-editor-on="click:rotateRecipe"
   data-editor-arg="-90"`), and the Basic, Lens and Detail sliders name their
   recipe key in `data-adjustment`. These listeners are bound first, so each
   is the first listener on its control,
3. binds the section eyes (`bindSectionToggles`) and the preview's
   `pagehide` cancellation (`bindPreviewPageHide`),
4. binds the mask brush (`bindMaskBrush`),
5. binds the edit-history busy listener, builds the export folder browser and
   binds the export controls,
6. schedules `initEditor()` for `DOMContentLoaded`,
7. binds Point Color and the point-curve editor (`bindPointColorEditor`),
8. binds the working-history listeners (`bindEditorHistoryEvents`).

Steps 4, 7 and 8 share events on the same targets, and their order is part of
the page's behavior: the mask brush's capture-phase pointer and key listeners
run ahead of Point Color's, and both run ahead of the capture-phase undo/redo
key handler. Add a listener that shares one of those events in the position it
needs, not at the end.

`initEditor()` binds the rest after it reconciles the remembered crop ratio:
the cross-tab `storage` listener, crop dragging and panning (`initCropDrag`),
the keyboard shortcuts, the right-click menu and the unsaved-edits guard.
Markup the page builds (the Edit History rows, the subject and background
sliders, the version picker) binds its own listeners with `addEventListener`
when it is built. No file assigns an `on*` property or writes an inline
handler.

## Tests

Browser tests cannot read `state` or call `saveRecipe()` as globals. Each
editor test file overrides the `page` fixture with
`install_page_module_exposure(page, "photo-editor", "editorState")`
(`tests/e2e/module_pages.py`), which after every navigation imports the page's
modules from the test (`import()` returns the instances the page loaded). The
tests read `editorState.recipe` and call `pageModules.<file>.<export>`, with
the file name camelCased (`pageModules.localAdjustments.updateLocalMask()`).

A module export cannot be replaced from a test, so tests change behavior at a
boundary the page reaches at call time: `window.safeFetch`, the network
(`page.route`), `window.Image` for the point-color sample, or a field of an
exported object (`pageModules.preview.editorPreviewQueue.timeoutMs`).
`tests/e2e/test_photo_editor_controls.py` drives the template's controls with
real events and checks that each reaches its handler with its argument.

## Guards

Keep these lifecycle boundaries intact when changing this code:

- `setEditorLoading()` freezes the editing surface while a photo loads, so a
  slider tweak or crop drag cannot land on the photo that is loading. Anything
  that mutates `state.recipe` must respect `state.loading`.
- `loadPhoto()` owns `state.loadSeq`. Responses for an older load,
  preview (`previewSeq`), mask (`localMaskUpdateSeq`, `maskOverlaySeq`) or search
  (`searchSeq`) request must be dropped, not applied.
- `crop-ratio.js` reconciles the server's remembered ratio with other open
  editor tabs by revision. Keep the pending and committed localStorage keys in
  step with `initEditor()`'s reconciliation in `loading.js`.

Preview requests use a 1,024-pixel quick tier during input, throttled to 60 ms,
and the zoom-appropriate tier after 300 ms without input. Both use the normal
server renderer. One request per tab runs at a time; newer input supersedes the
active request, while refinement for the same input waits for its quick tier.
Only the latest pending request is retained. A decoded image is moved into the page only if its input revision
is still current. Photo navigation invalidates timers and pending results.
`state.previewTimings` retains at most 100 input-to-display samples in
memory, with size and tier but no photo identifiers or recipes.
Each dispatched image has a 60-second deadline (`editorPreviewQueue.timeoutMs`).
Its load and error listeners share one `AbortController`, aborted when the
request finishes or is detached, so an event from a superseded image is never
delivered. Timeout detaches the image and
releases the slot for the latest pending edit. A current failure offers Retry
preview without an automatic retry loop; navigation clears the old timer.
Each page has a random preview session and a separate transport sequence. Every
GET includes both, and navigation/page exit/timeouts send a cancellation sequence
that also rejects older GETs arriving late. The server supervises at most two
render children and eight pending requests per app instance, with a 45-second
deadline. Superseded or stalled workers are killed and replaced; healthy workers
retain caches. `data-preview-url` holds the recipe URL without transport identity
so the browser can still reuse an already displayed result.

Brush coordinates undo crop, straighten, flips and rotation. With lens geometry
active, the server rasterizes the complete circular stroke in that corrected
frame and maps its coverage back through the radial transform into the
EXIF-oriented source, preserving the cursor's size, shape, softness and opacity.
Without lens geometry the coordinates already refer to the source.
The server paints a new content-addressed mask;
prior files and the active AI mask remain unchanged. `local.mask.corrected`
retains a corrected snapshot even with no active region adjustments. It is
removed when rebinding masks for presets or other photos. The original
`source_digest` continues to detect newer AI extractions.

Each range can also have its own brush snapshot at `local.ranges[].brush.ref`.
The first stroke borrows the subject snapshot's size and frame, with empty
coverage for Paint In or full coverage for Erase. Later strokes use that
range's current brush. Switching ranges cancels pending strokes. The renderer
multiplies the combined range selection by brush coverage, and skips the
range if its brush is missing. Presets and paste omit painted ranges.

Select Eye asks `POST /api/photos/<id>/local-mask/eye` for a brush centered
on an existing eye point. The server checks the active animal, confidence,
mask generation, and any subject corrections. The soft circle starts in
the upright subject frame, so the renderer handles crop, rotation and lens
corrections just as it does for a painted range. Refinements replace
`brush.ref` and preserve `brush.eye.ref` for Reset to Eye. Both snapshots
travel with the recipe. Only the current brush participates in rendering.

Sharpen and Denoise are signed adjustments on each range. The server measures
their weights on the same pre-tone pixels as the overlay and resizes the
combined strength changes to the final output dimensions. They inherit the
existing sharpening radius and denoise method. Overlapping ranges add before
clamping, independently in the subject and background detail passes.

The brush outline shows the current footprint, with an inner dashed ring for
the solid core. Softness fades inward from the stroke edge. Strength blends
once over the whole stroke, so retracing within one drag does not build opacity;
separate strokes do. Defaults retain the original hard, full-strength brush.
`[` and `]` resize the brush outside text fields and dialogs. Hold Option/Alt
before starting a stroke to subtract temporarily. Mode, size, softness and
strength are captured at pointer-down for the entire stroke. The colored path
is a guide; the corrected mask appears on release and remains undoable.

The browser preview regression suite also reports five quick/refined latency
samples and their p50/p95 in JUnit properties, using a synthetic 3,072 × 2,048
JPEG. These are input-to-display times on the current machine, not a camera RAW
benchmark or a before/after speed comparison:

```sh
python -m pytest -o addopts='' -o junit_family=xunit1 -q \
  tests/e2e/test_photo_editor_progressive_preview.py \
  --junitxml=.context/editor-preview-results.xml
```

The footer's source line (`#previewSource`) names the file the displayed
preview was rendered from: RAW sensor data, the camera JPEG embedded in a RAW
that would not decode, the companion JPEG, Vireo's working copy, or a non-RAW
original. It comes from the per-render receipt (`source_status=1`), which
records the file that actually supplied the pixels after every fallback, so
it never reports the file that was merely selected. Refined renders ask for
it; quick renders keep the last answer, and a photo load clears it.

Cold RAW decoding still uses the full-precision decoder. The quick tier reduces
render/output work; it does not replace that decode with an embedded JPEG.
Native Shadows/Highlights rendering builds its neighborhood base once per
frame on a coarse grid, so the tone pass runs in contiguous row tiles with no
overlap, and images within the budget run in one pass.
See [RAW preview benchmarks](../../../docs/raw-preview-benchmarks.md) for the
real-camera corpus runner, memory measurements, regression comparisons, and
server cancellation and its limits.
