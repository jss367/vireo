# Keyword management

The Library's Keywords tab and the standalone `/keywords` page share
`_keyword_manager.html`, `_keyword_dialogs.html` and `vireo-keywords.css`.
The Library loads `manager.js` when someone opens the editor. The Browse
Inspector can load `place-editor.js` independently. The standalone page
loads `keywords-link-place-url.js` and `keywords/boot.js` for existing links.

The Library manager counts all Library photos, including independently
kept photos, regardless of the current filters. Its Show photos action adds
a keyword filter to the current view. The standalone page keeps its existing
photo scope and Browse links.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state: `TYPE_ICONS` / `TYPES`, and the `state` object (`allKeywords` and `identityGroups`, `showRecords`, sort and filter state, `selectedIds`, `parentMap`, the open type dropdown, the merge dialog's state, and the link-to-place flow's keyword and active autocomplete) |
| `shared.js` | The boundary with shared code: the escape and text-search helpers, `showToast`, `confirmInPage` and `promptInPage` (`Vireo.confirm` / `Vireo.prompt`), `openExternalLink`, `openContextMenu`, `coerceSelectionOnContext`, `openLinkPlaceFromUrl` (`keywords-link-place-url.js`), the loaded Leaflet and Google Maps objects, and `setGoogleMapsCallback` |
| `loading.js` | `loadKeywords()`: the `/api/keywords/identities` fetch that every edit refetches through, pruning the selection to editable rows |
| `filtering.js` | `getFiltered`, the unlinked-location chip count, `isActionableUnlinkedLocation`, and `sortList` |
| `render.js` | `render()`: the table rows, the empty state, the stats line and the unlinked count |
| `filters.js` | The records/groups toggle and "Edit individual records", the search box, the type filter buttons, and column sorting |
| `location-review.js` | The location-match review panel: `loadLocationMatches` and combining a keyword into its linked place |
| `double-names.js` | The review of species stored under several names: iNaturalist's names, and merging the chosen species one at a time |
| `selection.js` | Row and select-all checkboxes, `updateSelectAllCheckbox`, and the bulk bar |
| `merge-state.js` | The merge dialog's elements (its state is in `state.js`) |
| `merge-helpers.js` | `osmLink`, `formatCoords`, `speciesTitle` / `speciesSubtitle`, and the `mergeChoice` radio markup |
| `merge-map.js` | `loadLeaflet` and `renderMergeMap` (every candidate point plus the kept one) |
| `merge-fields.js` | `renderMergeFields` and `wireMergeFields` for the record to keep, the delegated chip and radio handlers, and `syncCoordinateInputs` |
| `merge-summary.js` | `renderMergeSummary`: what the merge will do, in prose |
| `merge-dialog.js` | `scheduleMergePreview`, `refreshMergePreview`, `openMergeDialog`, and the dialog's target, cancel, close and confirm handlers |
| `type-dropdown.js` | Inline type change: the badge-click dropdown and `closeDropdown` |
| `rename.js` | Inline rename: the double-click editor and `renameKeyword` |
| `bulk.js` | Bulk apply type, `moveKeywordsToTopLevel` and `deleteSelectedKeywords` |
| `context-menu.js` | `buildKeywordContextMenu` and the identity-group menu |
| `google-places.js` | Google Maps places, shared with the Library's location field: the `/api/config` read, the one script loader, `placeAutocomplete`, `searchPlaces` and `normalizeGooglePlaceForSubmit` |
| `link-place.js` | The link-to-Google-place flow: the modal, `submitLinkPlace`, and the per-row Link button and modal close controls |
| `boot.js` | Initialize the standalone page and handle `?link_place=` deep links |
| `manager.js` | Bind the shared controls once and reset the editor when entering from Library |
| `place-editor.js` | Edit the saved point and optional accuracy radius. Reuse the merge map loader and allow manual entry offline. |

Page state is the one `state` object in `state.js`; files write its fields,
since a module cannot reassign another module's binding. The page registers
no page hooks. Its one `window` write (`sharedWrites`) is the Google Maps
callback, `_gmapsCallback`, which the Maps script calls by the name the
loader passes in its URL (`&callback=_gmapsCallback`); Browse sets the same
name for its own loader. The Maps settings and loader promise are local to
`google-places.js`, and the Leaflet loader's promise to `merge-map.js`.

Module scripts run after the document is parsed, so `merge-state.js` can read
the dialog's elements when it is evaluated. The manager binds table commands to
`#kwBody` so other Library tables keep their own behavior.

Browser tests reach the modules through `tests/e2e/module_pages.py`
(`install_page_module_exposure(page, "keywords", "keywordsState")`): they read
`keywordsState.selectedIds` and call `pageModules.linkPlace.submitLinkPlace`,
which used to be the `window.__kwSelectedIds` and `window.__linkPlaceForTest`
test hooks.

Keep these guards intact when changing this code:

- `refreshMergePreview()` stamps each request with `++state.mergeRequest` and drops
  a response for an older request or a closed dialog; the dialog's `close`
  handler bumps the counter and clears the debounce timer so a late preview
  cannot repopulate a closed dialog.
- `state.mergeToken` is the server's answer that the preview is complete; Confirm
  stays disabled without one (the preview is still asking a question, such as
  two different linked places). `state.mergeSaving` blocks Escape while the merge
  request is in flight.
- `state.mergeOverrides` holds only the fields the user picked; an absent key means
  "use the kept record's value", which the server also falls back to. Both
  `state.mergeOverrides` and `state.mergeFieldsFor` reset when the record to keep changes,
  so one record's picks never apply to another.
- The fields are rebuilt only when `state.mergeFieldsFor !== targetId`; re-rendering
  on every preview would fight typing in the name and coordinate inputs.
  `syncCoordinateInputs` is skipped once `state.mergeOverrides.coordinates` is set
  for the same reason.
- `bindMergeFieldDelegates()` registers the chip and radio handlers on the
  persistent `#kwMergeFields` container once; `wireMergeFields` only binds the
  per-control inputs that the next render discards.
- Every edit (type, rename, bulk type, delete, merge, link, pin) refetches through
  `loadKeywords()` because the server may answer `merged`, deleting the
  requested id in favor of a normalized-equal peer.
- `loadGoogleMaps` memoizes its promise so the Maps script is requested once
  even when the Library's Inspector and this editor both use it. A failure
  clears the promise so the next search tries again.
