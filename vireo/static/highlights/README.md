# Highlights page JavaScript

`vireo/templates/highlights.html` (Highlights, at `/highlights`) is a **module
page** (`frontend-module-pages.json`): its scripts are ES modules, not classic
scripts sharing page globals. The template loads one entry module after the
shared navbar scripts:

```html
<script type="module" src="/static/highlights/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports. The page
has no Jinja values to hand over, and its controls name their handlers in
`data-highlights-on="event:name"` attributes (see `boot.js`) instead of inline
`on*=` attributes.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state: the `state` object (the last `/api/highlights` response, expanded rows, the folder name, the debounce timer, collections, the species modal, the lightbox photo, the reject undo and the load and refetch sequences) and `WORKSPACE_SCOPE` |
| `shared.js` | The boundary with shared code: every navbar, lightbox and `vireo-utils.js` global the page uses, and `registerPageHooks()` |
| `library-view.js` | The photo view the tab holds in the Library: reading it from the Library's session state, the navbar photo view picker, the line that names the view, and writing the picker's choice back |
| `scope.js` | Score formatting, the scope and filter request parameters (the tab's Library view, or the selected folder or collection), and what a highlight write claimed (`topHighlightToast`, `addedHighlightToast`) |
| `preparation.js` | Compare the complete species row for Website and iNaturalist, review recommendations, and promote a photo with the scoped Make best action |
| `comparisons.js` | Side-by-side choices between tied leaders in the filtered view, using the shared Browse comparison viewer |
| `loading.js` | `loadHighlights()` with its reject-prune guard and the loading line (`#highlightsStatus`: the wait, its seconds, a failure with a retry), bucket sorting, the advanced-mode sort options, `debounceLoad`, and the undo/redo hook |
| `render.js` | `render()`, each species row with the line saying why its first photo leads (`bucketDecision`), the rows under them for photos Vireo could not name (`renderOtherSections`), the expand and row action buttons, and `loadMoreSection` |
| `cards.js` | Photo cards, their thumbnails (the row's own bird for a second species in a photo), the chip on a card that stands for a burst, the "By location" chip on a card whose species nearby observations chose over a higher-scored guess (`locationPickChip`; its title is the server's sentence, `location_pick`, as written), which cards a row shows before it is expanded (`collapsedRowPhotos`), and their click and highlight-order buttons |
| `species.js` | Confirming a row, labeling a whole undecided row (`labelPhotoIds`), the species modal, and adding, removing, reordering and promoting highlights, each scoped to the selected folder or collection |
| `ordering.js` | Finding a photo in the loaded rows, the rows under the species rows (`otherSections`) and the key the bucket endpoint knows each by (`sectionKey`), and `refetchBucketFromZero` with its per-bucket sequence guard |
| `rejects.js` | Whether a reject needs a reload under a curation filter, and pruning a rejected photo from the loaded rows |
| `lightbox.js` | Advancing the lightbox after a reject, the reject undo bar, and the highlight controls beside the open photo |
| `flag-changes.js` | `onHighlightFlagChanged`: what a lightbox reject, un-reject, pick or unpick does to the grid |
| `save.js` | Save visible photos as a collection or send the chosen number per species to Library export review |
| `suggestions.js` | Suggested edits on the cards: `refreshSuggestions()` (one status read per set of loaded photos, with its sequence guard), the line that counts suggestions to review and photos without one, the Prepare and Cancel buttons, and polling while the job runs |
| `suggestion-review.js` | The review dialog: the adjusted frame with its crop outlined, the cropped and before views, Accept, Discard with its Undo, and stepping through the page's suggestions |
| `boot.js` | The entry module: registering the page hooks, the `data-highlights-on` handler table, the filter control listeners, the lightbox event listeners, restoring view preferences, and the first load |

## Which photos the page shows

The Highlights tab opens this page. `views.js` owns the four photo presets and carries the photo view to the Library checklist and taxonomy explorer. The Life List preset uses the confirmed taxon ranking. Portfolio restricts each row to explicitly chosen frames before paging. A tab that has opened the Library
carries a photo view (All photos, a saved view or a filtered view), which the
Library keeps in `sessionStorage` (`vireo.library.active` and
`vireo.library.<catalog>`). `library-view.js` reads it, and then:

- the navbar's photo view picker shows the view and offers All photos and the
  saved views. A choice is written back to the Library's session state, so
  Browse opens on the same photos;
- every read and every highlight write sends the view as `library_view`
  (`selectedScope`). The server turns it into the rules the ranking already
  takes (`web/highlights.py`, `library_view_rules`). All photos sends nothing
  and reads the stored ranking;
- the page's own folder, capture year and species controls are hidden
  (`html[data-library-mode]` in the template) and species navigation is not
  mounted, so one control chooses the photos.

A tab that never opened the Library has no view to read. There the page keeps
its own controls and the picker stays hidden. `/library?tool=highlights`
(older links, and the "Entire library" link beside those controls) sets the
tab's view in the Library and then opens this page.

## Offline photos

A photo in a folder Vireo cannot reach (its drive is unplugged) is ranked with
the rest, and a highlight chosen on it stays chosen. The server sets `offline`
on its card. `meta.offline_photos` counts the offline photos among the
eligible ones (`meta.eligible`), and the summary line shows it as "N of the X
in offline folders". Such a photo cannot be newly chosen or changed:

- its card carries the Offline chip (`offlineChip`);
- the lightbox opens it read-only (`lightboxOpenOptions` in `shared.js`, also
  the page's `getLightboxOpenOptions` hook, so arrowing onto it is read-only
  too), and the panel beside it says why in place of Add to Highlights,
  Confirm and Change;
- it is left out of the suggested-edit requests, which read the photo.

A highlight already chosen on an offline photo keeps its place in the order.
Its reorder buttons and Compare favorites still work, and a choice made on a
reachable photo is made over it too, because the server's scope for this page
holds the offline highlights. A row's Confirm keyword and Change still cover
its offline photos: they write the catalog only.

## State

Page state lives in one exported object, `state` in `state.js`. An ES module
cannot reassign another module's `let`, so files write fields
(`state.currentData = data`) instead of rebinding variables. Nothing the page
declares is a global; browser tests read the state through
`expose_page_modules(page, "highlights", "highlightsState")`
(`tests/e2e/module_pages.py`).

## The shared-code boundary

Page files never reach for navbar or lightbox globals directly (ESLint's
`no-undef` fails on a bare `showToast`); they import them from `shared.js`.
The forwarders there look the global up at call time, so a missing lightbox
keeps its guard (`hasLightbox()`) and a function a test replaces is still the
one called. Live lightbox state (`lightboxRequestedPhotoId()`,
`lightboxPhotoList()`) is read through getters for the same reason.

## Page hooks

The navbar and lightbox reach the page only through `Vireo.pageHook(...)`:
`afterHistoryChange` (undo/redo reloads and drops this session's reject
tracking), `getLightboxOpenOptions` (an offline photo opens read-only),
`loadHighlights`, and `updateHighlightsLightboxControls`. `boot.js`
registers them, and `frontend-module-pages.json` lists the same names.

## Request ordering

- `loadHighlights` stamps each request with `state.highlightsLoadSeq` and drops
  a response a newer load superseded. After applying one, it prunes only photos
  rejected at or after that request was issued (`state.rejectedAtLoadSeq`), so
  a stale reload cannot bring back a photo the user just rejected, and a photo
  restored elsewhere is not stripped.
- `refetchBucketFromZero` stamps each bucket's refetch in
  `state.bucketRefetchSeq` so a slower Pick refetch cannot overwrite a newer
  Unpick's order; it resolves `false` when superseded so its caller skips the
  render. It also records the highest settled seq in `state.bucketRefetchDone`
  so `loadMoreBucket` can bail only while the current-seq refetch is pending
  (`seq > done`): a hung older refetch no longer strands pagination once a
  newer refetch has already applied, while a pagination started mid-refetch
  that captured the already-bumped seq still bails because the current-seq
  refetch has not settled yet. Each refetch sets
  `state.bucketRefetchFailed[speciesKey]` before it requests the new order: the
  Pick/Unpick already reordered the backend tail while the client holds the
  pre-pick prefix. Rejected, null and malformed responses keep pagination
  disabled until a current-seq refetch rewrites the prefix or `loadHighlights`
  replaces `state.currentData`. An older request's failure cannot invalidate a
  newer successful replacement.

## Where the library ranking comes from

The whole-library view (`scope=workspace&view=cards` with no search) reads a
ranking stored in the catalog (`services/highlight_rankings.py`). The server
brings it up to date before answering: after a pick, a reject or a highlight
write it ranks only the species that write touched, so the bucket refetch that
follows a write is quick. A search, a folder, a collection or a capture year is
ranked when it is requested. Both paths return the same payload, so nothing on
the page depends on which one answered.

## The rows under the species rows

A photo no species row takes is in one of three kinds of row, all under the
"Not identified" divider:

- `data.undecided` holds one `pair` row per two species a classifier is
  between ("Can't decide: A or B"), one `low_confidence` row for the photos
  whose guess is under the Auto-ID confidence, and one `set_aside` row for
  the photos whose guess comes from a region that opens no species row at
  any confidence (background-like, a whole-frame guess beside a detected
  region, a weak or frame-wide second region). A pair requires a second
  guess scoring at least 10%. The top two guesses together must also reach
  the Auto-ID confidence threshold (`meta.confidence_threshold`). The
  `low_confidence` line may say "under N%" only because the server puts
  every guess the slider cannot admit in `set_aside` (the photo's
  `guess_set_aside` reason, which its card's chip spells out).
- `data.unidentified` holds the photos with no guess.

Each pair row has one button per species. It loads every page of the row
(`ensureFullBucketLoaded`), then posts the ids to `/api/highlights/relabel`,
which is one Undo step. The server keeps a guess that names the chosen
species and turns down the photo's top guess otherwise.

Every row is paged and refetched through `/api/highlights/bucket` under its
own key (`sectionKey`: the row's `key`, or `__unidentified__`), and the
request-ordering state below is kept per key. A species row is named in the
request as `species` and a row under the species rows as `section`
(`setBucketRowParam`), so a row's key is never read as a species name. Each
page of an undecided row carries the row's header numbers (`avg_confidence`,
`single_guess_count`), which `applyUndecidedStatsFromPage` copies; a local
prune adjusts them from the removed photo (`rejects.js`), never by recounting
the loaded cards. Code that walks "every row"
uses `otherSections(data)` beside `data.buckets`; a row missed there keeps a
rejected photo on screen or leaves it out of Save as Collection. An undecided
row's expansion is kept in `state.expandedBuckets` under its key.

A low-confidence row says how many of its photos have only a top guess
stored. Those come from a classifier run that kept one guess, so Vireo cannot
tell whether they are between two species.

## Suggested edits

A suggested edit is a first-pass edit Vireo prepared for a photo. A Process
run prepares them as its last stage for the top photos of each species, the
picks and the highlights, and a photo picked or highlighted later gets one
from a background job. It is not the photo's edit until the user accepts it.

- Opening the page starts no work. `render()` ends with `refreshSuggestions()`,
  which posts the loaded photo ids and the first subject photos of each
  species row (`state.suggestionTopPerSpecies`, the library's setting, which
  the answer returns) to `/api/edit-suggestions/status`. That request reads the catalog
  only. It runs once per set of loaded photos, picks and highlights
  (`state.suggestionStatusKey`), and `state.suggestionStatusSeq` drops an
  answer a newer request or a new `state.currentData` superseded.
- A card with an open suggestion shows the proposed frame and a "Suggested
  edit" badge, only in rows where the species is the photo's subject and in
  Unidentified. The line above the rows counts those cards, so the review
  walks exactly the number it names.
- Photos the status lists as `missing` are counted, and only the Prepare
  button starts the job. While a job runs the page reads the status every two
  seconds and draws again only when a card changes. A job that ends failed is
  reported in a toast and the button becomes "Try again".
- A decision can answer after its review was closed and another opened.
  `leaveReview(photoId)` in `suggestion-review.js` removes the decided photo
  from the open review by id, so a late answer never drops the photo on
  screen.
- Accept and Discard send the suggestion's `revision`. A 409 means the
  catalog no longer holds that suggestion: the photo leaves the review and the
  status is read again. Accept is one Undo step; the page reloads when the
  review closes after an accept, because the photo's thumbnail changed.
  Discard is undone with the `decided_at` its answer returned.

## Why the first photo leads

Each species row shows one line from the payload's `best_decision`: the photo
is the top highlight in view (with who chose it and why, when recorded),
several highlights in view were never compared (a tie, in the warning color),
or nothing is highlighted and the row is in pick or score order. The line is
the server's reason for the order it sent, so `bucketDecision` renders it only
while `best_decision.photo_id` is still the row's first loaded photo, and a
bucket refetch copies the page's `best_decision` with the new order
(`applyBucketOrderingKeysFromPage`).

When a reason names another photo, `reason_parts` provides the text and
current filenames for that row before pagination. Each filename opens a
two-photo lightbox with the winner first and the referenced photo selected.
Arrow keys switch between them without expanding the row. A reference carries
`offline`, so a referenced photo beyond the loaded page still opens read-only
when its folder is not reachable.

## One card per burst

In every row, including those under "Not identified", the server shows each
burst once before listing the remaining frames
(`highlights_payload._lead_each_burst`). A burst here is
a run of the row's photos in one folder, each taken within 8 seconds of the
next. The photo that stands for a burst carries `burst_more`, the number of
the row's photos of that burst the server moved down; those carry
`burst_mate` and follow the other photos burst by burst, under the "More from
the bursts above" divider, whose count is the row's `burst_mate_count`. A
highlight or a pick is never moved. The server splits unidentified photos
into rows before grouping bursts, so each row has its own lead even when
photos in different rows share a capture time.

A row that is not expanded shows `collapsedRowPhotos`: one row's worth of
cards with no `burst_mate` among them, which is also what Save as Collection
takes from it. Rejecting a photo of a row that has a `burst_mate_count`
refetches the row (`refetchBurstRows`), whether or not the photo is on the
row's loaded page (`burstRowsHolding`): the photo may stand for a burst, be
under one, or be a pick or highlight whose capture time joins two others, so
the server's order after the reject is the only one pagination can continue
from.

## What a highlight write claims

A species has one list of highlights, numbered in the row from the server's
`highlight_rank`. Compare favorites and the ordering controls record choices
for the displayed species only. The same two photos can have opposite orders
in different species rows. The server ranks the highlights it can show. Add, Up, Down and Make Top
Highlight send the selected capture year and folder or collection (`selectedScope`), so with
one shown they order its highlights only; with the whole library shown they
cover all of them. A write is skipped while the loaded rows are for another
scope or filter than the controls show. Up and Down also send the neighbor
the row showed (`highlightNeighborId`), so the row changes by the step the
user saw. Up on the first highlight sends no neighbor and settles a tie in
its favor. The toasts say what was claimed.

## Replacing a saved collection

The Save as Collection dialog checks the trimmed name on each edit.
It offers replacement only for a single matching collection. Conversion
of a smart or visual collection to a fixed list requires confirmation.
The update includes the expected ID, name, rules and visual definition.
The server checks those values under the write lock and refuses a stale
replacement. Save a copy gives the new collection a separate name.
