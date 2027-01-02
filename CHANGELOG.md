# Changelog

All notable changes to Vireo are documented in this file.

## Unreleased

### Changed
- **Deleted views leave Saved views and search immediately.** Choose **Undo**
  in the notification or restore a view from **Library tools → Recently deleted**
  in Browse within 30 days. Vireo then removes the view permanently during
  daily cleanup. Your photos stay in the library.
- **One library replaces workspaces.** **All photos** now holds the photos
  from every workspace. Filter by date, place, folder or species in Browse
  and save the result as a view. Your earlier workspaces are under **Imported
  views**. Vireo backs up the catalog before upgrading and leaves your photo
  files where they are.
- **The Library tools page is now called Folders and history.** Open it from
  **Pages** to manage folders and local copies, choose what counts as
  identified, and see your imported history. **Library tools** now refers only
  to the section in the Browse sidebar.
- **Manage videos and review pending changes in Browse.** Both now open over
  your current view. The notifications panel in Browse also shows changes not
  yet written to XMP files. Before, both opened an older photo grid.
- **Return to checked photos in Browse.** Refresh and navigation keep the
  photos that still match the view. If all checked photos drop out, confirm
  before previewing an action on the whole view.
- **Links open the photo, keyword or filter in Browse.** Links on Map, ID
  Conflicts, Possible misses, Jobs, Audit, Dashboard, Keywords, Life List and
  Process now open in Browse beside your saved views. Before, they opened an
  older photo grid. **Show photos with this keyword** lists only photos that
  have the keyword.
- **Search Google Maps for a place in Browse.** Type a name under **Location**
  in the Inspector or the batch location form and choose **Search Google
  Maps**. Before, this needed the older photo grid.
- **Review an import in Browse before you send it to the NAS.** **Review
  photos** in the transfer panel now opens Browse, where you can rate, flag,
  tag, edit, process and export the photos still on your computer. Before,
  Browse made them read-only and the link opened the older photo grid. Ratings
  and flags also work in Browse while a transfer is running.
- **Edit photos in Work Locally folders in Browse.** Rate, flag, tag, edit,
  process and export them as usual. Before, Browse made the whole folder
  read-only until you synced it back. Process, Export and capture time changes
  are unavailable only while Vireo copies the folder or syncs it back.
- **Videos appear among your photos in Browse.** Clips stand between the photos
  by capture time. Click one to play it. Date, folder, rating, flag, species
  and word filters apply to clips. When a filter works only on photos, Browse
  says which one hides them. Before, only the older photo grid mixed in clips.
- **More tools in Browse.** Create virtual copies, combine exposures or focus
  brackets, stitch panoramas and inspect species evidence. Open Library tools
  for smart collections, detection boxes and the calendar heatmap.
- **Review iNaturalist observations together.** Add photos from your library,
  switch between observations by thumbnail, and choose tags, coordinates,
  and geoprivacy for each one before sending. **Add view** puts other
  photos of the same animal into one observation, starting with the frames
  shot around it in the same folder.
- **Bring your own identification model.** Under **Settings → Identification
  → Manage models**, choose a BioCLIP-compatible ONNX folder. Vireo checks
  for the required files and reads the model from that folder.
- **Import and culling settings are simpler.** Choose file types and duplicate
  handling on the Import screen. Focus still helps rank photos within a burst.
  The disabled focus rejection sliders are gone.
- The standalone analysis, labeling, and review scripts and the old
  `POST /api/jobs/ingest` and `POST /api/jobs/import-full` routes have been
  retired. For scripts, use `POST /api/jobs/import-photos` to copy and catalog
  files or `POST /api/jobs/import-in-place` to catalog them where they are.
  Both take a `sources` list. For local copies, also pass `destination`.
- **Website publishing has its own page.** Open **Website** to choose photos,
  configure the site, publish it to a folder, or export the entire site.
  **Life List** still offers its list and spreadsheet exports.
- **Vireo keeps three catalog backups, and can keep them on another drive.**
  The copy of the catalog saved before an update changes its structure is no
  longer deleted at the next such update: Vireo keeps the last three. A new
  **Catalog backup folder** setting (Settings → Paths) moves them to an
  external drive or NAS after launch, and waits for the drive when it is
  disconnected.
- **RAW edits retain more image information.** The built-in editor now keeps
  decoded RAW pixels in floating point through tone, color, and detail edits,
  with exposure recovery before mapping highlights to the display. RAW TIFF
  exports preserve 16 bits per channel. Existing RAW edits may render
  differently; unavailable or unsupported originals retain their JPEG fallback.
- **Windows 11 support no longer carries a beta label.** The download page,
  setup guide, and Settings now describe Windows 11 as supported. CPU inference
  remains the guaranteed configuration; GPU acceleration is outside the support
  commitment. Unsigned installers may still show an unknown-publisher warning.
- **Browse's Stacks toggle now finds your bursts.** Stacks used to group
  camera bursts by the EXIF "image unique ID" tag. Most cameras never write
  that tag, and the ones that do reuse the same value for the life of the
  body — so on a typical catalog the toggle collapsed almost nothing, and
  where it did fire it could bundle frames taken years apart into a single
  card. A burst is now what it sounds like: a run of consecutive frames from
  one folder taken within a few seconds of each other. On a 63,000-photo
  library that turns the grid into about 4,900 items instead of leaving it
  unchanged. Frames must also share the same species and location keywords,
  so an untagged frame sitting inside a tagged run stays its own item instead
  of hiding behind a tagged cover — the tagging you still owe stays visible
  while you cull, and the frame rejoins the run once you tag it. Two new
  settings under Display control it: **Stacks: burst time gap** (3 seconds by
  default) and **Stacks: keyword changes**, which chooses whether a change
  part-way through a run breaks it in shooting order or regroups it by
  keyword set. Both settings apply to the current library.
- **ID Conflicts loads a page at a time.** The page used to fetch every photo
  in the collection and render every matching row at once — on a large
  catalog that meant a 159 MB response and tens of thousands of table rows,
  which took minutes to appear. The comparison is now worked out on the
  server and the page asks for one page of rows plus the counts, so it opens
  in seconds and filtering, sorting, searching and paging are immediate. The
  filter chips, pager and batch actions now stay pinned to the top of the
  list instead of scrolling out of reach.

### Added
- **Review a photo on iNaturalist before publishing.** With a connected
  account or token, choose **Review on iNaturalist** to upload one photo
  and open the filled-in form. You click **Save observation** there.
  For private or obscured locations, omit coordinates before review or
  choose **Publish now** to keep your geoprivacy setting. You can also
  choose whether to open the published observation.
- **Browse your published photos by family.** Choose a cover in **Life List →
  Publish Website**. Visitors can find related species through Families, search
  common and scientific names, and sort by taxonomy, name, or first sighting.
  The optional offline map shows published photos with locations rounded to
  0.1°. It defaults to off and is separate from sharing location keywords.
  Publishing now handles Life List entries linked to the downloaded taxonomy.
- **Publish Website builds a finished website.** The Life List's Publish
  button now writes a site you can open straight from the folder or upload to
  any static host (GitHub Pages, Netlify Drop and the like): a home page, the
  Life List, Highlights, a page per species, and a photo viewer, with small
  thumbnails for the galleries. Give it a title in the dialog, then use
  **Open website** or **Show folder** when it finishes. Vireo will not replace
  a page it did not make, so publishing into a folder that holds your own site
  stops with a message; turn off **Build website pages** to publish only the
  photos and data files as before.
- **Find folders with legacy detections on Process.** An upgrade card lists
  affected folders and explains why lowering detector confidence cannot reveal
  previously discarded boxes. **Reclassify all legacy folders** queues a run
  using the selected models and species lists, with progress and results in Jobs.
- **Clean up the original folder after organizing photos by date.** Completed
  moves show how many files remain and offer a review in Jobs, including for
  earlier completed moves. An optional, initially unchecked action sends the
  reviewed files to Trash and removes the empty folder. Changed files require
  a fresh review, and folders containing cataloged photos are protected. A
  successful move automatically removes an already-empty source folder while
  leaving its parents in place.
- **Sort Browse by prediction confidence.** The sort menu gains *Prediction
  confidence (highest)* and *(lowest)*. Both rank each photo by its strongest
  current species prediction — the one Vireo would show you — ignoring guesses
  you have rejected and label sets superseded by a re-run. Lowest-first is the
  "what should I check" sort: it leads with the frames the classifier was least
  sure about. Photos the classifier never scored sort last in *both*
  directions, because no guess is not a low-confidence guess. A new optional
  card badge, **Prediction confidence** (Settings › Display › Browse card
  fields), shows the number the sort ranked on. Works with Stacks on, where a
  stack takes the confidence of the member that would lead the unstacked list.
- **The Jobs page names the species list a classification ran against.** A
  classify step used to say only which model was running, so a run against
  your active regional lists looked identical to one falling back to the full
  Tree of Life. The step now carries a line naming the label space — the
  species count and which lists were merged, “Tree of Life” when no list is
  active, or the model’s own built-in classes for models that ignore lists —
  and it stays on the step in job history.
- **Described color labels.** Right-click any photo color label to give that
  color a short meaning such as “Reptiles.” The meaning
  appears in color-label tooltips wherever that color is shown, including the
  lightbox context menu.
- **Automatic catalog backup before upgrades.** When a new Vireo version
  needs to migrate the database, a snapshot is saved next to it (e.g.
  `vireo.db.pre-v8.bak`) before any migration runs. Only the most recent
  pre-upgrade snapshot is kept.
- **Advanced color and tone editing.** The non-destructive photo editor now
  includes a five-point tone curve, an eight-color hue/saturation/luminance
  mixer, and independent shadow, midtone, and highlight color grading. These
  adjustments work in live previews, reusable presets, copied settings, edit
  history, and final exports.
- **Reliable photo metadata on macOS.** macOS releases now bundle a pinned,
  checksum-verified ExifTool. Import checks metadata readiness before starting,
  offers an explicit advanced metadata-free override, and can repair photos
  imported by an older or damaged installation.
- **Windows 11 packaging and diagnostics.** Windows releases include ExifTool,
  report optional integration readiness, support long-path-aware packaging,
  and provide automated browser, native-shell, installer, restart, and
  uninstall-preservation checks, plus signature verification for signed builds.
- **"Check again" for offline folders.** When the new-images banner reports
  that a registered folder's volume is offline, it now offers a manual
  recheck and shows the time of the check behind the message. Clicking it
  forgets every cached volume verdict and re-walks straight away, so a share
  you have just remounted is picked up immediately instead of on the
  automatic 30-second retry. The notice also groups the offline folders under
  the path they share, so a set of sibling folders reads as the parts that
  differ rather than as several near-identical absolute paths, with the full
  paths on hover.

### Fixed
- **Browse always opens the new Browse page.** In a browser tab that had not
  opened it yet, the Browse tab, menu item and shortcut led to the older photo
  grid.
- **The current tab stays visible in a narrow window.** Opening a tool in
  Browse could leave its tab blank once the photo view picker appeared.
- **Recentered focus crops retain the subject mask.** Requesting a mask with a
  manual focus center now shades the new window using the validated subject
  mask. Missing or stale masks report an error instead of silently returning a
  plain crop; manual inspection without a mask remains available.
- **Expanded stacks stop flickering while their details load.** Opening a
  burst or duplicate stack painted its photos and then rebuilt the whole tray
  twice more as iNaturalist and color-label details arrived a moment later.
  Each rebuild replaced every member's thumbnail — so the strip blanked and
  reloaded — and pulled the card out from under any click already underway on
  it, including the second half of a double-click meant to open the photo.
  The details now land on the cards where they stand.
- **Double-clicking a photo low in the Browse grid opens it again.** The
  floating selection bar appeared the instant the first click selected a
  photo, landing on top of the photo pane in time to catch the second click —
  so the photo never opened and the click went to whichever batch button was
  underneath, Delete included. The bar now shows inert (visible for
  feedback, but transparent to clicks) until the click gesture is clearly
  over, so a slow second click — including on systems whose double-click
  window is much longer than a fixed hide-delay could safely cover — passes
  through to the photo.
- **Offline NAS no longer breaks the new-images check.** When a registered
  folder's volume is unreachable (an SMB share that dropped mid-walk, or one
  that is not mounted), the new-images walk now skips that folder and keeps
  checking the others instead of failing with a traceback. The banner says
  which folder is offline and that it was not checked, so a count shown for
  the remaining folders is never mistaken for the whole library. A single
  bounded reachability check per volume is consulted before any walk and is
  shared across the app, so a dead share is never hammered on every poll.
- **Background polls no longer tie up the app.** The navbar's new-images
  poll used to block for half a second on every request while a long walk
  was already running, and the Work Locally status poll on Browse recounted
  every root's photos on each tick. Both now answer immediately; on an
  88,000-photo catalog this removes thousands of slow-request warnings per
  day from the log.
- Large existing photo catalogs no longer fail Vireo's startup check while a
  one-time Wildlife metadata migration scans tens of thousands of sidecar
  files. The app opens first and completes that migration in the background.
- Wildlife detection now retries weak full-frame MegaDetector results on
  overlapping higher-resolution crops. Small or unusually posed birds that
  were previously labeled "No subject" can clear the normal confidence floor
  without lowering it globally; cached detector results are versioned so the
  improved pass is not skipped. Every crop in the grid is scanned, so a
  second animal lying along the boundary between two crops is no longer
  missed. Miss cards now state the applicable threshold and show the best
  below-threshold candidate confidence, and threshold previews report the
  floor they were actually computed with rather than the last saved one.
- Freeing card space now verifies only archive copies that match the selected
  card instead of re-hashing the entire library, refreshes the preview
  automatically, and reads each card file only once at deletion.
- Opening a catalog that was already migrated by a newer Vireo (for example
  after reinstalling an older build) now shows clear "update Vireo to open
  this catalog" guidance instead of a crash — and no longer suggests moving
  the database aside, which would have orphaned the newer catalog.
- A corrupt `~/.vireo/config.json` is now preserved as `config.json.corrupt`
  before Vireo falls back to defaults, instead of being silently overwritten
  on the next settings change.

- Settings export no longer includes secret values (iNaturalist token,
  Hugging Face token, Google Maps API key); the exported file lists which
  keys were omitted. Importing a backup keeps the secrets already configured
  on the machine unless the file explicitly provides them.
- After-import classification now pauses with an actionable label-download
  message when the selected model cannot run without a species list, instead
  of starting a job guaranteed to fail.
- Miss detection now aligns its default no-subject threshold with the default
  detector confidence floor, avoiding "no subject" misses for photos whose
  bird detection is already visible. Existing installs that had the previous
  defaults persisted in `~/.vireo/config.json` or in the library's saved
  overrides get a one-time migration to the new defaults on next startup;
  any user-customized thresholds are left untouched.

### Changed
- **Wildlife classification is now explicit workflow state.** Adding a species
  no longer creates a redundant `Wildlife` keyword. Existing generated terms
  are retired without disturbing real keyword hierarchies, and Browse now
  groups selected-photo metadata by meaning with dedicated bulk controls for
  including or excluding photos from wildlife processing. Keywords you add by
  hand now record that you added them, so a tag is never mistaken for a
  generated one once its edit history ages out — and that record follows the
  keyword through duplicate merges, keyword renames, and RAW/JPEG pairing.
- **Work Locally handles one folder at a time.** Each top-level folder has its
  own local copy. Stage, sync or discard a single folder, or several together,
  from **Folders and history**.
- **Global detection/classifier cache.** MegaDetector and classifier results
  are now cached for each photo. Changing your detector confidence threshold
  no longer triggers a full reprocess.
- **Threshold is now a read-time filter.** Changes to `detector_confidence` in
  the library settings take effect immediately; you no longer need to rerun
  detection to see previously-subthreshold boxes.
- Legacy detections from prior versions are preserved but pre-filtered. Run
  "Reclassify" once per folder to regenerate them with the new raw storage
  if you want to take full advantage of low-threshold browsing.
