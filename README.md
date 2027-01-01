<p align="center">
  <img src="logo.png" width="200" alt="Vireo logo — a songbird integrated with a camera aperture">
</p>

<h1 align="center">Vireo</h1>

<p align="center">
  AI-powered wildlife photo organizer that respects your filesystem and never hides what it's doing.
</p>

---

Vireo helps wildlife photographers triage thousands of photos. It detects animals, identifies species, scores image quality, groups photos into encounters, and recommends which to keep. This processing runs on your computer and works offline once you've downloaded the models you need.

Vireo runs on Apple Silicon Macs, 64-bit Windows 11 PCs, and x86-64 Linux PCs running Ubuntu or Debian. It works alongside Lightroom Classic by saving metadata such as ratings and keywords in standard XMP sidecar files that Lightroom can read.

## Features

- **Species classification** — Multiple models including BioCLIP, BioCLIP-2, BioCLIP-2.5, and an iNat21 fine-tuned classifier covering 10K+ species
- **Wildlife detection** — MegaDetector v6 for animal/person/vehicle localization
- **Automated triage pipeline** — Groups photos into encounters and bursts, scores quality (sharpness, exposure, composition, noise), and labels each photo KEEP/REVIEW/REJECT
- **Selectable subjects** — Each retained animal gets a suggested crop, species predictions, a quality score, and an exposure suggestion. Vireo chooses the best-quality subject; choose another in the lightbox without changing your saved edits.
- **Subject-aware quality scoring** — Uses SAM2 segmentation masks and DINOv2 embeddings to evaluate the actual subject, not just the frame
- **[eBird](docs/ebird.md)** — Match a checklist to photos from your walk, export species-named JPEGs and track which ones you uploaded.
- **[Google Photos](docs/google-photos.md)** — Upload selected JPEGs, choose one photo per confirmed species for a trip album, or automatically send new favorites. Requires a Google Desktop OAuth client.
- **iNaturalist integration** — Taxonomy lookup and direct observation uploads
- **[Library views](docs/library-views.md)** — Explore one library by date, place, species or physical folder. Save a live view or a fixed snapshot without moving originals.
- **Browse, review, and cull** — Filter, search, rate, keyword, and flag photos in a responsive web UI
- **[Search across metadata](docs/searching-photos.md)** — Combine words with AND, OR, NOT, parentheses, and quoted phrases across file tags, folders, keywords, camera details, and current predictions
- **Virtual copies and snapshots** — Keep independently editable crops and looks of one original, or save named checkpoints. [Using photo versions](docs/photo-versions.md)
- **Non-destructive photo editing** — Adjust geometry, tone, white balance, detail, five-point curves, individual color ranges, and shadow/midtone/highlight grading with reusable presets, selective settings paste, and undoable batch adjustments
- **Correctable subject masks** — Paint additions and removals to subject masks, undo each stroke, and save corrections with local edits. The original AI mask remains available.
- **Range masks** — In the Photo Editor, open **Local → Add Range** to adjust part of a subject or background by brightness and hue. For white feathers against bright water, choose Subject, keep Intersect with range, and raise Minimum until the overlay isolates the feathers. Hide the range and lower Highlights. Save up to eight named adjustments per photo or virtual copy. Use the [range brush](docs/raw-development.md#refine-a-range-with-a-brush) to isolate a detail such as an eye.
- **Progressive editing previews** — A smaller preview updates during adjustments, then refines to the selected zoom resolution after a pause.
- **[Export history](docs/export-metadata.md#export-history)** — See every recorded export of a photo or virtual copy, check whether its saved edit has changed, and reuse its export settings. Find moved files with **Locate** or filter the Library by **Exported** and **Not yet exported**.
- **RAW editing with greater precision** — Keep decoded RAW pixels in floating point through editing, retain highlight detail for exposure adjustments, and export 16-bit TIFFs. See [RAW development](docs/raw-development.md) for processing details and fallback limitations.
- **[Camera-aware denoising](docs/camera-aware-denoising.md)** — Optional camera/ISO-guided noise reduction with image-based fallback, luminance and color filtering, and support for local subject/background edits
- **Focus stacking** — Select the frames of a focus bracket (2–300) in Browse and choose **Actions → Stack focus**. Vireo puts them in the order they were shot, aligns them, and takes each part of the picture from the frame where it is sharpest. Includes current edits and RAW files, works up to full size, and saves a separate JPEG or PNG cropped to the area every frame covers.
- **HDR merge** — In Browse, select 2–12 exposures of one scene (all RAW, or all JPEG/PNG) taken at one aperture and different shutter speeds, and choose **Actions → Merge to HDR**. Hand-held frames are aligned to the first one. RAW frames are merged in scene-linear light, leaving out what each frame's sensor overexposed. Saves a tone-mapped JPEG or a Radiance HDR file, up to full size, without changing the originals. The merge reads originals or full-resolution offline copies, without edits. Choose an output folder when the source folder is offline. Something that moved between frames shows as a ghost.
- **Panorama stitching** — Select 2–12 overlapping photos in Browse, then choose **Actions → Create panorama** (also available by right-click). Includes current edits and saves a separate JPEG or PNG without overwriting existing files. Choose an existing output folder or save beside the first selected photo, then rescan that folder to add the result to Browse. Stitch the photos at 2,048 pixels, 4,096 pixels or full size, on a spherical, cylindrical or flat projection. A panorama can be up to about 178 megapixels, the largest image Vireo can open. Output is 8-bit color and may need cropping to remove black borders. Follow progress or cancel in Jobs. Cancellation takes effect after the current stitching stage.
- **Map view** — Geographic visualization of geotagged photos
- **Manual map pins** — Select photos in Browse and choose **Actions → Set photo pin…**. Click the map, drag the pin, or paste decimal latitude and longitude. In a batch, **Use point** copies a photo’s position into the editor. Photos with saved coordinates start unchecked. Camera GPS, GPX tracks, and reviewed corrections are protected. Saving a pin keeps the place name and changes the map and location-enabled exports. Originals and sidecars stay unchanged. Reopen **Set photo pin…** to move a pin or remove it and return to the current saved place or camera position.
- **Unresolved species alternatives** — Keep possible identities, reasons, and missing evidence together without counting candidates as confirmed species. Resolving an identification or undoing that choice updates the photo in every view. History rejects actions superseded by a newer decision.
- **Photo location review** — In Review Photo Locations, choose **Missing GPS · group by time** to review suggested outings across all available photos or a collection. Preview examples, inspect and split groups, and assign a saved place or custom name in batches. In Map, choose **Browse photos without coordinates** to narrow the current view.
- **GPX track geotagging** — Open **Review Photo Locations → Geotag from GPX**, choose a track, and preview matches for a selection, collection, or all available photos. Supply the camera’s UTC offset if missing. Vireo interpolates within a segment up to the chosen gap (five minutes by default) and skips photos already placed by a track, a map pin or an Audit correction. Choose **Show route** to see the track, or **Locate** to compare a photo’s proposed point with its camera GPS or saved place. Photos with camera GPS or a saved place start unchecked, and each shows how far the track is from its current position. Select them to use the track positions on the map and in location-enabled exports. Place names and the original files stay unchanged, and removing the import brings the camera GPS back. Vireo saves these positions in the catalog only. To remove an import for a folder, open **Audit → Check GPS jumps → Remove GPX coordinates**.
- **Camera clock correction for GPX** — If a camera ran 42 seconds slow, choose **Slow · add time** and enter `42`. Or use **Compare two clocks** to enter the camera and actual date and time at the same moment in the same time zone. Preview the corrected times, position changes, and gained or lost matches. When corrected matches span cameras, choose one camera and save its photos, then repeat with the other clock correction. Vireo groups cameras by model and serial number when available. The correction affects matching only. Capture times stay unchanged.
- **GPS discrepancy review** — Choose **GPS differs from assigned place** in Review Photo Locations to compare photo GPS with assigned places on a map. Adjust the distance threshold (500 meters by default), select photos, and keep their GPS or queue the assigned coordinates for metadata sync. Skipping makes no changes. Kept decisions can be revisited; corrections remain reviewable until written to XMP, and original photo GPS is preserved.
- **Library tools** — Manage smart collections, see detection boxes and a calendar heatmap, reopen reviews, or open **Folders and history**
- **Lightroom migration** — Import keyword hierarchies from `.lrcat` catalogs via XMP sidecars
- **[Verified transfers to network storage](docs/verifying-network-copies.md)** — Verify copied originals on the storage server over SSH when available, with full byte comparison as a fallback
- **Transparent by design** — Live log panel, job progress streaming, the processing steps behind each photo, and full audit system

## Philosophy

- **Your work belongs to you.** Vireo works with your existing files and shares metadata through XMP. [Back up the catalog and managed files](docs/backup-and-restore.md) alongside your photos and sidecars to preserve all your work.
- **AI suggests, humans decide.** You choose what to process, which identifications to confirm, and which photos to keep.
- **Show the user what's happening.** Make progress, errors, and recovery steps easy to understand, with detailed logs available when needed.

See [CORE_PHILOSOPHY.md](CORE_PHILOSOPHY.md) for more.

## Getting started

Follow [Getting started with Vireo](https://vireo.photo/docs/#getting-started) to install the app, import a folder, run Process, and pick your first keeper. See the [download page](https://vireo.photo/download/) for installers and system requirements.

AI models are downloaded automatically on first use.

To use your own BioCLIP-compatible ONNX model, open **Settings → Identification
→ Manage models**. Enter a name and choose the folder containing
`image_encoder.onnx`, `text_encoder.onnx`, `tokenizer.json`, and `config.json`.
Keep any external weight files alongside the encoders. The configuration
specifies the image input size (`input_size`) and RGB normalization values
(`mean` and `std`). Click **Add**, choose **Use This**, and select a species
list for identification. Vireo reads these files in place. Removing the
model from Vireo leaves your folder intact.

64-bit Windows 11 is supported with CPU inference. See
[the Windows support guide](docs/WINDOWS_SUPPORT.md) for optional integrations,
storage coverage, and troubleshooting.

## Preparing photos for publication

In **Highlights → Photos**, use **Prepare best photo** on a species row to compare the entire filtered row, including photos beyond the first page. **✓ Ready** means there is a recommendation for that set of photos. Open it to review the choices. Only **Make best** changes your saved Highlight order.

**Highlights**, **Website**, and **iNaturalist** share local measurements and proposed edits. Vireo shows a separate iNaturalist choice when another finalist scores at least 3 points higher on a 100-point identification scale, which puts more weight on subject detail and size and less on background distractions. These are photographic preferences. You still need to verify the identification.

When new photos enter a row, Vireo shows how many were added. **Update comparison** means an input changed. **Needs review** means Vireo could not make a reliable choice. Opening a page checks the catalog without decoding originals. Preparing again verifies the source files and reuses measurements where possible. A different trip can have different candidates, and Highlights can include predicted species. Each comparison stays within its own filters. The first comparison after upgrading or clearing the cache may take longer.

To save JPEGs from a trip, open its Library view and choose **Highlights → Photos → Life List**. Click **Export photos** to review one photo per confirmed species with your usual export preset. Check the destination and metadata before exporting.

In **Website**, choose a photo selection and the number of photos per species. The checklist and gallery share those photos. **Life List** includes confirmed species even when their photos have no quality score. The **Highlights** gallery can also show predictions and unidentified photos. Only confirmed species count toward the checklist. **Automatically edit photos without saved edits** keeps your chosen photos in place. A saved site with **Previous settings** retains its earlier selection rules until you choose a preset.

Choose **Open on family covers** to start a published website with a directory of families. Selecting a family shows every species grouped by genus. Search common or scientific names, switch to **Split view**, or step through the photographs across families. A selected home page collection has its own sequence below the covers. The guide opens directly from disk and on a static web host. If the Life List has no families, Vireo uses the standard cover page.

Vireo ranks photos using the original or your saved edit. For each unedited finalist it compares the original with gentle and balanced adjustments. When it can identify a single subject, it can also try a subject exposure, a higher-detail version, and a crop. With a reliable mask it can tone down bright foliage and smooth background noise while preserving fur or feather detail.

Vireo scores these edits separately from the photo ranking. It checks subject brightness, eye or subject detail, distracting backgrounds, clipped shadows and highlights, color, noise, sharpening, and framing. Close calls keep the original. Automatic edits apply only to the prepared output and leave your saved edits and catalog decisions alone. Review automatic edits in the job results. Turn off automatic editing to use only saved edits.

In **iNaturalist**, use the [Library sidebar](docs/library-views.md#compare-a-view-with-inaturalist) and trip filters to choose photos. **Prepare all** works through the species shown in the background, skipping rows marked **✓ Ready**. **Prepare best photo** compares one species. Neither action uploads anything.

If the recommendations differ, choose one and select **Review observation**. The dialog uses the selected photo’s date and location. **Already observed** tracks your iNaturalist observations separately from preparation. **Send this photo** keeps the frame you’re looking at.

Compare the small **Original** with the larger **Photo to send**. **Your edits** means Vireo will use the crop and adjustments you saved. If you see **Automatic edits**, you can uncheck **Use automatic edits for this photo** to send the original or choose **Keep editing** to open the suggestion in the editor. Choose **Save Changes**, then **Back to iNaturalist** to review the result before sending.

For a second angle of the same individual, compare **Suggested views** or choose **Add view**. Suggestions use nearby photos with subject analysis and may be empty. Check that they show the same individual. Only views you add go into the observation. **Move up** changes the photo order while the date and location stay with the original selection. Use **Add observation** for a separate sighting. Review tags, coordinates, and geoprivacy before sending.

Publish multiple views together from Vireo. The **Review on iNaturalist** form accepts one photo. For a manual upload, group the exported JPEGs into one observation on the upload page.

Turn on **Save local copies** to keep the exact upload JPEGs, or choose a preset for a separate export with its own size and metadata. Check the preset’s location setting if the photos are sensitive. Open **Publication history** on any included photo to find saved files, check attachment status, or see local website builds. If an upload was interrupted, check the observation on iNaturalist before sending anything again.

### Connecting iNaturalist for automatic token renewal

Open **Settings → Integrations → iNaturalist** on the computer running Vireo. Choose **Connect to iNaturalist**, approve access in your browser, and return to Vireo. You’ll see the connected username before you send an observation. Vireo renews the 24-hour upload token when needed, including after a restart.

Vireo includes its public iNaturalist application ID. Each user signs in with their own account. To use a different registration, expand **Use a custom iNaturalist application (optional)** before connecting.

1. Check [your iNaturalist applications](https://www.inaturalist.org/oauth/applications) for an existing registration. If needed, [request app owner access](https://www.inaturalist.org/oauth/app_owner_application) and [register your application](https://www.inaturalist.org/oauth/applications/new).
2. Leave **Confidential** unchecked and set the redirect URI to `http://127.0.0.1/oauth/inaturalist/callback`. Vireo adds its current local port during sign-in.
3. Enter the public **Application ID** in Vireo. A maintainer can also set `VIREO_INAT_CLIENT_ID` before the first connection. Saved connections take precedence. Keep the application secret private. Vireo uses [iNaturalist’s authorization code flow with PKCE](https://www.inaturalist.org/pages/api%2Breference#auth).

**Disconnect from this device** removes Vireo’s saved authorization from your system credential store. To revoke access at iNaturalist, visit [authorized applications](https://www.inaturalist.org/oauth/authorized_applications). A previously saved manual token remains available after disconnecting. You can clear it in Settings.

## Working with videos

Open **Library tools** in the library sidebar and choose **Manage videos…** to scan a folder of MP4 and MOV files in place. You can also press **⌘K** or **Ctrl+K** and search for **Manage videos**.

**Manage videos** lists your clips and plays them. Search by species, filename, date, keyword or folder, or narrow the list to picks, rejects, 4–5 stars, 4K, high frame rate or clips under a minute. The Browse grid shows photos only.

To copy clips alongside photos from a card, select **Also copy all MP4 and MOV clips to Videos** in Import. Choose a direct destination on a local or mounted drive. Vireo preserves the source folder structure under `Videos/`, verifies the copies by hash, and leaves the card alone. Check your backups before formatting a card. Video files are outside Vireo’s photo cleanup workflow.

Install FFmpeg and FFprobe on your PATH for metadata, previews, frame extraction, and wildlife analysis. If your browser cannot play the original codec, use **Prepare playback copy** with an FFmpeg build that includes libx264 and AAC. Cached copies can be evicted when the 4 GiB cache fills. Keep the original for full-resolution frame extraction.

- **Save to XMP sidecar** writes ratings, flags, and added keywords next to the clip, for example `bird.MOV.xmp`. Scanning in place means this writes to the source folder.
- **Preview frame** lets you check the image before saving a full-size JPEG to an existing folder. Saved frames appear in the photo catalog.
- **Find wildlife** uses the animal detector and an installed species model to check up to 120 frames. Brief sightings can be missed. Select a timestamp to review a suggestion, or pause anywhere in the clip and enter the species yourself.
- **Confirm sighting** records a species at the current playback time in the library. Only confirmed sightings count toward your Life List. Nearby sightings of the same species in one clip form a video encounter. Open an encounter from a species card to return to that moment. Use **Remove** beside a sighting to correct it. These records stay in the catalog and do not change XMP keywords.
- Rejected clips stay out of the Life List. Photo trips, public website publishing, and photo exports remain photo-only.

## Backup and restore

Open **Storage** to see what Vireo keeps on each drive, review cleanup
and choose how much space to use for previews and editing. See the
[storage guide](docs/managing-storage.md) for offline use and cleanup options.

Vireo backs up the catalog daily by default. In **Settings → Storage & Backups**
you can also choose a second drive for verified copies. Keep a separate backup of your photos,
sidecars, and Vireo data folder in case the drive fails. The
[backup and restore guide](docs/backup-and-restore.md) covers restoring a
catalog backup or upgrade snapshot and moving Vireo to a new Mac or Windows PC.

If Vireo cannot open, use [Startup Recovery](docs/backup-and-restore.md#if-the-desktop-app-cannot-start)
to retry, try temporary app settings, or review catalog backups.

## Catalog compatibility

Catalog schema version **11** is the oldest this release can upgrade directly.
This is the version stored in the catalog, not the Vireo app version. If the
catalog is older, Vireo shows its path and schema version and leaves it unchanged.
Keep the original if you need its edits or organization. If the catalog was
created by a newer Vireo release, update Vireo rather than starting fresh.

## Assistant workflows

Connect an assistant in **Settings → Integrations → AI assistants** to use
Vireo's [built-in guides](skills/README.md) for importing, reviewing bursts,
checking subject evidence, editing, exporting and troubleshooting.
Assistant exports respect the selected preset's GPS setting. Without a
preset, they omit GPS unless you request it.

## Troubleshooting

For a failed job or a job that completed with gaps, open **Jobs → Troubleshoot**.
Review the summary and copy it into any chat, or choose **Review GitHub issue**
to edit a report without using an assistant. The summary leaves out photos,
locations, paths and raw logs. Error clues are keyword matches and can be wrong.

If you connected Claude Desktop or Codex in **Settings → Integrations → AI assistants**,
the desktop buttons open a new chat for you to review and send. Vireo supplies
the troubleshooting guide automatically when the assistant reads the case. Keep Vireo
open. If the app doesn't open, use **Copy connected prompt**. A case expires
after 30 minutes or when Vireo quits. Reopen Troubleshoot to start a fresh case.

Open **Help → Check System Health** or press **F1** and choose **Check System
Health**. Review the catalog, backups, disk space, photo folders, pending
metadata changes, identification models, and ExifTool in one place. Use
**Check folders** for a live scan after reconnecting a drive.

Expand **Diagnostic summary** to preview what **Copy summary** puts on your
clipboard. It excludes names, paths, and logs. **Report issue** opens a
separate form where you can choose whether to include more diagnostics and
review the report before sending it.

## Uninstalling

To reclaim disk space before uninstalling, choose **Vireo → Uninstall Vireo…**
on Mac or **Settings → Storage & Backups → Uninstall Vireo…** in the desktop
app. You can remove downloads and caches while keeping your catalog and photos.
If you already removed the app, see the [manual cleanup guide](docs/uninstalling.md).

## Developing from source

### Requirements

- Python 3.14+
- A GPU is recommended for classification but not required

### Install for development

```bash
git clone https://github.com/jss367/vireo.git
cd vireo
pip install -e ".[dev]"
```

For a development environment using the committed dependency versions:

```bash
uv sync --locked --extra dev
```

With this environment, prefix the Python commands below with
`uv run --locked --extra dev`.

Pose model conversion requires separate environments; see the
[pose model export setup](scripts/model-export/README.md).

### Run

```bash
python vireo/app.py --port 8080
```

Then open [http://localhost:8080](http://localhost:8080).

### Experimental RAW subject exposure analysis

On the Process page, enable **RAW subject exposure (experimental)** before
starting a full process run. The pipeline decodes supported RAW files into
linear, 16-bit-derived RGB and meters each detected subject through its own
segmentation mask. Exposure changes are limited to ±2 stops and constrained
by subject highlights. A broad acceptable brightness range helps preserve
naturally dark and white plumage. Corrected crops are encoded as sRGB for
species identification. Browsing previews, originals, and edit recipes are
unchanged.

Each detection's analysis record retains its exposure adjustment, original
and corrected quality measurements, and clipping estimates. Highlight
measurements exclude a narrow mask boundary to reduce sky contamination;
tiny or thin masks fall back to the full mask and record that fact. Clipping
is measured on the analysis-resolution rendered RGB, not the sensor mosaic;
it does not establish whether sensor highlights are recoverable. Existing
photo quality scores use the primary subject's corrected detail/noise
measurements while retaining its uncorrected exposure measurements.

This option is off by default and applies to the full Process pipeline,
including API runs with `raw_subject_analysis: true`. It recomputes
classification and quality instead of reusing normal results. It requires
the configured subject segmentation model (downloaded on first use), adds
RAW decoding and masking work, and falls back to the normal image path for
unsupported RAWs or unavailable subject masks. A one-frame memory cache
shares the RAW decode across subjects within each stage's pass. JPEGs use
the normal path. Metering uses a reduced-resolution proxy; classification
crops come from native 16-bit pixels before resizing, retaining small-subject
detail. Classification keeps one native 16-bit RGB frame in memory, so large
RAWs require additional memory. Per-subject reports are stored in the catalog's
`subject_raw_analysis` table; they are not yet shown in review cards.

Identification accuracy and ranking improvements still need evaluation on
real backlit, mixed-light, dark-plumage, and white-plumage photographs before
enabling this by default.

## Tests

See [Photo quality checks and release review](docs/photo-review.md) for camera
references, browser screenshots and automatic Codex review before publication.

```bash
python -m pytest tests/ vireo/tests/ -q
```

The full unit suite is ~7.5k tests (3-4 minutes locally on all cores). To run
only the tests your branch can affect, download the per-test coverage map
that the post-merge "Full tests" workflow publishes, then let the selector
map your diff onto it:

```bash
python scripts/select_tests.py fetch-map          # once per day or so; needs `gh`
python scripts/select_tests.py --run -- -n 4 -q
```

`select_tests.py --explain` shows why each changed file selected what it
did. PR CI runs the same selection on Linux; the complete suite on all three
OSes runs after merge (`.github/workflows/test-main.yml`). Add the
`ci-full-suite` label to a PR to force the full suite there. Module-level,
structurally ambiguous, and test-harness changes also use the full-suite
fallback because import-time dependencies cannot be narrowed safely from line
coverage.

For offline grouping experiments with cached predictions and current human labels,
see the [encounter evaluation tool](tools/encounter-evaluation/README.md). It has a
separate development environment and is excluded from the application bundle.

To check model storage against the real Hugging Face client and download service:

```bash
VIREO_REAL_HUB_TEST=1 python -m pytest vireo/tests/test_hub_download_real.py -q
```

This opt-in check downloads a pinned, public 540 KB test model into isolated
temporary caches. It verifies that Vireo retains one model payload and that
the historical cache-then-copy flow retains two. It requires network access
and leaves user model and cache folders untouched; default tests skip it.

## Scripting & automation

Vireo exposes a small stable HTTP API under `/api/v1` for scripts and agents. A running instance advertises its port and auth token via `runtime.json` in its data folder (`~/.vireo` for existing installations). See [docs/headless-api.md](docs/headless-api.md) for discovery, spawning a headless instance, authentication, and a worked `curl` example. Vireo is also an MCP server (`vireo-server --mcp`), so Claude Code, Claude Desktop and other MCP clients can search, view, flag, rate and tag photos on your own Claude subscription; Settings shows the connection command.

## License

Vireo's original code is licensed under the [MIT License](LICENSE).
Third-party code, data, and model weights retain their respective licenses;
see [Third-party notices](THIRD_PARTY_NOTICES.md) and the applicable upstream
license terms. In particular, the bundled darktable camera noise measurements
remain licensed under the GNU General Public License, version 3 or later.
