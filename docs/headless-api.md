# Vireo headless API

Vireo is primarily a desktop app, but its Flask server also exposes a small
stable HTTP API for scripts and agents. This page documents what callers can
rely on.

## Using Vireo from Claude (MCP)

Vireo is also a [Model Context Protocol](https://modelcontextprotocol.io)
server, so Claude Code, Claude Desktop and other MCP clients can work on the
catalog on the subscription you already have: search photos, look at them,
read burst rankings, and set flags, ratings and keywords. Every write goes
through the same routes the app uses and is one Undo step in Vireo, with two
exceptions that Undo cannot reverse: exported files, and the review results,
boxes and predictions a Process run replaces. Both start only from a preview
that says what would be written or replaced.

The server runs as a subprocess of the client and talks to the running Vireo
over the API below, so Vireo must be open (or started headless) while the
assistant works. It never starts an instance itself.

Settings shows the exact command for your install under **Claude and AI
assistants**, with a Copy button. From a checkout it is:

```bash
claude mcp add vireo -- python /path/to/vireo/app.py --mcp
```

and from the packaged app it is the sidecar binary, for example
`/Applications/Vireo.app/Contents/MacOS/vireo-server --mcp`. For Claude
Desktop, paste the JSON from the same Settings section into
`claude_desktop_config.json`.

`GET /api/system/mcp-config` returns the command, the Claude Code one-liner
and the Claude Desktop JSON for the running install.

In `list_folders`, `is_library_root` marks folders added as library roots.
In `preview_process`, each unfinished job includes its `catalog_id`.
The corresponding `is_workspace_root` and `workspace_id` fields remain
available for older clients. Changing Library views leaves these values unchanged.

Import measurement tools include `start_import_review`, `report_import_review` and
`get_import_review`. Use `get_import_review_queue` to resume a task and
`retry_import_review_analysis` for explicitly selected recovery.
See [Review effort by import](#review-effort-by-import).

Available tools include `vireo_status`, `list_photo_views`, `browse_photo_view`,
`list_folders`, `list_collections`, `search_keywords`, `search_photos`,
`find_photos_by_text`, `get_photo`, `view_photo` (the preview, the
thumbnail, the unedited source frame or the detected subject as an image),
`list_bursts`, `burst`, `focus_crop`, `contact_sheet` (up to 12 photos in one
labeled image; see [contact sheets](#contact-sheets)), `set_flag`,
`set_rating`, `add_keyword` and `remove_keyword`. Identification tools are
`get_species_evidence`, `preview_species_assignment` and
`apply_species_assignment`; see [species review evidence](species-review-evidence.md).
`list_bursts` pages through a folder's bursts with the reasons each needs a
reviewer, `burst` returns one burst's evidence pack without its image URLs, and
`focus_crop` returns a 1:1 crop with the facts its `X-Vireo-Focus-*` headers
carry and notes on what would make it misleading; all three read the routes in
[burst adjudication](#burst-adjudication).
`get_edit`, `suggest_crop`, `suggest_tone` and `view_edit` read and try edits
without saving; `save_edit` saves one as an Undo step and refuses to replace an
edit the photo already has, and `save_edit_copy` keeps a look beside it as a
virtual copy. `list_export_presets`, `preview_export` and `start_export` export
files: the preview returns a one-use token, and the export is refused when
anything the preview described has changed. `get_job` follows any job.
`list_processes`, `preview_process` and `start_process` run detection, species,
masks, quality and grouping the same way: the preview says what each stage would
do and what the run would replace, and the run covers exactly the photos it
described. `cancel_process` stops one.

### Built-in workflows

`get_workflow_guide()` lists the [bundled skills](../skills/README.md).
Pass a name such as `vireo-import` to read the instructions without a
catalog connection. The import guide covers transfer and verification in
Vireo and review through the assistant. Starting an import review does
not start a copy. `run_subject_audit` runs the same library check as Audit
and records its time and finding count. It returns counts and paged
findings, Highlights candidates and references. Each page reruns the check.

**Location in exports.** Omit `include_location` in `preview_export` to
inherit the preset's selection. Without a preset, this omits GPS. Passing
`true` or `false` overrides only location. Earlier versions added location
by default. Check `metadata.requested_fields` before using the preview token.
Coordinates available on a photo need not be included in the export.

### Species selection and review

`best_of_each_species` and `choose_best_photo` list and settle the best photo of
each species for a trip, a year or everything; see
[the best photo of each species](#the-best-photo-of-each-species).
For a website representative, call `start_representative_review` with a confirmed
species, follow the job with `get_job`, then read `get_representative_review`.
The latter returns the active catalog number, ranking weights and comparisons.
Use `record_representative_preference` only to pass on a photographer's explicit
decision, with that catalog number and both photo IDs. A reviewer's own picks
belong in `choose_best_photo`. See [species photo review](library-views.md#review-species-photographs).
`view_photo(view="subject", detection_id=...)` addresses the exact animal region,
and `get_photo` includes saved `species_assignments` and their provenance.
Use `list_assignment_conflicts` to find disputed labels and `review_species_assignment`
to report or resolve a conflict. [Species assignment review](species-label-provenance.md#conflicting-evidence-on-a-saved-assignment)
For linked taxa, photo-detail keywords and assignments also share `display_name`
(the catalog's preferred common name, falling back to the scientific name),
`synonyms` (alternate saved keyword names for that taxon), `scientific_name`,
`taxon_id` (local catalog ID), and `source_taxon_id` (iNaturalist ID).
The detail panel shows the preferred name with visible synonyms. Stored
`keywords[].name`, `species_assignments[].species`, and the legacy `species`
summary retain their export/curation spellings. For example, a summary of
“Common starling” and a saved “European starling” keyword refer to one assignment
when their display metadata identifies the same *Sturnus vulgaris* taxon;
alternate names do not create extra assignments. Unlinked labels keep their
stored names without an inferred taxon or synonym relationship.
An explicit source taxon ID takes precedence over a local taxon link. If that
source taxon is absent from the catalog, details retain its source ID and stored
label without borrowing a name or synonyms from a conflicting local taxon.
`reject_region(detection_id, reason, source?)` records that an inspected region
holds no animal (a stump the detector boxed and the classifier ranked), and
`restore_region` reverses it; both are one Undo step in Vireo and are described
with the rest of the subject verdict in the species review evidence page.
Both are marked destructive: on a person or vehicle region a reviewer had kept
as an animal, either one takes the keep back, which deletes the region's
unreviewed species predictions. The result then carries `predictions_removed`
and a `notice` to pass on to the user.
Every photo row (`get_photo`, `search_photos`, `find_photos_by_text`) carries
the app's own analysis readiness, read from
`POST /api/photos/analysis-readiness` (one call per returned page):
`quality_analyzed` is true only when subject analysis is complete for the
photo's current inputs and settings (readiness `eligible`), `analysis_status`
is `not_run`, `incomplete`, `failed`, `complete` or `unknown` (the readiness
call failed, with the error in `analysis_explanation`), and `analysis_reasons`
holds the readiness codes. With `segmentation_no_subject` (status `incomplete`),
segmentation found no subject in the selected region. The photo stays in
review and has no subject measurements for ranking. Process reuses this
answer until the primary region, segmentation model, or source frame changes.
Retry runs segmentation again on request. The legacy code `empty_subject_mask` (status `incomplete`)
means segmentation ran on the detected region and found no subject: the stored
mask has no pixels, so the photo has no subject measurements, is not ranked,
and a later Process run segments it again. Quality fields such as `quality_score` can be
present before analysis is complete (a Process run writes them before
segmentation finishes); `quality_preliminary` is then true and the numbers
are not comparison evidence. A photo's `quality_score` measures its own subject
region, and a burst frame's `quality` is a composite ranked within that burst;
they are different measures and are not compared with each other. `get_photo` adds the readiness `explanation` as
`analysis_explanation`; `burst` frames carry `selection_eligible`,
`analysis_status` and `analysis_reasons` from the ranking itself. A frame
whose reason is `subject_mask_smaller_than_neighbors` has complete analysis
but is not ranked: among the frames shot within three seconds with an
overlapping subject box, more than half (and at least two) have a mask over
four times the size of its own, so its measurements describe a fragment of
the animal. Its `reasons` give
the sizes compared. A frame whose reason is
`subject_region_differs_from_neighbors` has complete analysis and is not
ranked either: the nearest frames before and after it (at most half a second
apart) have the subject in one place that its own subject box does not touch,
at least two more of the frames within three seconds have the subject there
than where this frame has it, and the detector stored a region at that place
in this frame too that is not an animal subject (labeled a person or a
vehicle, or below the confidence floor). Its measurements probably describe a
leaf, a second animal or another object. An animal that moved is not marked,
because it leaves no region behind, and neither is a frame where that place
holds an animal subject: the picture has two animals, which is the burst
reason `multiple_subjects`. A burst holding a marked frame carries the review
reason `subject_region_differs_from_neighbors`.
`set_flag` accepts optional
`source` (who decided, up to 60 characters) and `reason` (why, up to 300);
`get_photo` returns the current `flag_note` with only flag, source, reason,
description and timestamp fields. The server reads `runtime.json` on every call;
`VIREO_URL` and `VIREO_TOKEN` override it for tests and second instances
(both required, and restricted to numeric `http://127.0.0.1` or `http://[::1]`
origins). URL names, user-info, paths, queries and fragments are refused. HTTP
redirects and environment proxies are disabled. Status does not read or report
a default-instance catalog path. Design: `docs/plans/2026-10-17-mcp-server-design.md`.

## Troubleshooting a job

Choose **Troubleshoot** on a failed or incomplete job in Jobs. The connected
prompt includes a random case reference. Keep Vireo open and send the prompt
in an assistant with Vireo connected. When the assistant calls `get_error_context`,
Vireo includes the [troubleshooting guide](../skills/vireo-troubleshoot/SKILL.md)
in the response. You can use it without installing a skill or downloading the source.

These five read-only tools take the same `case_id`. The reference retrieves
one snapshot from the running app through the authenticated
`GET /api/v1/troubleshooting/<case_id>` route. Vireo keeps up to 64 cases
in memory. A reference expires after 30 minutes or on restart.

| Tool | Evidence |
| --- | --- |
| `get_error_context` | Job type, outcome, app version, operating system and recorded import counts when available |
| `get_recent_errors` | Categories from the selected job's retained errors, based on keyword matches |
| `get_job_logs` | Up to 40 recorded steps in plan order, with statuses and error categories |
| `get_system_health` | Current catalog check, free space on Vireo volumes, identification readiness and ExifTool availability |
| `prepare_issue_report` | Suggested title and body for the user to review, with no external request |

A case does not grant extra permissions or restrict an assistant's existing
tools. The troubleshooting tools omit raw messages, paths, photos, credentials
and coordinates. A null health reading means the check was unavailable.
Current readings cannot establish conditions during the job.

## Discovering a running instance

When the Vireo sidecar starts (either as part of the Tauri GUI or directly
from the command line), it writes `runtime.json` in the active data folder:

- Existing installations: `~/.vireo/runtime.json`.
- Fresh macOS installations: `~/Library/Application Support/Vireo/runtime.json`.
- Fresh Windows installations: `%LOCALAPPDATA%\Vireo\runtime.json`.
- Fresh Linux installations: `$XDG_DATA_HOME/Vireo/runtime.json`, falling back
  to `~/.local/share/Vireo/runtime.json`.

The [storage guide](uninstalling.md#default-folders-and-upgrades) describes
layout selection and environment overrides. From a source checkout, resolve
the exact path with `python -c 'from vireo.app_paths import default_path; print(default_path("runtime"))'`.

Example runtime contents:

```json
{
  "port": 54321,
  "pid": 12345,
  "version": "0.8.28",
  "build_commit": "0123456789abcdef0123456789abcdef01234567",
  "db_path": "/home/you/.vireo/vireo.db",
  "started_at": "2026-04-22T19:30:00Z",
  "mode": "gui",
  "token": "…"
}
```

The file is `chmod 600` (user-only read) because the token is sensitive.

**Liveness:** treat `runtime.json` as authoritative only after confirming
`GET http://127.0.0.1:<port>/api/v1/health` (with the token) returns 200.
If the file is stale (process died without cleanup), the next sidecar start
will replace it automatically.

The desktop app reuses a live server only when its version and full build
commit match the app. Vireo records both at server startup, so updating a
checkout while its server runs cannot change the recorded build. Older
servers may omit `build_commit`, and a server without build information
writes `null`. In either case, Startup Recovery leaves the server running.

If the builds differ or Vireo cannot verify the build, let any jobs finish.
Quit the other copy of Vireo or stop the separately launched server. If a
service manager restarts it automatically, pause that service first. Choose
**Retry startup** to check again and start the bundled server when the
catalog is free.

## Spawning a headless instance

If no instance is running, spawn one from the installed binary. The path
depends on how Vireo was installed:

```bash
# macOS (.app bundle)
/Applications/Vireo.app/Contents/MacOS/vireo-server \
  --headless --port 0

# Linux (run the server module directly from a checkout)
python vireo/app.py --headless --port 0
```

`--port 0` picks a free port. Poll the selected `runtime.json` path until it appears
(typically <2 s), then read the port and token from it.

**Only one Vireo instance can run at a time.** If the GUI is already open,
the headless spawn will exit with a non-zero status and print a JSON error
to stderr:

```json
{"error":"already_running","port":54321,"pid":12345}
```

In that case, just connect to the running instance using the port and token
in `runtime.json` — both modes serve the same API.

## Authentication

Every `/api/v1/*` request must include the token from `runtime.json`:

```
X-Vireo-Token: <token>
```

Missing or wrong token → 401.

## Stable endpoints

Endpoints under `/api/v1` are covered by a semver contract: breaking changes
require bumping the version prefix. Everything else under `/api/*` is
internal to the GUI and may change at any time.

Current stable set:

| Method | Path | Description |
| --- | --- | --- |
| GET  | `/api/v1/health` | Liveness probe. |
| GET  | `/api/v1/version` | `{"version": "x.y.z", "build_commit": "<full Git commit>"}`. The packaged version matches About Vireo; About also shows the first 12 commit characters. `build_commit` is `null` when unavailable (for example, older bundles). |
| POST | `/api/v1/shutdown` | Gracefully stop the sidecar. |
| GET  | `/api/v1/photos` | List/search photos in the library. |
| GET  | `/api/v1/photos/<id>` | One photo's metadata. |
| POST | `/api/v1/review/imports` | Start or resume [review measurement](#review-effort-by-import) for one or more import collections. |
| POST | `/api/v1/review/imports/activity` | Record a batch of inspections or outcomes without editing photos. |
| GET  | `/api/v1/review/imports` | Read a report or page through the catalog’s review history. |
| GET  | `/api/v1/review/imports/queue` | [Resume a task or inspect a whole group](#resume-an-import-review). |
| POST | `/api/v1/review/imports/proposals` | [Save, reveal or audit a proposal](#save-and-check-import-proposals). |
| POST | `/api/v1/review/imports/apply` | Apply the exact released species additions from a preview. |
| POST | `/api/v1/review/photos` | Read catalog fields and save conditions for up to 200 photos. See [Automated photo review](#automated-photo-review). |
| GET  | `/api/v1/review/groups` | Read saved group membership and pending grouping jobs for one collection. |
| GET  | `/api/v1/collections` | Collections in the library. |
| GET  | `/api/v1/collections/<id>/photos` | Photos in a collection. |
| GET  | `/api/v1/keywords` | Keyword tree. |
| POST | `/api/v1/photos/<id>/flag` | Set one photo's flag (requires a JSON object and an explicit `flag`; malformed input returns 400): `{"flag": "none"\|"flagged"\|"rejected", "source"?: str, "reason"?: str}`. `observed_flag` optionally compares the displayed flag under the flag-write lock; drift returns 409 `flag_conflict` without writing. `observed_workspace_id` optionally guards the displayed catalog (409 `workspace_changed` on drift). `source` (≤ 60 chars) is who decided, `reason` (≤ 300) why; both land in edit history and a durable current note. The Undo panel retains the audit text; `flag_note` describes only the current attributed write. Any later flag write, including Undo/Redo, conservatively clears the current note. |
| POST | `/api/v1/batch/flag` | The same for `{"photo_ids": [...], "flag": ..., "source"?, "reason"?}`; one undoable edit. IDs must be positive integers below `2**63`. With `"report_leader_changes": true`, new picks also return `leader_changes`: `[{"species", "before", "now"}]` for each species they now lead in the whole library. |
| GET  | `/api/v1/photos/<id>/burst-evidence` | The burst around a photo as an evidence pack: ranked frames, feature coverage, ambiguity reasons, 1:1 crop URLs. `margin`, `focus_size`, `gap_seconds`, `max_photos`. |
| POST | `/api/v1/photos/burst-evidence` | The same pack for an explicit `{"photo_ids": [...]}` selection. Supply at least two distinct visible photos, or one for selected-subject evidence. |
| POST | `/api/v1/photos/species-evidence` | Read-only identification evidence for 1–100 exact unique `photo_ids`: subjects, model candidates, score meanings, uncertainty, list provenance and bound crop URLs. No automatic continuity or assignment claim. |
| GET  | `/api/v1/photos/<id>/focus-crop` | Unresampled JPEG inspection window. Unmasked crops default to head inspection for the active subject or a pinned subject generation. `size` (128–1024, default 512); `basis` (`auto`, `head`, `eye`, `subject`, `frame`); `basis=head` inspects current head landmarks or the measured eye for `detection_id` (defaults to the active subject) on the matching original rendition, falling back to the photo's own eye keypoint when it lies on that subject's current mask (`photo_eye`, only without `detection_id`) and then to the subject center. Add `anchor=eye` to prefer a measured eye before head landmarks. An eye-centered response includes the stored `X-Vireo-Focus-Eye-Detail` when available. New subject analyses also supply `X-Vireo-Focus-Eye-Box` as normalized x, y, width and height in the upright source frame. Pass `analysis_key` to pin the generation. `X-Vireo-Focus-Source-Edges` lists the source boundaries reached by the window. `center=x,y` uses normalized coordinates in the unedited upright source raster, before any crop/rotation recipe; `source` (`auto` default, `working`, `original`): working requires a usable working copy and returns 404 without decoding an original when absent; auto prefers the aligned original for RAW photos, selected subjects, and masks. For other crops it prefers the working copy unless it is downsized; `mask=1` shades pixels outside the SAM mask at the default or manual center. An unavailable, stale, or geometry-incompatible mask returns a JSON error (404). An empty valid mask shades the entire window. Headers: `X-Vireo-Focus-Basis` (`head`, `eye`, `photo_eye`, `subject`, `frame`, `point`), `X-Vireo-Focus-Eye-Status` (`located`, `photo_level`, `unbound`, `disabled`, `model_unavailable`, `identity_unavailable`, `not_located`), `X-Vireo-Focus-Center`, `X-Vireo-Focus-Window`, `X-Vireo-Focus-Source` (`working_copy`, `original`), `X-Vireo-Focus-Raster-Size`, `X-Vireo-Focus-Original-Scale` (decoded pixels per original pixel, `unknown` without catalog dimensions), `X-Vireo-Focus-Mask`. |
| GET  | `/api/v1/photos/contact-sheet` | One JPEG holding up to 12 photos, each in a numbered, labeled cell, with per-cell status in the `X-Vireo-Contact-Sheet` header. `photo_ids` (comma-separated), `view` (`subject`, `frame` or `source`), `columns`, `labels`. See [contact sheets](#contact-sheets). |
| GET  | `/api/v1/species-best` | The best photos of each species within a scope, each with the decision behind its first photo. See [the best photo of each species](#the-best-photo-of-each-species). |
| POST | `/api/v1/species-best/choose` | Record that one photo is the best of a species among others: `{"species": str, "photo_id": int, "over"?: [int], "folder_id"?, "collection_id"?, "rules"?, "source"?: str, "reason"?: str, "check_library"?: bool}`. |
| GET  | `/api/v1/folders/<id>/bursts` | List a folder’s bursts with coverage, provisional rankings and review reasons. Use `limit` and `offset` to page through bursts. `margin` sets the relative sharpness gap for a close call (default 0.10). |

### Review effort by import

Open **Import photos → Review effort by import** for the catalog’s
history and downloadable reports. Measurement is opt-in. The report counts
work explicitly recorded by a review client. Image requests, model predictions,
catalog edits and their undo history do not establish who inspected a photo.
An unreported decision stays pending. Corrections and withdrawals must be
reported separately. Reporting never changes labels, flags or originals.

Start with `POST /api/v1/review/imports` or `start_import_review`.

```json
{"expected_workspace_id":2,"run_key":"import-47","collection_ids":[47,48],"tasks":["species","quality"]}
```

Use the requested tasks and the recorded import collections for the shoot,
including any recovery attempts. The denominator is the union of their unique
photo IDs **at tracking start**, including offline photos. Check membership
against the import manifest before starting. A changed collection size or an
unavailable photo blocks enrollment. Later collection changes do not revise
the denominator. Reuse the same key and scope to resume. The response includes
`photo_count` and `revision`. Keys and request IDs are 1–96 characters long,
start with an ASCII letter or digit and may also contain dots, hyphens or
underscores. Use opaque identifiers without private locations or paths.

For each group of 1–500 distinct photos with the same outcome, send
`POST /api/v1/review/imports/activity`. The `report_import_review` tool
supplies `actor` as `agent`. Other clients can explicitly report
`photographer` activity. Keep these observations alongside the decision journal.

```json
{"expected_workspace_id":2,"run_key":"import-47","request_id":"quality-1","expected_revision":0,
 "actor":"agent","task":"quality","activity":"decide","photo_ids":[71,72,73]}
```

| Activity | Meaning | Counts an inspection |
|---|---|---|
| `decide` | Completed an individual judgment, including deliberately leaving a flag unchanged | Yes |
| `inspect` | Looked at a photo, decision pending | Yes |
| `defer` | Examined the photo and put the comparison on hold | Yes |
| `unresolved` | Reviewed but unable to resolve the case, including a second unidentified subject | Yes |
| `audit` | Checked the result without changing the decision | Yes |
| `assist` | A decision depended on this reviewer’s judgment without a new inspection of this photo | No |
| `approve_batch` | Approved unchanged Vireo proposals in bulk | No |
| `reopen` | Withdrew a decision, including after Undo | No |
| `unknown` | Attribution unavailable | No |

Count one inspection per assessed photo in a contact sheet. Send one activity
for that visit. A decision on a later visit counts again. Record one species
outcome per photo, covering every subject. Use `assist` for labels that
depend on a reviewer choosing an anchor without inspecting the target.
Never report manual group edits as Vireo proposals. Each accepted
`approve_batch` request counts as one batch. It cannot erase the need for
individual judgment or settle a deferred, unresolved or unknown case.

Persist each request before delivery and use the returned `revision` for the
next write. An identical retry returns `duplicate: true`, its original
`recorded_revision` and the current `revision`. Reusing a request ID for
different content, a stale revision, a different catalog key or leaving the scope
returns 409. Reconcile with the journal before continuing. Never repeat a photo
edit to retry a measurement.

Read `GET /api/v1/review/imports?expected_workspace_id=2&run_key=import-47`
or call `get_import_review`. Omit `run_key` for ten recent runs and use
`next_before` as `before` for older pages. Each task reports mutually exclusive
outcomes and separate inspection totals. The overall agent rate is 1,000 times
unique photos inspected in either task divided by the frozen count. The Vireo
share counts photos with reported batch approval on every requested task,
without individual judgment. Post-decision audits count toward effort.
Pending, deferred and unresolved photos stay in the denominator.

These are client-reported measurements. They cannot independently verify
proposal origin, infer missing work or establish photographic quality. Compare
runs with similar subject mix, requested tasks and completion, and check
missed keepers and incorrect identifications separately.

### Resume an import review

Open **Import → Review effort by import** and select a task, or call
`get_import_review_queue`. The desktop and connector use the same read.
An example request for quality review is
`GET /api/v1/review/imports/queue?expected_workspace_id=2&run_key=import-47&task=quality`.

The default `show=open` skips completed groups. Use `show=all` for an audit.
`show=blocked` includes deferred and unresolved decisions, later changes,
missing or partial groups, offline folders and frames without a retained animal
region. `show=ready` selects other open groups. Open a group to check detailed
analysis readiness. A detected subject alone cannot establish focus or identity.

Pages hold 1–50 groups (`limit`, default 10). Pass `next_cursor` as `cursor`
with the same filter. Group keys and cursors cover the run, revision, task,
visible catalog state, detected regions and grouping. Refresh from the first
page on a 409 or after a report. Saved bursts stay whole within the frozen
import. Check `unavailable` for lost access or removed photos. Frames outside
saved bursts appear individually with `grouped=false`. Check `grouping_jobs`
before treating comparisons as final.

Send `group_key` from a group's `key` instead of pagination arguments to get
every frame in capture group order. Use `pending_ids` for unfinished decisions.
Completed neighbors remain visible for comparison. Quality results include
rankings, uncertainty and detail links. A complete comparison may expose a provisional
`ranked_candidate_id` for inspection. Incomplete groups withhold the leader.
A relative rank cannot authorize a keep or rejection. For species, `candidate` marks a model suggestion for a particular
animal. Confirm subject continuity and identity visually. Reads never apply
edits, run inference or claim review credit.

After verifying a decision, report it. Vireo stores local fingerprints of the
task's catalog fields and location at report time. Changes bring the photo back
as `changed` without rewriting historical effort. Compare against the journal,
preserve corrections and report the new judgment. Older decisions without
fingerprints appear in `unchecked_ids`. A match only checks for later changes.
It cannot prove that an earlier edit saved the intended values. Pending sidecar
writes, original GPS presence and reviewed GPS presence are separate.

The `recovery` section shows local free space, retained copy and verification
counts, archive state and active recovery jobs for linked imports. Missing history
leaves verification unknown. Check the destination and required space before
importing. No queue operation submits an import or sends an archive.

With authorization, call `retry_import_review_analysis` on up to 200 distinct
`evidence.retryable_ids` using the selected group and `evidence.version`. The
equivalent `POST /api/v1/photos/analysis-retry` body is

```json
{"expected_workspace_id":2,"photo_ids":[71],"import_review":{
  "run_key":"import-47","task":"quality","group_key":"<group.key>","evidence_version":"<evidence.version>"}}
```

Wait for the returned job with `get_job`, refresh the queue and check any
remaining gaps. Changed evidence, an active retry or IDs outside the eligible
selection return 409. A repeated failure needs inspection. Keep comparisons
that depend on missing evidence open.

### Automated photo review

Both reads require the current catalog key and return `Cache-Control: no-store`.
A different catalog key returns 409 `workspace_changed`. Neither read
checks originals, opens sidecars, runs inference or recalculates scores.
Treat separate pages as separate snapshots. Reconcile against the original IDs
after saving. Keep original, analysis and archive verification separate.

#### Python review client

Use [`vireo.review_client`](../vireo/review_client.py) from the root of a Vireo checkout
or an environment where the Vireo package is installed. Keep Vireo running. The client
reads the port and token from the local `runtime.json` and checks the catalog key.
Use `--runtime PATH` to select an instance explicitly. Set `$catalog_key` to the
`id` returned by `GET /api/catalog`. The compatibility fields `workspace_id`,
`expected_workspace_id`, and `observed_workspace_id` carry this same key.
The client also accepts the older `--workspace` spelling of `--catalog-key`.

Put the exact photo IDs returned by the import in a JSON array in
`$run/ids.json`. Use an absolute path for the private run folder. The commands
below read the catalog and write only local review files.

```sh
python -m vireo.review_client start --run "$run" --catalog-key "$catalog_key" --collection "$collection" --import-id "$job" --ids "$run/ids.json"
python -m vireo.review_client reconcile --run "$run" --catalog-key "$catalog_key" --collection "$collection" --import-id "$job" --ids "$run/ids.json"
```

Run `start` once. To resume, use the same arguments with `reconcile`. It
compares the catalog with the original baseline and verified decisions in
`$run/catalog-review`. Keep one writer per folder. Use `groups` for a saved
group snapshot or `job --job-id ID --wait 30` for a linked job receipt.

`reviewed` counts verified flag decisions that still match the catalog.
First-time location links and species assignments saved outside the journal
appear in `unverified_metadata_additions`. They do not verify a decision or
erase a flag review. A changed assignment, a GPS edit, or a difference from
the metadata seen when the flag was verified still requires review. The
client continues to check the live values before it saves anything.

For edits, reuse one Python session. After starting the review, load the
same run and inspect the photos before deciding what to save.

```python
from vireo.review_client import Client, Deferred, Review

api = Client(catalog_key)  # Pass runtime=path to select a specific runtime.json.
run = Review(api, run_folder, import_job_id, collection_id, original_photo_ids)
before, unavailable, guards = api.photos(target_ids, include=["subject"])
```

For a reviewed flag, call `run.save("flag", before, decision, evidence)` with
a decision containing `flag` (`flagged` or `rejected`), `source` and `reason`.
Pass `groups=[...]` with the groups from `api.groups(collection_id)` if the
decision depends on them. For a named place, read the rows without `subject`
and use `run.save("location", before, {"name": place_name}, evidence)`.
Supply JSON-serializable evidence. Check unavailable IDs before saving.

The client rechecks the observation, sends the conditions described below
and verifies the result. On `Deferred`, keep the decision pending. Once the
client reconnects to the original catalog, use `run.reconcile()` to check for
conflicts. A lost reply can mean the edit committed. Never replay an
uncertain write.

#### Private regression examples

Use [`vireo.regression_cases`](../vireo/regression_cases.py) with the same
started `Review` to extend an existing local subject detection suite. Keep
the suite and review files outside the checkout. The suite folder contains
`cases.json` (version 1, library and collection IDs, name, minimum overlap
and targets) and `baseline.json` (saved results by photo ID). The test
collection must be a dedicated static list matching the manifest.

Record the observation before correcting it. For example, after inspecting
an original and its neighboring frames, record a missed bird and then
mark its verified location for inclusion.

```python
from vireo.regression_cases import record_candidate, sync

record_candidate(
    run, photo_id, group="Birds behind branches", source=reviewer,
    observed="The primary box covers the branch.",
    expected="Keep the bird as the primary subject.", evidence=inspection_notes,
)
record_candidate(run, photo_id, bird=[left, top, width, height],
                 promote=True, verified_by=reviewer)
preview = sync(run, folder=suite_folder)
# After inspecting the proposed additions and any earlier regressions
result = sync(run, folder=suite_folder, apply=True)
```

`record_candidate` saves the photo identity and evidence in the private
`regression-candidates.json` journal. Supply nonempty text for the group,
source, observation, expectation and evidence. Each promotion needs a
verifier and at least one of the following.

- `bird` gives a target box in normalized left, top, width, height order
  on the upright original.
- `background` gives a false detection with a `box` in the same coordinates
  and a `scene` description. Preserve the original guess and detection ID
  as `original_guess` and `original_detection` when available.
- `manual` describes a repeatable visual comparison. It stays separate
  from automatically scored results.

Applying adds new examples to **Regression test candidates** and verified
ones to the suite's collection. Both use the running application's
collection routes. Existing baseline scores and replay inputs are preserved.
The suite's `reviews` directory holds evidence, backups and receipts. If
publication stops with `.pending-promotion.json`, resume the same review
with unchanged evidence, preview again and finish applying. Avoid parallel
writers and manual membership changes.

Run the [catalog checker](../vireo/regression_check.py) without starting
Process. It matches retained boxes by intersection over union, reports
manual dismissals separately and checks file hashes stored in the catalog.

```sh
python -m vireo.regression_check --suite "$suite" --db "$catalog_path"
```

Omit `--db` for the default catalog. Add `--no-write` to skip saving
`latest-catalog.json`. For suites with frozen background and flight inputs,
add `--vireo "$trusted_checkout"` to run the independent detector replays
and save `latest-replay.json`. This explicitly loads code from that checkout.
It requires neighboring-frame detection support, the detector model and
access to the original flight photos. An ordinary catalog check runs only
packaged code. Exit status 0 means no previously passing check failed,
1 means a regression, and 2 indicates an incomplete check.

#### Review snapshots

Send `POST /api/v1/review/photos` with a JSON object like this.

```json
{"expected_workspace_id": 2, "photo_ids": [41, 42], "include": ["subject", "quality"]}
```

Supply 1 to 200 distinct positive integers. The optional `include` list accepts
only the two names above. The response contains `workspace_id`, `photos` in
request order, `unavailable` IDs for missing or invisible photos and `guards`.
Each row contains `id`, `filename`, `path`, `folder_id`, `file_size`, `file_mtime`,
`timestamp`, `file_hash` (null when unknown), `working_copy_path`,
`disk_status` ("unchecked"), `species_assignments` with provenance, `flag`,
`flag_note`, `rating`, captured `latitude` and `longitude`, `reviewed_latitude`,
`reviewed_longitude`, `location_status`, `location` with its parent chain and
`location_state` with all links and GPS review. Quality adds `quality_score`,
`sharpness`, `subject_sharpness` and `subject_size`. The optional `subject`
contains `primary_detection_id`, `selection`, `choice_unavailable` and `revision`
for a reviewer box. Defer a decision when the chosen subject is unavailable.

Use `GET /api/v1/review/groups?expected_workspace_id=2&collection_id=7`.
Only a single nonvisual collection is supported. The reply includes
`workspace_id`, `collection_id`, collection `photo_ids`, `ungrouped` IDs,
`encounters` and `jobs`. Every encounter has ordered `photo_ids`, a versioned
`digest` and ordered `bursts` with their own `photo_ids` and `digest`. Neighbors
outside the collection are context only. An encounter digest covers its
visible members and burst boundaries. Missing, inconsistent or unrelated
grouping returns 200 with `error` set to "Grouping unavailable" and a `reason`.
While `jobs` lists any queued, running, pausing or paused job that may replace
groups, defer dependent decisions and check again later. Never resume a
paused job automatically. This planning snapshot cannot authorize a save.

#### Conditional saves

Check that `guards.version` is 1 and that the advertised fields match the
decision. Older servers can ignore unknown request fields. A 404 or 405 on
either review route indicates that read is unavailable. Other errors require
resolution. Never silently drop conditions after a refused write.

On either flag route send `observed_review` alongside the normal flag, source
and reason. Build it from the reviewed rows. This Python example guards a decision about one encounter.

```python
fields = snapshot["guards"]["flag"]
observed_review = {
    "version": 1,
    "workspace_id": snapshot["workspace_id"],
    "collection_id": 7,
    "photos": {str(p["id"]): {k: p[k] for k in fields} for p in reviewed_targets},
    "groups": [reviewed_encounter["digest"]],
}
```

Include only the groups relied on. Omit `groups` for independent decisions.
A group check requires a collection and must cover every target. A collection
by itself checks current membership. Flag guards compare the flag, attribution,
rating and subject. A batch can also send `observed_flags` mapping every target
ID to its flag and `observed_workspace_id`. Keep independent reasons separate.

For the existing internal photo and batch location routes, including text,
use `guards.location` instead of `guards.flag` and omit `groups`. These checks
cover current place links, hierarchy, GPS values and review state. For an
EXIF application supply exactly the IDs in the resolved groups. Keep using
species preview tokens for species assignments.

A stale guard returns 409 with the affected `photo_ids` and a code such as
`review_changed`, `collection_changed` or `grouping_changed`. A busy group
lock returns `grouping_busy` immediately. These refusals leave the atomic
edit, Undo and pending sidecars untouched. Recheck evidence before retrying.
Read back values and attribution after saving or losing an acknowledgment.
Never assume separate requests committed together.

### Selected analysis recovery

Selected analysis recovery uses `POST /api/v1/photos/analysis-readiness` with
`{"photo_ids": [1, 2]}` (1–200 positive integer IDs visible in the
library). Each photo reports current stage provenance, missing measurements,
the required retry stages and the last persisted retry failure when available.
A completed detector run without a qualifying animal remains REVIEW; it does
not establish a failed detector run.

Check larger selections in batches of up to 200 IDs. Send the full selection
to `POST /api/v1/photos/analysis-retry` as a single cancellable job. The
optional `expected_workspace_id` from the readiness response guards against
a different catalog key (409). The response includes `job_id`, exact `photo_ids`
and captured `workspace_id`.
The background job runs only required stages on those photos, bypasses incomplete
analysis caches, and reports per-photo stages, failures and final readiness in
its result. Existing job progress and cancellation routes apply. This derived
analysis operation has no metadata Undo step and never changes flags or ratings.

Request/response shapes mirror the internal `/api/*` endpoints — see source
or open `/api/v1/<path>` with the token in your browser's dev tools for
concrete examples.

### Correcting the selected animal

`PUT /api/photos/<id>/primary-subject` accepts `detection_id` (a retained
animal from this photo, or null for automatic selection). Send the optional
`expected_primary_detection_id` to refuse a concurrent primary change.
`PUT /api/photos/<id>/subjects/reviewer-box` accepts `box: {x,y,w,h}` in
normalized upright source coordinates. The default operation, `add`, selects
the new region as primary. For `operation: "edit"` or `operation: "remove"`,
send the region's `detection_id` and its current `revision` from
`GET /api/photos/<id>/subjects`. Omit the box when removing a region.
Pass this revision as `expected_reviewer_revision` on a selected analysis retry
to pin the job to the box you reviewed. An outdated edit or remove returns HTTP 409. Edits keep the same detection ID.
To record verified analysis-frame coordinates,
fetch `GET /photos/<id>/preview?view=subject&size=1920`, draw on its returned
image, and include its `X-Vireo-Subject-Frame` response header as `frame_token`
with the box. The signed token is bound to the photo, catalog and actual
original frame, expires after 30 minutes, and is invalidated by a server restart.
The server checks the original again when saving and before analysis/cache reuse.
Reload the frame if confirmation expires or the original changes. A static
`frame` marker cannot certify coordinates. Draw a reviewer box when the detector
missed the animal or its usable box falls below the detector threshold.
Both accept optional `source` and `reason`, save one Undo step per changed
selection, and return the subject panel with `workspace_id`, `changed` and
`edit_id` when changed. Undo restores the previous choice and reviewer box;
replaced measurements are derived data and may need reanalysis. History preserves
the frame proof; restoring an old or unverified box requires confirmation/redraw
on the original before analysis. Original-backed coordinate analysis is unavailable
while originals are offline; ordinary cached/working-copy browsing remains available.

A correction clears incompatible photo-level mask, eye and quality evidence
and refreshes affected saved review suggestions without changing flags, ratings,
confirmed species or grouping. A failed cache refresh returns a `warning` and
leaves a durable refresh request. Busy subject analysis refuses corrections
and their undo/redo with 409.

After correction, use `POST /api/photos/analysis-retry` with exactly this
`photo_ids: [id]` and its `expected_workspace_id`, then check the per-photo
result and readiness. Pass `expected_primary_detection_id` to require that the
retry still runs on the detection the caller chose: the job fails with
`Primary subject changed before analysis started` when the primary moved
between the click and lock acquisition, so measurements never publish for a
different subject. A pinned retry always rebuilds that subject under the photo
lock, including when prior measurements are complete; if the subject is gone,
it fails without running replacement detection. Unpinned retries keep normal
readiness-based stage selection. The lightbox's **Retry subject mask and quality** button
uses this path. `POST /api/photos/<id>/subjects/analyze` measures retained
boxes for crop and exposure suggestions. With a `detection_id`, it also
computes or reuses comparison evidence for that detection. The job returns
the detection and verified generation in `result.photos` on success.

### Contact sheets

`GET /api/v1/photos/contact-sheet?photo_ids=12,15,19` returns one JPEG, at most
2000 pixels wide, with a cell for each photo in the order given, so a reviewer
comparing many candidates reads one image instead of one per photo. It saves
nothing. The MCP tool is `contact_sheet(photo_ids, view="subject", columns=None,
labels=True)`, which returns the facts below and then the image.

| Parameter | Meaning |
| --- | --- |
| `photo_ids` | 1 to 12 comma-separated photo ids, each visible in the library. A repeated id is one cell. |
| `view` | `subject` (default): the primary animal, padded by 0.35 of its box at 3:2, with the whole frame inset in the cell's corner and the crop outlined on it. `frame` shows the display preview with saved edits. `source` shows the entire upright frame without edits. |
| `columns` | 1 to 6. The default is up to 3 across, and 4 for 7, 8 or 10 to 12 photos. |
| `labels` | `0` leaves out the two lines under each cell (position, id and filename; then flag, rating and any note). The position number on each cell is always drawn. |

A malformed list, more than 12 ids, or a bad `view`, `columns` or `labels`
answers 400, and an id that is missing or outside the library answers
403; neither draws a sheet.

Every requested photo gets a cell. A photo whose image cannot be made (the
original is offline and no preview is cached, or the preview cannot be decoded)
gets a cell that says so in words. The `X-Vireo-Contact-Sheet` response header
is JSON describing the sheet, so a caller knows which cells are photos:

```json
{"view": "subject", "columns": 3, "rows": 1, "size": [2000, 517], "unavailable": 1,
 "cells": [
  {"position": 1, "photo_id": 12, "filename": "A.CR3", "status": "ok",
   "shown": "subject", "pixels": "preview", "detection_id": 88, "note": null},
  {"position": 2, "photo_id": 15, "filename": "B.CR3", "status": "ok",
   "shown": "frame", "pixels": "preview", "detection_id": null,
   "note": "no animal detected, whole frame"},
  {"position": 3, "photo_id": 19, "filename": "C.CR3", "status": "unavailable",
   "shown": null, "pixels": null, "detection_id": null,
   "note": "Could not load image; the original may be offline and no preview is cached"}]}
```

`status` is `ok` or `unavailable`. For an unavailable cell, `shown` and
`pixels` are null. For an image, `shown` is `subject` or `frame`, and
`pixels` identifies the display preview with saved edits (`preview`) or
the unedited upright frame (`unedited_frame`).

- In `subject` view, `detection_id` identifies the animal. If a saved edit
  changes the geometry, Vireo cuts the subject from the unedited frame
  to keep the box aligned. If that frame is unavailable, the box is unusable
  or there is no animal, Vireo shows the whole preview with a `note`.
- In `frame` view, each image shows the display preview, including saved crops.
- In `source` view, each image shows the entire upright frame without edits,
  even when there is no detection. An unavailable source gets a failure cell
  even if an edited preview exists.

Pass photo IDs in capture order with `view=source` to compare head turns,
wing positions and behavior before choosing a crop. Sheets are downsized.
Judge focus with `/api/v1/photos/<id>/focus-crop`.

### Edits and export previews for scripts

`GET /api/photos/<id>/subject-crop` suggests a crop in the unedited upright
frame. `margin` (0 to 5, default 0.35) pads the subject on each side.
`aspect=auto` tries 3:2 and 4:5, favoring a shape that preserves the subject
and gives its tightest edge more room. If both cut the subject it keeps the
whole frame. An explicit `W:H` always keeps the requested shape.

Check the returned `subject_box` against the source before using `crop`.
Even an empty `review_reasons` list can accompany a box around just the
torso. Check the source for both wingtips, the tail and context such as
spray or prey. Check alternatives the same way. Inspect `subject_cut` and
`margin_reduced` for lost detail or breathing room. With `multiple_subjects`,
decide which animals belong in the photograph. With `nested_focus_box`,
inspect `focus_candidate.box` too. Both boxes contain the camera focus
point. The smaller region can be a partial animal or fall below the
library threshold (`retained: false`). It is a hint for visual review.

For one retained animal pass its `detection_id`. To try a corrected box,
including several animals together, pass `subject_box` instead, a URL-encoded
JSON object such as `{"x":0.3,"y":0.2,"w":0.4,"h":0.5}`. Use fractions of
the upright source. This also works on a photo without detections. The
response echoes the box with a null `detection_id`. This request changes
no catalog data, including the mask and the animal used for tone metering.
See [correcting the selected animal](#correcting-the-selected-animal) for a
persistent correction.

For a visual comparison, the assistant tool `view_edit` accepts
`compare_with` (another photo ID) and an optional `alternate_recipe`. It
returns the original, proposed edit and alternative in order, labeled with
photo ID and pixel source. The tool ignores saved edits and shows the
alternative unedited unless you supply a recipe for it. With HTTP,
request `/photos/<id>/edit-preview` three times at the same `size` with
`apply_crop=1` and explicit JSON recipes. Use `{}` for unedited frames.
Inspect native focus crops separately.

For noisy RAW files compare the same crop with `noise_reduction` at zero
and with `denoise_mode` set to `camera` and a positive amount. Check fine
edges at native size. When displaying a linear RAW preview, send
`profile_source=linear` to `GET /photos/<id>/edit-mask-preview` and
`"profile_source": "linear"` in the JSON body of
`POST /api/photos/<id>/local-mask/correct`. Use the actual preview source
even when lens profiles are off. Omit this field for a JPEG fallback.

`PUT /api/photos/<id>/edit-recipe` accepts `expected_recipe`, the recipe the
caller believes is stored (`null` for an unedited photo). When it differs the
save answers 409 `edit_recipe_changed` and writes nothing; a recipe that holds
no edit answers 400 (clear an edit with DELETE). `source` (up to 60
characters) and `reason` (up to 300) are recorded with the edit and show in its
history. Without `expected_recipe` the save replaces whatever is stored.

`POST /api/photos/<id>/versions` with `require_edit: true` answers 400 for a
recipe that holds no edit, which otherwise saves an unedited virtual copy.

`POST /api/jobs/export/preflight` with `list_files: true` (at most 500 photos)
adds `files`, one entry per output with `photo_id`, `path`, `edited`,
`has_coordinates`, `has_place_name` and `content_key` (it changes when the
source files, the edit, the camera data a render reads or any metadata value
the export would write does), and
`skipped`, the photos that would not be written and why. `POST /api/jobs/export`
with `list_files: true` puts the written paths in the job result's `files`. With
`expected_content`, a map of each photo id to its previewed `path` and
`content_key`, the job checks both against the data it loaded and the names it
would use, and writes nothing when one differs. A file that appears at a
previewed path during the run fails that photo instead of renaming its output,
and so does a source file that changes before its pixels are written. A map that does not cover exactly the photos to export, once each, answers 409.

### Burst adjudication

Numeric query values must be finite and within their documented ranges; malformed
values return 400. `gap_seconds` accepts 0–120. The optional `max_photos`
is an integer of at least 2 and defaults to 120. Both seed endpoints return
`count` for the comparison and `burst_photo_count` for the full chain. To
rank the entire burst, pass `burst_photo_count` as `max_photos`. A larger
value stops at the ends of the burst.
Each pack's `scoring.weights` and `scoring.rejection_thresholds` include the
scorer defaults with effective library overrides and nested pipeline precedence.
Each card's `focus_crop_scale` describes decoded-raster pixels; the response's
`X-Vireo-Focus-Original-Scale` header gives the real ratio once the image is
decoded. A crop centers on an eye only in a selected-subject comparison
(`requested_species` or `subject_overrides`) whose analysis located one, with
eye scoring enabled. Photo-level eye locations have no binding to the scored
subject or its mask generation, so the default pack withholds them (`eye_x`,
`eye_y` and `eye_conf` are null, `eye_status` is `"unbound"`; `has_eye`,
`coverage.with_eye` and `eye_tenengrad` still report the measurement the
scorer used) and `basis=eye` without a selected subject returns 404.
The default head crop still looks at the photo-level eye when the subject has
no measured head: if the eye lies on the current mask of the crop's subject,
the crop centers there and says so (`X-Vireo-Focus-Basis: photo_eye`,
`X-Vireo-Focus-Eye-Status: photo_level`). That is a place to look for the
head, not a measurement of this subject, and no eye sharpness is reported
with it. A request that names `detection_id` never uses it.
Otherwise the crop is centered on the detection box, which on a perched bird
is usually the body. The crop's `X-Vireo-Focus-Subject-Clipped` header is `1`
when the window cuts off part of that box, so a big or close animal may be
missing its head; `0` when the whole box is inside; `unknown` when the crop
has no subject box (a frame or manual crop). It is computed against the
raster actually decoded, which can be a working copy or a RAW's embedded
preview when the original is unreadable, so the pack does not predict it.
When a crop clips the subject, look at the card's `crop_url` (the whole detection)
to find the head, then request it with `center=x,y`. `center=x,y` refers explicitly to the
unedited upright source raster (the returned `X-Vireo-Focus-Raster-Size`),
not the recipe-rendered `preview_url`. Locate the point on an unedited upright
reference of that source; preview coordinates require undoing its crop/rotation
recipe first. The endpoint does not perform that coordinate mapping, so use
`GET /photos/<id>/preview?view=source&size=1920` as the reference: it is the
upright frame without the recipe.
Subject crops first use the exact detection prompt of the current active mask,
including a validated weak detection below the normal threshold; other weak
boxes do not lower the library threshold.

The folder endpoint groups all visible photos in the folder before paging.
With no parameters it returns all bursts and `ambiguous_burst_count`.
For a page, pass a positive `limit` in bursts and an optional zero-based
`offset`. Only that page is scored. Continue with `next_offset` until it is
null. The response includes `workspace_id` and `page_ambiguous_burst_count`.
The top-level `coverage`, `photo_count`, `burst_count` and `photos_in_bursts`
always describe the entire folder. Restart paging if the folder changes.

Folder entries include `scope_method` and a representative `seed_photo_id`.
Capture-time fallback scopes can overlap filename runs, matching Best Batch's
seed rules; `photos_in_bursts` counts distinct photos across the full burst chains. Each
entry scores the same default 120-frame window as its seed endpoint;
`scope_max_photos` records that limit and `burst_photo_count` reports the full
chain size. Counts, coverage, flags and the selected best photo inside an entry
refer to that scored window.

The burst endpoints exist so a reviewer that is not Vireo's UI (a script, an
agent) can second-guess the cull scorer without re-implementing it. Walk a
folder with `/api/v1/folders/<id>/bursts`; every burst carries `coverage`
(how many frames have detection, mask, quality and eye features) and
`ambiguity` (`needs_review` plus reasons: `unanalyzed_frames`, `close_call`,
`no_eye_located`, `subject_touches_edge`, `multiple_subjects`,
`all_rejected`). A burst with `unanalyzed_frames` has not been fully
processed; run Process on the folder before judging it, because the ranking
is the evidence and it is missing. For an ambiguous burst, fetch its pack and
look at each card's `focus_crop_url` (and `focus_crop_mask_url`) at 1:1
before deciding. Record decisions through the normal flag endpoints so they
show up in, and can be reversed from, the Undo panel. Design:
`docs/plans/2026-10-17-burst-evidence-adjudication-design.md`.

### The best photo of each species

"The best photo of each bird on this trip", "of this year" and "ever" are one
question asked of different sets of photos. `GET /api/v1/species-best` answers
it for any scope: `folder_id` (a folder and its subfolders), `collection_id`,
`rules` (a URL-encoded universal-filter rule tree, the same JSON a collection
stores; `[{"field": "timestamp", "op": "between", "value": ["2025-01-01",
"2025-12-31"]}]` is a year), any of them combined, or none for the whole
library. `species` narrows it to one species, `per_species` (1–50, default 1)
lists that many photos of each, best first, and `include_unconfirmed=1` adds
species held only by an unconfirmed prediction (left out otherwise and counted
in `meta.unconfirmed_species_omitted`). Rejected photos are never listed.

Photos in a folder marked missing (its drive is unmounted) are never listed
either, because their originals cannot be read. The Highlights page lists them,
marked Offline. `meta.missing_folders` says
what that left out of the scope, so a list with part of a trip offline is not
taken for the whole trip:

| Field | Meaning |
| --- | --- |
| `photo_count` | Photos of the scope in folders marked missing (rejected ones not counted). 0 means the list covers the whole scope. |
| `species_count`, `species` | Confirmed species on those photos that appear nowhere in the list, by name. |
| `folders` | Each such folder: `id`, `name`, `path`, `status` and its `photo_count`. |
| `note` | One sentence with the counts and what to do, or null when nothing was left out. |

Each listed species also carries `missing_folder_photo_count`: its confirmed
photos in those folders, any of which could be its best. With `species=...`,
the counts cover that species' confirmed photos only. Species held only by an
unconfirmed prediction on those photos are not counted. A folder keeps the
mark until the next folder check, even after its drive comes back.

`distinct_bursts=1` lists only the best-ranked frame of each burst in each
species, so `per_species=8` returns eight different moments instead of eight
frames of one burst. A burst is the run of frames the
[burst listing](#burst-adjudication) groups in the photo's folder (filename
sequence bounded by capture time, with a capture-time fallback), whichever
species each frame holds. Each photo then carries `burst_frame_count` (the
photos of the species in its burst, itself included; 1 for a photo in no
burst) and `burst_frame_ids` (the others, best first), and each species
`distinct_photo_count` (bursts plus single photos). `photo_count` still counts
every photo of the species, and the order and `decision` do not change. A
highlight that shares a burst with a better-ranked photo is folded into it;
`contender_ids` still names it. Frames chain into one burst while each follows
the last within 8 seconds, so a bird photographed in one unbroken sitting is
one burst and lists one photo; `burst_frame_ids` names the rest of that
sitting.

A species has one list of highlights: the photos chosen to show for it,
catalog-wide. Within a species the order is its highlights, then flagged picks
by Vireo's score, then everything else by score. Each species carries a
`decision` saying which of those put its first photo there:

| `kind` | Meaning |
| --- | --- |
| `highlight` | This photo is a highlight, and no other highlight in the scope beats it. `source`, `reason` and `chosen_at` say who chose it, why and when (all null when none was recorded). |
| `tie` | Several highlights in the scope have never been compared (`tied_photo_ids`). The newest is shown until someone compares them. |
| `pick` | Nothing is highlighted here; a flagged pick leads, by Vireo's score among the picks. |
| `score` | Nothing is highlighted or flagged; Vireo's score ordered the photos. |
| `unanalyzed` | Nothing is highlighted and the first photo has no measurements of its subject. Photos in which the detector boxed an animal come first, and capture order decides the rest. Process has not analyzed it, the detector found no animal in it, or Process measured another bird in it (see below). |

`contender_ids` lists every highlight of the species in the scope, best first,
and each photo carries `is_highlighted` and `highlight_rank` (its place among
them, 1 first). `meta` counts `highlighted`, `needs_comparison` (ties) and
`guessed` (score or unanalyzed) so a reviewer can see what is left to settle.

Each photo carries `is_analyzed` and `scored_region_is_background`. A quality
score is measured on the region the detector boxed. When the detector misses
the animal (a butterfly under a list of birds, a bird too small for it) it
sometimes boxes a leaf or a branch instead, and that photo is then the only
one of the species with a score. Vireo recognizes this case from evidence it
already stores: the classifier matched the scored region to a background
prompt about as well as to any species, the detector's confidence in the box
was under 0.5, the classifier named a species other than the one the photo is
tagged with, and the user did not choose the region as the subject. It also
recognizes a subject outline that traced the scenery: one that fills at least
90% of its detection box, or at least half the frame when the box spans the
frame. Either photo has `scored_region_is_background: true`, `is_analyzed: false`, a
`highlight_score` of 0 and the reason "scored on a background-like region";
it keeps its stored `quality_score` and is ordered by capture time with the
photos that were not measured. A photo with a measured subject and a null
`quality_score` has `is_analyzed: true` and is ranked by those measurements. A
photo with no measurements at all carries the
reason "not analyzed". To give these photos a real score, draw the subject
box in the Subjects panel (`docs/reviewer-selected-subjects.md`).

`in_frame` and `outside_crop` decisions mean no photo here has the species as
its subject. Each photo carries `species_presence` (`subject`, `in_frame` or
`outside_crop`) and `subject_species`. A pick and quality score describe the
photo's subject; they do not promote other species merely present in it.
A second bird is a subject too when its region is at least half the area of
the main bird's. Process measures one region per photo, so that second bird
has no score of its own: its entry carries `scored_on_other_subject: true`,
`is_analyzed: false`, a `highlight_score` of 0 (plus the pick bonus) and the
reason "scored on another bird", and is ordered by capture time after the
species' scored and unanalyzed photos. Its pick still counts. A bird the frame's border cuts off is `in_frame` whatever its
size while the main bird is whole in the frame.

Each photo's `reasons` explain the score within the current scope. A focus
score of at least 0.72 can earn one of three labels.

* "strong eye focus" uses the rank among reliably measured eyes. An eye
  keypoint must be located on a subject at least 100 pixels on its shorter
  side in the 1024-pixel frame. Below that size the eye window can read the
  outline of the head against the background.
* "strong subject detail" uses the rank of the subject's detail at a common
  512-pixel size when there is no reliable eye and at least two subjects have
  valid detail measurements. Below 0.35 this method reports "low subject
  detail" because small size alone can limit visible detail.
* "strong focus" uses the frame-scale subject gradient when the subject
  lacks usable detail or a peer for comparison.

Both subject methods blend 70% rank with 30% subject-to-background contrast
when available. A subject known to measure under 512 pixels on its longer
side in the source gets no strong focus claim. The [low-detail limit](comparable-quality.md)
can replace any focus label with "low subject detail". Check the 1:1 crop
to judge absolute sharpness.

Highlights are ordered by comparisons within a species. If two photos both
show a heron and an egret, you can choose one for the heron and the other
for the egret. A choice made for a trip says that photo beats the other
highlights of that trip and nothing more, so the best eagle of 2024 and the
best eagle of 2025 stay tied in a lifetime list until they are compared.
`POST /api/v1/species-best/choose` records a choice and makes the photo a
highlight: with `over`, it beats exactly those photos (they need not be
highlights yet; the comparison counts once both are); without `over`, it beats
every other highlight of the species within the scope sent (all of them when
no scope is sent). `over` and a scope together answer 400. The photo must be a
confirmed, unrejected photo of the species. The response lists `over` and
`superseded`, the older comparisons this choice reversed for this species.
The newest decision wins a contradiction and the older comparison is removed.
Choosing A over B and B over C puts A over C only when both choices are for
the same species. Removing B preserves that order and leaves every other
species' choices intact.

A highlight leads every photo of the species that is not one, across the whole
library and on published websites. The best frame of one trip can therefore
displace years of better photos nobody compared it with. Send
`"check_library": true` to guard against that (the MCP server's
`choose_best_photo` always does). While the library holds strong photos of the
species that this choice does not put behind, and no earlier choice did, the
route saves nothing and answers 409 with code `compare_library_first`. Its
`compare_with` lists up to eight photos, each from a different day: the leading
photo of the five best-ranked days, then three where the animal fills the most
pixels. `why` says which (`highlight`, `pick`, `score`, `large in the frame`).
View them, then send the choice again with their ids in `over`, choose a better
one instead, or record nothing. `over` replaces a scope, so leave out
`folder_id`, `collection_id` and `rules` on that retry; only the photos in
`over` are then recorded as beaten, and the error names the highlights the
scope covered. `over` holds at most 500 ids. When they do not all fit, the
error names the ones the first choice needs; send the rest in a second choice. The list does not depend on the photo proposed,
so one comparison is enough.

In a choice's `reason`, use a photo ID in brackets, as in
`Sharper eye than [photo:123]`. Highlights shows the current filename as
a button that opens the photo alongside the winner in lightbox navigation.
A decision with references includes `reason_parts`, a list of text strings
and `{id, filename}` objects. The original `reason` stays intact. Only
photos in the filtered species row can be opened, including those on later
pages. A reference outside that row reads “another photo.”

The Highlights page writes the same comparisons through the browser routes:
adding a highlight records it behind the highlights the page showed, Up and
Down swap it with its neighbor, "Make Top Highlight" puts it ahead of the
others, and removing one takes it off the species list everywhere. The page
can combine a folder or collection with a four-digit capture `year` for
listing, paging, adding and ordering highlights. The year uses the camera
date and excludes undated photos. With a year selected, `highlight_selection=yes`
requires a chosen photo in that view. Compare favorites records a preference
between the displayed pair only. Skipping a species makes no change.

A reviewer working through a scope reads the list, takes the species whose
`kind` is `tie`, `score` or `unanalyzed`, lists more of each
(`species=...&per_species=10&distinct_bursts=1`), looks at the candidates at full detail (the
photo preview and `/api/v1/photos/<id>/focus-crop`), and records one choice per
species with a `reason`.

### Previewing encounter species confirmation

`POST /api/encounters/species` (also `/api/v1/encounters/species`) supports
an exact photo-set preview before writing species keywords. For example:

```json
{"species":"Eared Grebe","photo_ids":[102,103],"source_photo_ids":[101,102,103],"add":true,"split":true,"preview":true}
```

The response includes `photos` (every source photo with its filename, capture
time, flag, existing species, selected state, proposed `additions` and
`removals`, and detection-scoped stored model evidence), `photo_count`, exact
`photo_ids`, and `preview_token`. Each prediction identifies its model, label
fingerprint, review status and whether its label set is historical. Subjects
below the library detector threshold are marked. Stored evidence is never
itself a confirmation.

Apply by sending the same request without `preview`, with the returned
`preview_token`. Narrowing photos or changing add/replace/split choices requires
a fresh preview. The server rechecks the encounter, all source photos' keywords
and assignment provenance, requested reviewer/evidence provenance, subject boxes,
classifier output and decisions while holding the
writer lock. Stale previews return HTTP 409 without species changes.
`preserve_existing_provenance: true` leaves attribution on already-present
equivalent species assignments intact; the new MCP confirmation tools set this
option. Its value is bound to the preview token. Existing API callers retain
their default behavior of updating attribution when provenance is supplied.
The MCP tools also set `preserve_keyword_metadata: true`, bound to the token.
Existing species keywords are reused without changing their type or taxon link.
An incompatible keyword returns 409 before writes and requires explicit review
in keyword management. Legacy API callers retain their keyword-resolution behavior.
The token also binds live species identities and provenance for every encounter
member whose summaries will refresh, including sibling bursts outside the
displayed source-photo matrix. Unrelated encounters remain outside that scope.

A reviewed selection may span multiple cached encounters. Preview and apply
report the selected IDs in `encounter_results`, grouped by the encounter index
at preview or apply time. Apply also lists changed and unchanged IDs in each
group. A stale membership refusal leaves the whole selection unchanged and
lists its IDs. One Undo restores the selection, its evidence and its encounter
summaries. Burst-specific edits and splits require a single source encounter.

Grouping records undetected frames joined by capture time and image similarity
in the encounter's `visual_neighbor_photo_ids` when that list has members.

Use `add: true` to preserve existing species. To replace one explicitly named
species, omit `add` and send `previous_species`; unrelated species are retained.
`split: true` separates exactly the selected frames into another encounter and
requires fewer than all encounter members. Without it, disagreement never
changes membership. Species and membership changes share one Undo step, and
flags are preserved. Legacy requests without a preview token retain their
established API behavior; the Process Review UI always previews its decisions.

For a combined cached Group Review apply, include `group_changes` in both
preview and apply. It contains `picks`, `rejects`, `candidates`, `removed`,
`encounter_index`, `burst_index`, and `expected_burst_photo_ids`. The four
decision lists must partition that exact cached burst; selected species photos
must exclude removed frames. The preview token binds these decisions and the
whole burst's live evidence. Apply performs species, flags, removals and optional
transition splitting in one transaction and one Undo action; `group_photos`
reports the resulting flags. A failure saves neither half.

### Reusing analysis after an archive move

A verified folder move reports `analysis_moves` for analyzed photos. Local
copies can be bound immediately. A direct SSH transfer leaves the mounted
original pending. Vireo hashes the stable local source before committing the
move. On demand it checks the mounted bytes against that digest and decodes
from the verified temporary copy. An interrupted transfer cannot grant reuse.
Existing archives get no inferred associations.

Process plans and selected burst evidence include a `verification` estimate
with unique photos, known bytes, and unknown sizes. It excludes ordinary
decoding. Plans never read photo bytes to compute it. Job results count actual
reads and bytes. Process keeps up to 128 MiB of verified originals temporarily
to share across stages. Larger runs, later requests and reconnects can require
additional reads. A selected job can return `verified_comparison` while its
proof is valid. Opening a selected crop or mask and saving a mask verdict can
each require another verification on a network share.

Use ordinary Process for missing primary measurements. An automatic frame
failure on an available original supplies a `repair_frames` map in the Extract
or selected analysis result. To preview repairs, POST to `/api/v1/pipeline/plan`
with that map, its exact `photo_ids`, `describe_run`, `reclassify` and
`skip_regroup` set to true. Keep the requested dependent stages enabled.
The response identifies excluded reviewed photos in `repair_scope`. To include
them, explicitly choose `include_reviewed=true` and preview again. Check the
mask and eye counts at risk and the reviewed predictions in `run.replaced_reviews`.
After batch approval, start the pipeline with the returned `repair_scope.photo_ids`,
`run.repair.frames` as `repair_frames`, unchanged options and `run` as
`expected_run`. An empty scope has nothing to start. Review `repair_skipped`
and refresh the subject choice before using results. Inspect offline sources,
changed bytes and manual boxes separately.

### Comparing a requested species or chosen subjects

Best Batch and burst-evidence GET/POST requests accept `requested_species` (a
species name, `taxon:<iNaturalist id>`, or `scientific:<binomial>`) and optional
`subject_overrides` mapping photo IDs to detection IDs. GET encodes the override
object as JSON in its query string. `compare_subjects=true` enables subject
comparison without a species filter. Requests without this context retain the
existing primary-subject ranking.

```json
{
  "photo_ids": [216268, 216270, 215514],
  "requested_species": "Vermilion Flycatcher",
  "subject_overrides": {"216268": 123456}
}
```

Automatic species selection requires a current detection-scoped accepted
prediction. Photo-level keywords and pending predictions identify candidates,
but never establish which bird supplies measurements. Multiple matching birds,
conflicting confirmations, and uncertain identities remain unranked review
items. An explicit override selects a retained animal in that photo for this
comparison; it does not confirm a species or change the saved primary subject.
A conflicting accepted species identification must be reviewed first.

Each card's `subject` records its `detection_id`, selection reason, species key,
candidate predictions with review/model provenance, and `analysis_key`.
`evidence_status` distinguishes ready subjects from `subject_analysis_missing`,
`subject_identity_uncertain`, `subject_identity_conflict`, and
`multiple_matching_subjects`. These review reasons also appear in `ambiguity`.
`coverage.with_selected_subject` counts resolved choices; `with_detection`
counts photos with any retained animal. Mask, quality, and eye coverage count
only evidence belonging to the selected subject. Unresolved or unanalyzed
subjects do not enter score percentiles or rejection suggestions. At least two
analyzed subjects are required for a relative comparison, and an all-rejected
comparison has no suggested best frame.

A ready card can still segment a reed or another animal. Inspect its
`focus_crop_mask_url` and `mask_url`. To record the result, PUT
`detection_id`, `analysis_key`, `mask_digest` (from `card.mask_review`), and
`verdict` (`valid` or `invalid`), and `expected_revision` (from
`card.mask_review.revision`) to `/api/v1/photos/<id>/mask-review`.
A stale generation or review revision returns HTTP 409 without changing the
verdict. Reload the comparison before submitting another decision. Invalid masks remain inspectable and
count toward analysis coverage but are excluded from selected-subject scoring.
Unreviewed masks retain provisional scoring. Best Batch lets you draw a tighter
reviewer box on the original and analyze that region. Earlier reviewed mask
PNGs and boxes are available in `mask_review.history` for that photo.


The `evidence_owner` on a scored card identifies the detection, normalized
region, model, raster, and measurement generation used for its subject scores.
Photo-level eye evidence is unbound. Selected cards also include
`comparison_evidence.status` and a readable `evidence_reason`. For example,
`compatible_primary` means the selected animal can use the recorded primary
measurements without creating a second cache entry. `other_animal`,
`scale_mismatch`, and `primary_unverified` explain why fresh analysis is
needed. Older primary masks can lack raster and model-generation records.
`comparison_evidence.selected_cache` is `stale` when an earlier selected
generation exists and neither route supplies current measurements.

To compute missing evidence, POST the same comparison to
`/api/v1/photos/burst-evidence` with `"analyze": true`. It returns `job_id`;
poll `/api/jobs/<job_id>`, then fetch the comparison again. A selection with
one photo and its `subject_overrides` entry supports both analysis and readback.
Its card contains the evidence and has no relative rank. Each entry in
`result.photos` reports `analyzed`, `cached`, `skipped` with a reason, or
`failed` with an error. For an analyzed or cached entry, match its
`detection_id` and `analysis_key` to the returned card's `subject` fields.
Analysis uses original-derived images capped at 1024 pixels on the longest
edge, SAM masks, and the existing mask-gated eye policy when enabled and its
model is available. Each card reports the actual analysis dimensions and eye
availability. A missing original remains retryable. The cache retains only the
latest published analysis generation per detection, pruning superseded masks in
the same transaction. Switching to another analysis context can require
reanalysis. No flags, ratings, edit recipes, or primary-subject choices are
written by comparison analysis.

Single and batch flag edits remain available during a NAS transfer. They update
the catalog immediately. When flag sync is enabled, edits made during the copy
stay queued for a later XMP sync. Best-photo choices
(`POST /api/v1/species-best/choose`) are saved during a transfer too.

During a NAS transfer, explicit-selection evidence reads remain available when
`analyze` is omitted or `false`, as do per-photo GET evidence requests. Requests
with `"analyze": true` still take a library reservation and return HTTP 409
with code `workspace_busy` while the transfer holds the reservation. This keeps
analysis and metadata changes from racing the transfer. Invalid `analyze`
values do not bypass the reservation; outside a transfer they return HTTP 400.

Subject focus and mask URLs carry `detection_id` and `analysis_key`; consumers
should use the returned URLs together. Their responses refuse stale or foreign
subject evidence with 404 instead of falling back to the photo's primary bird.
Focus responses include `X-Vireo-Detection-Id` and `X-Vireo-Analysis-Key`.
Full-frame previews and subject crops support visual review of pose, eye
visibility, and obstructions; this feature does not introduce aesthetic weights.


## Looking up a finished job

Save the ID returned when you start a job. `GET /api/jobs/<job_id>` first checks
the live runner. After the runner releases a job or Vireo restarts, the same
URL returns its retained terminal record with `historical: true`. Read
`status`, `result`, `steps`, `progress`, `errors`, and `error_count` to
reconcile the outcome. For a chained import, follow `result.process_job_id`
to the processing job. Its `parent_job_id` identifies the import.

Vireo keeps the last 100 finished operations in each of four groups per
library. Imports and transfers, subject analysis and searches, other
user jobs, and automatic maintenance each have their own allowance. The
first job determines the group. An import, its processing job, and all
linked transfers count as one operation. The whole chain stays available
while any step is queued or running.

`GET /api/jobs/history` lists recent finished jobs. The `limit` parameter
counts individual rows, including follow-ups (default 10, maximum 1,000).
`X-Vireo-History-Has-More: 1` indicates older matching rows. For a link or
current selection, `include_job_id` appends that one job if it falls outside
the requested window and matches the same catalog and filters.

Historical jobs are read-only. Older records can have null progress and only
the error messages retained in the result. A 404 means there is no live job
or retained terminal record visible for that ID. A 503 with code
`job_history_unavailable` means the catalog read failed. Retry the lookup
with the same ID.

## Exporting photos with metadata

The export endpoints use an explicit `metadata_fields` list. Saved presets are
not applied automatically to API requests: read `/api/export/presets` and copy
the desired preset settings, including its metadata selection. To preserve
available photographic metadata, send the same request to
`POST /api/jobs/export/preflight` for review and `POST /api/jobs/export` to run:

```json
{
  "photo_ids": [123],
  "destination": "/absolute/path/to/exports",
  "format": "jpg",
  "quality": 92,
  "metadata_fields": ["species", "capture_date", "capture_time", "rating", "location", "camera"]
}
```

Add `"common_name"`, `"scientific_name"`, or both to `metadata_fields` for
keywords from linked species. The existing `"species"` option writes the
stored catalog labels. Set `"naming_template": "{scientific_name}_{original}"`
to include the scientific name in the filename independently of the metadata
selection. See [Species names](export-metadata.md#species-names) for
multi-species photos and missing names.

Preflight's `metadata` object contains `requested_fields`, `metadata_free`, and
a readable `description`. An empty or omitted list explicitly requests a
metadata-free export; Vireo never silently adds fields. Image/container fields
and color profiles may still be present.

Poll `/api/jobs/<job_id>` after starting the export. The completed
`result.metadata.categories` maps each requested category to **photo counts**:
`requested`, `written`, `unavailable`, `failed`, and `not_attempted`.
These last four counts sum to `requested`. A category is available when at least
one of its values can be written; camera/exposure does not imply that every
camera tag was present. Unavailable means no value was available for that
category in the catalog/effective location. No coordinates are invented.
`not_attempted` covers photos that did not reach metadata preparation, such as
render failures or cancellation. `written` counts only successful ExifTool
writes, independently of image creation. A failed metadata write removes the
derivative and reports an export error. Check these counts and `result.errors`
before describing an export as complete. For location-sensitive work, also
verify the output GPS tags with ExifTool when coordinates were available.

### Photo export history

`GET /api/photos/<photo_id>/exports` returns `photo_id` and `exports` in
reverse chronological order. Add `?download=1` to save the JSON. Each entry
includes the source path at export time, the original output path, the current
`path`, settings, saved recipe, version, checksum and file and edit status.
The file status uses existence and size for a quick check. File actions verify
the full checksum.

Send `POST /api/photos/<photo_id>/exports/<export_id>/open` or `/reveal`
with an empty JSON object. For `/relink`, send the entry's current path as
`previous_path` and the new absolute filename as `path`. A stale path,
unavailable file or checksum mismatch returns 409.

For right-click actions, `GET /api/photos/<photo_id>/reveal-targets` returns
`paired_jpeg` and the latest JPEG export ID in `jpeg_export`, or `null` if
there is no such export. To reveal a paired JPEG, post `photo_id` and
`"target": "paired_jpeg"` to `/api/files/reveal`. Omitting `target` selects
the original.

For new exports, `preset_name` labels the record. Always supply the actual
settings too. Add `"export_id"` to `metadata_fields` to embed a random XMP
instance ID for each output. The `export_id` filter accepts the ID with or
without the `xmp.iid:` prefix. See [Export history](export-metadata.md#export-history)
for file handling and retention.

## Worked example

```bash
# 1. Locate the instance (run from a source checkout). For packaged installs,
# set VIREO_RUNTIME to the matching path listed above.
VIREO_RUNTIME=$(python -c 'from vireo.app_paths import default_path; print(default_path("runtime"))')
PORT=$(jq -r .port "$VIREO_RUNTIME")
TOKEN=$(jq -r .token "$VIREO_RUNTIME")

# 2. Probe health.
curl -sf -H "X-Vireo-Token: $TOKEN" "http://127.0.0.1:$PORT/api/v1/health"

# 3. List photos.
curl -sf -H "X-Vireo-Token: $TOKEN" "http://127.0.0.1:$PORT/api/v1/photos"

# 4. Shut down (only if you spawned the instance yourself).
curl -sf -X POST -H "X-Vireo-Token: $TOKEN" \
     "http://127.0.0.1:$PORT/api/v1/shutdown"
```

### Inspect animal tracks in an import

Open a complete saved group with `proposals=1` or pass `proposals=true` to
`get_import_review_queue`. This explicitly decodes available originals and can
take longer than a catalog read. The desktop offers the same comparison.
`proposals.tracking` gives the reference and ordered photo and detection IDs for
each provisional track, counts of links and reasons for interruptions.
Missing or incompatible originals stay unverified.

Matching uses capture order, reversible image registration, motion, overlap
and compatible masks when available. Every extension must also match the
original reference. A gap, ambiguous match or competing animal can end a
track. The limit is 12 frames. Recompute after a correction and compare track
keys to identify affected evidence. No box or label is changed.

### Inspect proposed species sets

In species review, the same original comparison returns `proposals.species`.
Each subject records its identity or a reason for abstaining, prediction IDs,
model scores, available calibration history and geographic context. A model's
candidate score measures relative support within its label set. It does not
estimate the probability of a correct identification.

An agreeing pair must also pass Review's consensus check. A single-model
candidate with a score of at least 0.85 is a separate inspection suggestion.
This exploratory cutoff has no authority to label photos. A weak matching
guess may borrow support from one clear, corroborated reference on a short
track of single animals. The target retains the supporting detection,
predictions and track key. Conflicting identities produce one track exception.
Missing, superseded, ambiguous and rejected guesses cannot establish identity.

`all_subjects_supported` describes coverage of the retained animals. Verify
the whole composition for missed animals. A supported set still requires
review. Existing labels are preserved. Evaluate frozen sets separately using
`services.import_species.evaluate` with one independent reference set per
photo, including empty sets for confirmed negatives. A species match alone
cannot prove which individual animal was followed.

### Compare possible keepers

For a quality group, `proposals.quality` keeps the current leader in
`control_id` and lists a separate experimental inspection order. Each row
shows the focus basis, component values and difference from earlier choices
in framing, aspect or silhouette. Only an original, detection-bound eye
measurement with adequate resolution, confidence and contrast adds support.
A head crop link pins that measurement. No penalty applies for a hidden eye.
Unmatched, unmeasured, completed, rated, flagged and multi-animal frames stay
visible. Check every frame for different actions, obstruction and unique
records. Neither the inspection order nor a clipping warning changes a flag.
Animal presence and absolute usable focus still need independent validation.

Run `python vireo/keeper_replay.py groups.json` on a local array of objects
with `encounter`, `frames` (review cards), and `preferred` (all preferred IDs,
including an empty list for no picks). Supply an optional `behavior` per frame.
Keep encounter IDs stable across related groups and derivatives. The report
compares the saved order when present, detail alone, individual features,
a weighted order with and without diversity and a linear preference model
trained on other encounters. It counts frames inspected, preferences and
distinct behaviors recovered within each group. Missing behavior labels
cannot measure behavior coverage. No flags are issued, so false pick and
reject rates are unavailable. Use the separate keeper evaluation tool for
absolute usability. Replay on earlier agent decisions is for development only.

### Save and check import proposals

Every operation needs `expected_workspace_id` and `run_key`. Start with the
run report's `review.policies`. The photographer chooses a separate mode
for species, picks and rejects in Review effort by import. Observe is the
default. Assist can display suggestions before any automatic action is
validated. A fresh installation has no validated release. No client can
supply its own release or activate automatic changes through the versioned API.

Use `POST /api/v1/review/imports/proposals` with these fields.

| Operation | Additional fields | Result |
|---|---|---|
| `observe` | `action` and `group_key` | Save an unseen comparison before individual review. Keep the returned token. |
| `preview` | `action` and `group_key` | Inspect the frozen prediction, exact additions, exceptions, policy and audit sample. |
| `reveal` | `token` | Read the saved prediction. A blind comparison requires reported individual inspections and decisions first. |
| `audit` | `token`, `photo_id`, `actor`, `expected_revision`, `result` | Record a separate inspection. A problem pauses the action in this run and reopens that decision. |
| `mode` | `action`, `mode`, `release`, `choice_id` | Switch to observe or assist using the current policy's release and choice ID. Changing modes invalidates old approvals. |

Use `species` with a species group or `pick` and `reject` with a quality group.
Audit results are `ok`, `incorrect`, `uncertain`, `wrong_subject` or `lost_keeper`.
A short random sample includes all kinds of outcomes. The other lists cover
proposed additions, no changes and hard cases. Check these separately.
Targeted samples cannot estimate population error. A blind save hides
experimental predictions from the response. It cannot establish that the
reviewer never saw other evidence. Keep independent evaluations separate.

A released policy must have an independently reviewed study with a matching
recipe, detector, classifier label sets and settings. Compute one-sided exact
binomial bounds using independent encounters, including the uncovered ones.
Both the upper error bound among covered encounters and the lower coverage
bound must clear the predeclared limits. Automatic application additionally
requires the study's explicit authorization and the photographer's choice.
Quality decisions have no released writer.

To accept the exact displayed changes, send `token`, `actor` and the matching
`mode` to `POST /api/v1/review/imports/apply` with the same scope. The action
can only add an existing, matched taxon for an untouched animal with direct
model agreement. The server verifies the selection again under the catalog
and grouping locks. Stale evidence, an empty selection or a changed policy
blocks the batch. Retry a lost response with the same token. An earlier
receipt records the original result even after an undo. Check the queue for
current state. Do not submit a second activity report. Individually review every remaining
photo in the preview’s `review_ids` list.

Check the receipt's sidecar queue and use the existing guarded undo with its
`edit_id` while the edit is still the latest. Undo restores the grouping and
queues sidecar reconciliation. Reopen the queue for changed decisions.
A failed audit never undoes unrelated work.

The report separates verified writes from reported approvals. It includes
frozen sample sizes, results, outstanding audits, time spent preparing saved
proposals, missing photos and subsequent catalog changes. `comparable` is a
minimum completeness check. Match task scope, shoot difficulty, follow-up
age, photographer effort and preference recovery before claiming savings.
A pending review, an offline replay or a silent client cannot show a gain.

### Evaluate a saved species proposal

Save the reveal response and supply a separate array of labels in the same
capture order. Each reference photo has `photo_id`, `species` (all expected
identity keys, empty for a negative) and `regions`. Each region gives its
`detection_id`, a stable individual `animal` identifier or null for background,
and a boolean `repositioned` for crop corrections.

Run `python vireo/import_replay.py proposal.json labels.json MODEL` with
the exact stored classifier name. The report measures continuity on adjacent
annotated regions, wrong transfers even between animals of the same species,
missed labels, extra labels, negative images and exact sets. The baseline
sweeps confidence cutoffs on that model's retained candidates for the same
photos. It cannot reconstruct discarded classifier outputs or independently
validate a release. Keep encounter membership and evaluation dates with the
reference labels.
