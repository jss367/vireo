# Audit page JavaScript

`vireo/templates/audit.html` (Audit, at `/audit`) is a **module page**
(`frontend-module-pages.json`; see `vireo/static/misses/README.md` for the
conventions). The template loads one entry module after the shared navbar:

```html
<script type="module" src="/static/audit/boot.js"></script>
```

| File | Responsibility |
| --- | --- |
| `state.js` | The `state` object (each check's last results) and the check and hash-status labels |
| `shared.js` | The boundary with shared code: `safeFetch`, `showToast`, the escape helpers |
| `helpers.js` | `byId`, the status line's found/clean/error states, and posting an audit action |
| `summary.js` | The tabs, the latest summary banner and its chips |
| `jobs.js` | Launch, reattachment, progress, selection and loading saved reports for the active tab |
| `drift.js` | Drift between the catalog and XMP sidecars, resolved per row or in bulk |
| `orphans.js` | Catalog entries whose file is gone |
| `untracked.js` | Files the catalog does not know: import, or send their folders to Process |
| `sidecars.js` | Stray `.xmp` files, moved to the Trash |
| `gps.js` | GPS excursions and stuck positions in shot order, with reversible catalog coordinate corrections |
| `clocks.js` | Camera Clocks shows shot order, GPS, place and daylight evidence, including review-only warnings. Suggested time zone changes show an example and use the capture-time job with preview and in-page confirmation. |
| `clock-pairs.js` | Camera Clocks photo comparisons, recorded offsets, GPS evidence and a read-only lightbox for each pair |
| `subjects.js` | Subject evidence counts and paired frame and crop sheets for Highlights suggestions and reference photos |
| `integrity.js` | Hash verification totals, current flagged files and Accept Current File |
| `boot.js` | Binds actions, connects each report to its renderer, and loads the summary and Integrity tab |

Each scan sends one `POST /api/jobs/audit`. The `photos` plan runs the
available checks except file verification. Only **Verify originals** sends
`integrity`. Older clients can still request the combined `all` plan.
The summary shows separate completion dates and estimates from active
time per photo or per byte. A new fixed review may use a previous review’s
rate. Completion dates always come from the current scope.
The worker owns the plan. The page discovers the running job and completed
reports through `GET /api/audit/reports` and reads details for one check
at a time. A Jobs link specifies the job ID. Otherwise each tab shows its
latest saved report. A selection generation drops responses after a tab
change. The job and report keys include the Library review token when
present. A review uses the fixed collection, skips both folder walks, and
never records whole-library coverage.

Every completed check refreshes the summary banner. Rendered rows carry
`data-photo-id` (Drift also `data-direction`) or a row index `data-idx`
(Untracked, Sidecars: paths are looked up from state by index, never written
into markup); one delegated listener per table reads them. Camera Clocks fix
rows carry `data-finding` and `data-fix` indexes into `state.clockData`, so the
photo ids a fix rewrites never pass through markup. The summary chips
carry `data-tab`. The page registers no page hooks and writes no `window`
globals.

## Running checks

`POST /api/jobs/audit` starts a single check or a plan of checks. The page
keeps the job ID in the URL. Opening a job follows the existing run and
loads individual reports on demand. Jobs keeps the small counts and step
statuses in history, with compressed reports beside the catalog.

## Rule changes and evidence

The `outstanding` job chooses checks after binding its review. The summary,
the paginated outstanding list and the calendar share the freshness predicate
in `repositories/audit_coverage.py`. File comparisons can read individual
photos. GPS needs whole folders. Clocks and subjects use the full set.
Incremental reports keep findings for untouched photos within the same set.

When a photo check changes meaning, append a sentence explaining the change
to its history in `RULES`. The number of entries is its version. The test
in `test_audit_rule_versions.py` flags edits to the main checks. Review
changes to their dependencies too. If a refactor leaves earlier audits
valid, document why when updating the implementation fingerprint.

When a check starts using a new input, update its revision triggers in
`canonical_schema.py` and migrate existing catalogs. Each check captures
revisions before scanning and publishes coverage with its report. Scope
tokens keep fixed reviews separate. The unversioned batch table preserves
legacy dates and never satisfies a current rule.

## What a check covers

An Audit run covers either the whole library or one Library view's fixed
review. Filters or selections changed after the review was taken do not
change what it checks. Camera Clocks and GPS Jumps read stored metadata for
photos in available folders and group the usable evidence by folder and
camera. Untracked Files and Stray Sidecars scan library folder roots, so
they run only for the whole library. Adding a single photo does not include
its siblings in a folder scan.

Camera Clocks can offer **Both places** alongside the corrections for a
mapped place. This applies when one camera returns to the same manually
tagged place without coordinates on the same day. The camera must have
kept the same offset in shutter order, with no conflicting GPS or clock
evidence. The wider choice keeps the moment of capture and shows its own
photo count, file range and preview. Confirm that the places shared a time
zone before applying it. The comparison photos show the boundaries of the
mapped visit, and each correction stays within the audited set.

## Bulk keyword repairs

The saved Drift report carries the rows and a `review_token` for the catalog
and their differences. The table displays 100 rows at a time. Bulk actions
cover the complete report in this scope.
`POST /api/audit/resolve-all` requires that token and a direction. A stale
review returns HTTP 409 and the page scans again. Each repair rechecks
its row inside the history transaction so a later change stops the run
without losing completed repairs.

Using XMP updates the catalog immediately. Using the catalog queues
sidecar changes for the next metadata sync.
