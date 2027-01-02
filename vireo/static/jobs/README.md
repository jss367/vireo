# Jobs page JavaScript

`vireo/templates/jobs.html` (the Jobs page at `/jobs`) is a **module page**
(`frontend-module-pages.json`; see `vireo/static/misses/README.md` for the
pattern). After the shared `import-recovery.js`, the template loads one entry
module:

```html
<script type="module" src="/static/jobs/boot.js"></script>
```

and the browser loads every other file through `boot.js`'s imports.

Both the Jobs and Import pages load `/static/import-recovery.js` to recognize
failures before copying begins. New jobs record `result.import_not_started`;
the helper also recognizes the disk-space error on older history rows. Those
rows offer "Retry import" without inventing a failed-file count, and participate
in the same active-retry and completed-descendant gates as failed-file retries.
"Retry directly to NAS" is available for a local-processing import that failed
before copying. The server checks that neither the original run nor later
attempts left imported photos, preserves the frozen archive destination, and
runs the selected process in the archive instead of staging.

| File | Responsibility |
| --- | --- |
| `state.js` | Page state: the `state` object (`activeJobs`, `historyJobs`, the selection `selectedJobId` / `selectedSource` / `currentView`, the poll timer and per-list refresh ownership `jobsPollState`, the SSE stream, leaf buffers, collapsed steps, optimistic cancels, pending restarts and retries, source-cleanup reviews, library names), `LEAF_MAX`, and `jobsElement` |
| `shared.js` | The boundary with shared code: `escapeHtml`, `escapeAttr`, `safeFetch`, `showToast`, the navbar's `formatJobType`, the `VireoTime` formatters, and `import-recovery.js`'s `importFailedBeforeStart`, `canRetryImportDirectToNas` and `directNasImportRetryBody` |
| `format.js` | Escaping, elapsed time and "ago" text, status icons, live-status checks, progress percentages, `jobConfig`, and `plural` |
| `move-route.js` | The move-folder route: From/To paths, and the capture-date folder note built from the plan or the finished result |
| `source-cleanup.js` | Original-folder cleanup after a date-organized move (`state.sourceCleanupReviews`), and the confirm checkbox listener |
| `import-retry.js` | Import Retry, Resume and Restart: in-place restart eligibility and takeover, archive retry gates, `importResumeTakeover` (mirrors `import_resume_takeover` in `services/imports.py`), hints, and the retry request body |
| `import-parts.js` | "Import the remaining N photos" on a split import that stopped early, or a link to the later run that took them |
| `recovery.js` | Start or open a follow-up from history and pause or resume eligible jobs in the filtered active list |
| `job-card.js` | The job card: header controls (pause/resume/cancel), meta, import controls and server-provided recovery actions, pause and interrupted banners, the link to the original audit run and its photo scope, and finished results |
| `troubleshoot.js` | Review a local case summary, copy a prompt, launch a connected desktop assistant or open the issue review form. The dialog lives outside the polling pane. |
| `outcome.js` | Finished summaries, details and links. Only display server-authored prose. A recent iNaturalist comparison can reopen the standard review dialog with the original account, species and signed suggestion. |
| `steps.js` | A job's step tree: progress bars, throughput and ETA, current file, errors, repair lists, and recent files |
| `polling.js` | `fetchJobs()` (`/api/jobs`) and `fetchHistory()` (`/api/jobs/history`) |
| `follow-ups.js` | Hold new jobs in this tab, change a queued job’s prerequisite, and inspect a website before approving a review |
| `turns.js` | Jobs that wait for their turn: the Waiting status, the sentence on what a job waits for, and the Run next button |
| `lineage.js` | Who started a job and what it follows: `groupOperations` (a root job with the follow-ups it started, at any depth), the "Started by Vireo" / "Following your Import" text, the repeat note for a system task's collapsed failures, and the origin filter |
| `list.js` | The job list pane: the type, status and origin filters (`filteredHistory`, `applyFilters`), list items grouped by operation, the running badge, and the list click listener |
| `selection.js` | Selecting a job and following a live one over `/api/jobs/<id>/stream` |
| `detail.js` | The detail pane for one job, step toggling, and the Active, Queue and History overviews |
| `actions.js` | Detail pane clicks: cleanup buttons, Show that import, Retry/Resume import, step toggles, pause/resume, and cancel |
| `boot.js` | The entry module: binding the list, filter and detail-pane listeners, the first fetches, and the pollers |

Page state is the one `state` object in `state.js`; files write its fields,
since a module cannot reassign another module's binding. The `getSelectedJobId`
page hook lets the desktop cancel command check the selected job or pending
deep link against the current list. A completed or unavailable selection
never authorizes cancellation of a different job. This page writes no
`window` globals.

The other files only declare functions and initialize passive state. Boot
calls `bindJobListClicks()` (`list.js`), `bindSourceCleanupConfirm()`
(`source-cleanup.js`), `bindDetailPaneActions()` (`actions.js`),
`bindRecovery()` (`recovery.js`), `bindRunNext()` (`turns.js`) and
`bindPartsRecovery()` (`import-parts.js`), binds the polling Retry button and
the type, status and origin filters (the first two used to carry `onchange="applyFilters()"`),
then loads both lists when visible. Active jobs refresh every two seconds
while busy and every ten when idle. The ten recent history rows trigger a
full refresh on change, with a two-minute fallback for older rows.

Extract features groups failures by cause as they happen. Each group keeps
three example filenames and links to the first 100 affected photos in the
Library. The step tree preserves these groups in History. Earlier results
can show a saved exception as an example alongside the failed photo IDs.

The server supplies `recovery` on eligible history rows. Resume on a live
job continues that worker. Resume from history creates a linked run that
reuses valid saved results. Restart and Run again also start linked runs.
The server rechecks eligibility and returns the existing child for duplicate
requests. Bulk controls send only the visible eligible IDs. The runner
skips jobs that changed state and preserves automatic pauses.

A failed step shows its error. Only the job can offer recovery actions such
as Retry import or Resume. The runner cannot retry an individual step.
Each job keeps its own step expansion choices and recent filenames across
polls. A change of source within an in-place import clears that step's
filenames. When a job leaves both lists, its step state is discarded.

Browser tests reach the modules through `tests/e2e/module_pages.py`: the
Jobs test files override the `page` fixture with
`install_page_module_exposure(page, "jobs", "jobsState")`, then set
`jobsState.historyJobs` and call `pageModules.detail.renderHistoryDetail(...)`.
The node harnesses (`tests/frontend/jobs-polling.test.mjs`,
`vireo/tests/jobs_in_place_restart.cjs`, `jobs_import_resume.cjs`) run the
module source with its imports and `export` keywords removed.

Keep these request-ordering rules intact when changing this code:

- Active jobs and history have separate request generations. Explicit refreshes
  abort and retire older requests; regular polls skip an occupied lane. HTTP,
  JSON and list-shape failures preserve the last successful list. Requests time
  out after 15 seconds so a stalled connection cannot block future refreshes.
- The sidebar warning identifies which list failed and whether saved data is
  being shown. An unsuccessful first load stays unavailable rather than claiming
  there are no jobs. Each lane clears only its own error after a valid response.
  Polls retry automatically; the keyboard-accessible Retry now button retries
  failed idle lanes without duplicating pending work.
- A selected active job that leaves `state.activeJobs` is looked up in
  `state.historyJobs`; if it is not there yet, `fetchHistory(true, true)` records
  that selection and starts a fresh history snapshot once. Further polls
  reuse the pending request, and the next successful response reconciles it. Failure or replacement preserves the intent; a changed selection
  or a job that became active again is left alone. A valid history response
  moves it to its history row, or back to Active if the row is absent.
- Only one SSE stream is open at a time. Changing the selection or the view
  closes `state.sseSource` first, and the stream handlers only redraw the detail
  pane while their job is still selected. The `complete` event refetches both
  lists.
- `state.cancellingJobIds` keeps the optimistic "Cancelling…" button across polls
  until the job leaves the active list; a failed cancel clears it.
- `state.sourceCleanupReviews[id].busy` blocks a second review or cleanup request
  while one is in flight, and a failed or stale review never leaves an armed
  cleanup button.
- Retry/Resume import is gated twice: at render (`hasActiveRetryFor`,
  `importResumeTakeover`) and again on click, because a poll can land between
  render and click. The server enforces the same takeover rule with a 409.
- History starts with 100 rows. Load older jobs expands that window in steps
  of 100, up to 1,000. A linked or selected job can be returned separately
  via `include_job_id` so a refresh preserves it outside the window.
- When inherited processing evidence is outside the loaded history window,
  polling asks the recovery-options endpoint for authoritative Resume
  eligibility. It also checks when no processing receipt reached the import
  checkpoint, since the pipeline may already record the handoff. Responses
  apply only to the same history-row object, and
  later polls recheck eligibility without caching the HTTP response.
  Failed eligibility requests show an explanation and Check again action;
  they never enable an unverified import retry.
  Pre-copy local imports also check direct-NAS eligibility before showing
  that option and recheck it on click; the original retry remains available
  during this read-only NAS check.
- Saved processing provenance retains groups: every group must have a
  surviving pipeline, while IDs within a legacy inferred group are
  alternatives. Server recovery preserves these groups before preparation
  so a later cancellation cannot change an alternative into an obligation.
- Restart import replays a failed or cancelled in-place import's saved scope
  and settings in the original catalog. It rescans rather than resuming at
  the old progress counter. `state.inPlaceRestarts` keeps pending requests disabled
  across redraws; a later run's `config.restarted_from` replaces the button
  with a link. The server serializes admission and rejects duplicate restarts,
  including requests from another tab, with the existing child's job id.

`tests/frontend/jobs-polling.test.mjs` covers response ordering, late errors,
timeouts, invalid payloads, retained data and selection handoff.
`tests/e2e/test_jobs_polling.py` covers the real page, keyboard Retry,
non-overlapping scheduled polls and automatic recovery in Chromium and WebKit.

## Queue

The Jobs page separates the live rows in `/api/jobs` into Active and
Queue. Queue includes jobs with status `queued` and running jobs
with a nonempty `waiting_on` list. Paused jobs stay in Active. The two
groups share the same selection and progress stream, so starting a job
preserves its open detail pane. Process positions and comparison turns
are independent. Each follows its own order from the runner.

### Choosing when to start

Select **Hold new jobs in this tab**, then submit work from its usual page.
The navigation bar links back to Queue while this setting is on. Choose
**When to start** on a queued job to release it, keep it on hold, or wait
for another job. Turning the setting off leaves existing jobs alone.
A successful prerequisite releases every job waiting for it. A failure,
cancellation, or incomplete result leaves those jobs blocked. Choose a
different prerequisite, release them explicitly, or cancel them.

The tab sends `X-Vireo-Queue: hold` on same-origin POST requests. The runner
applies it to user launches, including singleton jobs and Process runs.
Automatic follow-ups, system tasks and temporary work keep their own timing.
New-image discovery for a snapshot runs immediately as preparation.
The hold applies after the launcher validates its request. A job still
reserves its singleton and relevant library paths. It takes no worker or
sleep assertion while queued. Resource limits still apply after release.

`POST /api/jobs/<id>/queue` takes `{"after":"hold"}`, `{"after":null}`
or `{"after":"<job id>"}`. Each job can have one direct prerequisite.
The runner checks the library and rejects cycles under the same lock it
uses for promotion. The `queue_gate` field explains the current wait.
Queued work stays in this Vireo process when the tab closes. Restarting
Vireo stops it and leaves a record in History. An update cannot release a
hold or bypass an unfinished dependency by restarting the job.

### Sharing a plan from another service

An external service can publish user-requested follow-ups before it submits
them. Replace `<database>.job-plans-<catalog key>.json` atomically beside
the database, using the current library's numeric key from
`/api/jobs` (`active_workspace_id`). Keep the file under 32 KiB and use
local ISO timestamps, matching the runner's clock. Remove the file if
the plan is canceled. This example shows one future step.

```json
{
  "version": 1,
  "source": "Photo workflow",
  "created_at": "2027-01-02T08:00:00",
  "expires_at": "2027-01-04T08:00:00",
  "steps": [
    {
      "type": "representatives",
      "title": "Full-library species review",
      "after": "After the website export passes inspection",
      "match": {"species": null, "photos": null}
    }
  ]
}
```

The service owns submission and any checks between steps. Vireo displays
up to 50 steps in file order. Each step disappears on expiration or when
a job submitted since `created_at` in this library has the specified type
and all the indicated config keys and values. Use a distinct match for each
step, such as a specific export destination. An empty match accepts any
job of that type. A failed submission that produced a job record appears
in History. Renew the plan for a retry with a new creation time.

Only the source, type, title and prerequisite appear in `planned` on
`/api/jobs`. The file cannot start or control work. Invalid plans show a
warning while the ordinary queue remains available.
