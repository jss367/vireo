# Pausing background jobs

Use **Pause** on a running job on the Jobs page, then **Resume** to continue
with its current progress. **Pausing…** means the worker is finishing its
current photo, batch, request, or analysis stage. **Paused** means it reached
a safe checkpoint. This kind of Resume requires the same running Vireo process.

When several jobs are visible under Active, **Pause shown** and **Resume shown**
apply to eligible jobs matching the current filters. The count on each button
shows how many jobs it targets. Jobs started after the click are unaffected.
Bulk Resume skips automatic pauses such as a disconnected drive or low disk
space. Check the reason on the individual job before resuming it manually.

## Recovering a finished or interrupted run

Open the job under History. The available action depends on the work and the
inputs saved with that run.

- **Resume job** starts a new run that checks for valid saved results and
  reuses them. For example, previews already in the cache can be skipped.
  Progress counts start over. An interrupted item may run again.
- **Restart job** starts over using the saved choices and current library
  settings. **Run again** does the same for completed jobs.
- **Show later run** opens the follow-up. Repeating the same request opens
  that run, even if it already finished. To run again, use the latest job.
- Imports have separate controls for failed files, remaining parts and
  interrupted imports. Follow the options shown on the import.

Vireo checks the original scope and settings again at launch. A collection
can have different members now. If the collection is missing or the saved
settings are incomplete, return to the original tool. Moves, deletion,
uploads, publishing and other actions requiring fresh review have no generic
restart button. Automatic jobs remain under the control of their scheduler.

## Restarting for an update while jobs run

When a downloaded update is ready and jobs are still running, the desktop app
asks what to do. **Restart After Jobs Finish** waits for them.

**Restart and Resume Jobs** appears when Vireo can start at least one of the
jobs again. It restarts now. After the update, Vireo does the same thing as the
**Resume job** or **Restart job** button for each of those jobs. The dialog
names the jobs that reuse saved results, the jobs that start over, and the jobs
that stop because Vireo can't start them again, such as imports. Paused jobs
stop and stay stopped.

When none of the jobs can start again, the dialog shows **Restart Now**, which
stops them.

A job that ends on its own or that you cancel before Vireo stops isn't started
again. The button is also hidden when another Vireo window or a headless server
keeps the jobs running.

After the restart, a message names each job that started again. If a job
couldn't start, the message says why and links to that job. The messages stay
under the bell.

## Supported jobs

| Work | Pause boundary |
| --- | --- |
| Assign locations, clean up duplicates | Between location batches or duplicate groups |
| Submit iNaturalist observations | Between observations, after releasing the reader lock |
| Recompute missed photos | During calculation, before saving |
| Export or import cache bundles | During writing or validation, before the final commit |
| Remove selected cache files | Between committed batches of up to 100 files |
| Check folder availability, discover new images | Release resources before pausing and repeat the interrupted check on Resume |
| Convert a video for playback | Stop the encoder and release its slot. Resume encodes this clip from the beginning. |
| Review browsing caches, clear reviewed browsing caches | Between cache entries and before opening each source |
| Prepare full resolution, generate previews, cache originals for offline use, release local originals | Between photos |
| Generate thumbnails, extract subject masks | Between photos |
| Export photos, export for iNaturalist, move selected photos | Between photos and after export metadata finishes; active subprocesses finish and moved-folder counts are reconciled before a pause is confirmed |
| Send to NAS and move entire folders | Between preflight checks and local files; active rsync copies and remote verification processes are stopped and reaped before pausing. Resume retains completed files and restarts interrupted subprocess work. Transfer serialization locks are released while paused. |
| Stack focus | Between frames, while aligning them and again while blending them |
| Verify photo hashes | Between files, after committing the completed batch prefix |
| Adjust capture time | Between photos, after the metadata write and catalog update |
| Scan for duplicates | Between duplicate groups |
| Score sharpness | Between burst groups, saved scores, and automatic flags |
| Analyze photos for culling | During metadata loading, between scene-hash calculations and species groups, and before saving the final result |
| Regroup encounters and bursts | Between loading, grouping, and saving stages |
| Verify installed models | Between models |
| Fetch regional species labels | Between request progress updates |
| Copy photos during processing | During discovery, between metadata batches of at most 100 files, and between copies |
| Import Lightroom catalog keywords | During catalog reading and merging, and between photos after committing completed keyword writes; source catalog read locks are released before pausing |
| Verify abandoned import staging folders | During directory enumeration and between files |
| Scan memory cards, verify archive copies, delete verified card files | During card discovery, between files or archive hash groups |
| Classify photos | Between photos and stages; label embedding computation checkpoints and releases shared cache locks before pausing |
| Precompute label embeddings | Between label batches, after saving resumable progress and releasing shared cache locks |
| Prepare one or all species for iNaturalist | Between species, between candidates, and before comparing edits. Canceling keeps completed comparisons. Preparation never uploads an observation. |
| Publish a website | During preparation, before the final replacement of published files |
| Scan folders, repair metadata, import in place, import photos, process pipelines | Existing coordinated checkpoints |

## Disconnected photo storage

A folder scan generates thumbnails only for photos it found. If a drive or
network share disconnects, Jobs names the volume and pauses work that needs
it. Vireo checks the volume about every 30 seconds and retries the interrupted
item when storage responds. Choose **Resume** to check immediately after
reconnecting. A separate manual pause stays in effect.

These checks cover thumbnail and preview generation, subject detection,
standalone classification and mask extraction, visual indexing, species
comparisons, full-resolution preparation, caching originals, verifying file
hashes, and reading photos for export. Jobs share the result for each volume.
Cached previews can still be reused. A single missing file on a reachable
drive follows the job’s normal error handling.

The check applies before an export claims its output file. Vireo doesn’t
automatically repeat writes, moves, or deletions when a drive returns.

## Low disk space

A Process run pauses itself when less than 2 GB is free (2% on a disk smaller
than 100 GB) where it writes, and continues once twice that is free. The Jobs
page says how much is free and when the run continues. Resuming it by hand
keeps it running until space has recovered. A pause the user asked for is never
resumed automatically. A split import waits for its paused Process run.
Process, imports and split imports warn while less than 10 GB is free (5% on a
disk smaller than 200 GB). `vireo/disk_space_watch.py` holds the rules.

## Cancel and completion

Canceling a paused job wakes it so it can exit and perform its normal cleanup.
Completed work remains subject to the job's usual cancellation behavior.
An accepted pause during the final item is honored before the runner publishes
completion, after the worker has released its resources. Completed file writes
remain intact while the job waits for Resume or Cancel.

## Exceptions

These jobs deliberately remain without Pause in the current implementation:

| Work | Reason |
| --- | --- |
| Download models or taxonomy | Downloads and setup delegate to external downloaders, active network streams, or installation steps. Their progress notifications do not establish a point where all work has stopped. Taxonomy installation also performs large database transactions. Supporting pause requires separate download and installation coordination. |
| Synchronize metadata to XMP sidecars | A job holds the shared synchronization lock while collecting and writing changes. Parking inside that operation would block other synchronization jobs. The lock and change snapshots need a resumable batch protocol. |
| In-place imports from a saved new-photo list | These imports hold a shared lock for the entire operation so concurrent imports cannot reuse the same saved list. Pausing would block those imports and delay their cancellation. Ordinary in-place imports support pause. |
| Work Locally: stage, synchronize, or discard, for individual folders or the whole library | These transitions reserve folder or library state while switching between remote and local files. An indefinite pause can block other operations or leave a transition pending. |
| Import photos in parts | This job only starts and follows the import, Process and move jobs of each part. Pause the one that is running. |
| Batch deletion from the library or disk | Disk deletion and catalog reconciliation span multiple phases. Pausing between them could leave the catalog pointing to files already removed for an indefinite period. Verified memory-card deletion has a separate per-file protocol and supports pause. |
| Create panoramas | The external tool runs without a coordinated pause checkpoint. |
| Copy a catalog backup or prepare a restore | The copy supports cancellation. It cannot be suspended in place. |
| Rank highlights, backfill working copies | These internal operations have no safe checkpoint. |
| Clear grouping history or perform a single cleanup commit | The transaction or file deletion and catalog reconciliation must finish together. |

Website publishing's final replacement step is also uninterrupted, even when
Pause was available earlier in preparation. Once that commit step begins,
new pause and cancellation requests are rejected.
The final import handoff follows the same rule: pending requests are honored
before creating the import collection and starting follow-up processing;
after the handoff begins, control the follow-up job through its own controls.

Folder transfers also have an uninterrupted final commit: updating catalog
paths and removing the source originals. Pause and Cancel are unavailable
during that step, and the Jobs page explains why. Any pause during verification
invalidates the earlier checks; the transfer repeats verification after Resume
before entering its commit. Cancel before commit retains the source originals.
Once paused, a transfer also treats its destination as shared: Resume does not
overwrite files that arrived while it was paused, and failure or cancellation
does not delete that destination tree. Conflicting files stop the transfer and
leave the originals intact.
Date-organized folder moves commit one photo at a time, so photos already moved
remain moved after Cancel.

Send to NAS releases the global metadata synchronization lock after its optional
sidecar-writing phase and reacquires it for final verification through source
cleanup. A pause during sidecar writing waits for that phase to finish. Pausing
verification releases the lock; Resume reacquires it before fresh verification.
The long copy does not keep the sidecar lock held.

## Adding a new job

Declare the history policy in `vireo/web/job_recovery.py`. Only allow a new
run if the ordinary launcher can validate all required inputs, including
scope. A missing selection must never expand to the whole library. Mark a
worker incremental only if it checks existing results. Cover both an
interrupted run and a repeat request in `vireo/tests/test_job_recovery.py`.

Declare each job type in `vireo/job_runner/pause_policy.py`. Supported jobs
default to pausable; exceptions must have an explanation that appears on the
Jobs page. Unknown types without an explicit `pausable` declaration are rejected
by both runner launch APIs. The production-launcher audit test also requires
literal job types to have a central policy. Dynamic families (such as model
downloads) must explicitly declare their policy at the launcher.

Use
`runner.is_cancelled(job_id)` at a safe checkpoint when the worker handles
cancellation itself, or `JobLaunch.checkpoint(job)` when cancellation should
unwind the worker. Both retain the worker's local state during a pause.

`job_runner.work_control.WorkControl` provides shared checkpoints, a nonblocking
subprocess-stop probe, and an atomic commit boundary. `repeat_on_pause` can unwind
a repeatable unit before parking and retry it after Resume. `SerializedWork` releases
and reacquires transfer locks around a pause. Read-only external commands can
use `run_controlled_process`, which stops and reaps the subprocess before
parking and restarts the command on Resume. A caller that verifies files before
deleting originals must check the control's pause generation and reverify after
any pause, including a request racing the commit boundary.

Test Pause → Resume and Pause → Cancel using observable checkpoints. Verify
that subprocesses have exited, locks are available, completed writes persist,
and an indefinite pause cannot make stale verification authorize deletion.

Do not park while holding a database write transaction, a shared lock, an
inference permit, or while another worker or subprocess is still active.
Use `runner.cancellation_requested(job_id)` for cancellation-only probes inside
those operations. Multi-worker jobs must coordinate all participants before
publishing the paused state. Include `pausing` and `paused` in checks that
prevent another job from changing the same reserved state.
