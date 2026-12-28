// Import submission, job progress, completion, and failed-file retries.
// ES module.

import {
  afterMoveRequest, deferNasTransferRequest, localProcessingRequest, selectedAfterImport,
} from './after-import.js';
import {
  importRemoteTargetId, normalizeRemoteSubpath, remoteArchiveSelectionReady, selectedFolderTemplate,
} from './destinations.js';
import {
  addImportTagFromInput, importFormProblem, selectedFileTypes, selectedImportMode, showError, updateStartGate,
} from './form.js';
import { importLocationChoices } from './locations.js';
import { newImagesImportBody } from './new-images.js';
import { agreeToParts, partsStorageNote } from './parts.js';
import { renderResult } from './results.js';
import { importCheckedCount, importGridCards, importSelectableCardPaths } from './selection.js';
import { formatBytes, jobLink, canRetryImportDirectToNas, directNasImportRetryBody, phaseEstimate, preferredScrollBehavior } from './shared.js';
import { state } from './state.js';

/** @param {HTMLElement} el @param {Record<string,ImportFolderCounts>} folders */
export function renderFolderTable(el, folders) {
  el.innerHTML = '';
  Object.keys(folders).sort().forEach((rel) => {
    const c = folders[rel]; if (!c) return;
    const tr = document.createElement('tr');
    const name = document.createElement('td');
    name.textContent = rel;
    const copied = document.createElement('td');
    copied.className = 'num';
    copied.textContent = c.copied + ' copied';
    const skipped = document.createElement('td');
    skipped.className = 'num';
    skipped.textContent = c.skipped_duplicate + ' duplicate';
    const failed = document.createElement('td');
    failed.className = 'num';
    failed.textContent = c.failed ? (c.failed + ' failed') : '';
    if (c.failed) failed.style.color = 'var(--danger)';
    tr.append(name, copied, skipped, failed);
    el.appendChild(tr);
  });
}

/** @param {ImportRequest} body @param {string | string[]} fileTypes */
function applyCopyOptions(body, fileTypes) {
  body.folder_template = selectedFolderTemplate();
  body.file_types = fileTypes;
  if (/** @type {HTMLInputElement | null} */ (document.getElementById('includeVideos'))?.checked) {
    body.include_videos = true;
  }
  body.skip_duplicates = /** @type {HTMLInputElement} */ (document.getElementById('chkSkipDuplicates')).checked;
  body.verify_by_hash = /** @type {HTMLInputElement} */ (document.getElementById('chkVerifyByHash')).checked;
  body.trust_likely_duplicates =
    /** @type {HTMLInputElement} */ (document.getElementById('chkTrustLikelyDuplicates')).checked;
}

/** @param {ImportRequest} body */
function applyPreviewSelection(body) {
  // Only a COMPLETED preview describes a file list; with none the import
  // sends no selection at all and copies everything, which is what the
  // screen says. This branch is copy-mode only for a second reason:
  // previewImport() captures the signature BEFORE its `if (!copyMode)`
  // return, so an in-place preview leaves it non-null and the guard alone
  // would post a file list to a route that scans whatever is on disk.
  if (state.importPreviewCapturedSignature !== null) {
    // include_paths is NOT the checked boxes. A deselection only counts if
    // the file was eligible in the first place, so a click landing on a
    // duplicate before its verdict arrived is discarded here — nothing
    // else ever removes it from importDeselected. Duplicates must reach
    // the job or they land in no ledger bucket: skipped_duplicate is only
    // incremented inside the copy loop over the FILTERED list, so a
    // duplicate dropped here makes copied + skipped_duplicate fall short
    // of discovered and a fully-archived card is reported unsafe to
    // format, blaming the user for deselecting files they never touched.
    //
    // Eligibility is read off the rendered cards, like every other
    // selection readout on this page — see importSelectableCardPaths().
    // importGridCards() and not importVisibleCards() to match
    // importCheckedCount(), which walks the same set: checked_count and
    // include_paths are compared to each other by the route, so they must
    // be derived from the same cards or the relation between them stops
    // being a property of the code and becomes a coincidence of which
    // cards the hide-duplicates checkbox happens to be hiding.
    const selectable = new Set(importSelectableCardPaths(importGridCards()));
    const eligibleDeselections = new Set(
      Array.from(state.importDeselected).filter(p => selectable.has(p)));
    body.include_paths = state.importPreviewedPaths.filter(
      p => !eligibleDeselections.has(p));
    // UNIQUE, for the nested-sources reason on importEligibleCount():
    // folder-preview appends per source, so /card and /card/DCIM emit the
    // same file twice and previewed_count would over-count the discovery
    // the job is asked to compare itself against.
    body.previewed_count = new Set(state.importPreviewedPaths).size;
    body.checked_count = importCheckedCount();
  }
}

/** @param {string} name @param {ImportCapacity} volume */
function capacitySummary(name, volume) {
  const needed = name + ' needs ' + formatBytes(volume.required_bytes);
  if (volume.free_bytes === null || volume.shortfall_bytes === null) return needed + ' (free space unknown)';
  return needed + ' (' + formatBytes(volume.free_bytes) + ' free, '
    + (volume.shortfall_bytes ? formatBytes(volume.shortfall_bytes) + ' short' : 'enough space') + ')';
}

/** @param {ImportRequest} body */
function applyCopyDestination(body) {
  const remoteId = importRemoteTargetId();
  if (remoteId) {
    if (!remoteArchiveSelectionReady()) return 'Choose a usable remote target and relative subpath.';
    body.remote_target_id = remoteId;
    body.remote_subpath = normalizeRemoteSubpath(
      /** @type {HTMLInputElement} */ (document.getElementById('remoteSubpath')).value).value;
  } else {
    const destination = (/** @type {HTMLInputElement} */ (document.getElementById('destInput')).value || '').trim();
    if (!destination) return 'Choose a destination folder.';
    body.destination = destination;
  }
  return null;
}

function storageRequest() {
  const start = /** @type {HTMLButtonElement} */ (document.getElementById('btnStart'));
  if (start.disabled || !localProcessingRequest()) return null;
  /** @type {ImportRequest} */
  const body = {
    sources: state.sources,
    recursive: /** @type {HTMLInputElement} */ (document.getElementById('chkRecursive')).checked,
    file_types: selectedFileTypes(),
  };
  if (applyCopyDestination(body)) return null;
  applyPreviewSelection(body);
  return JSON.stringify(body);
}

export async function checkImportSpace() {
  const button = /** @type {HTMLButtonElement} */ (document.getElementById('checkImportSpace'));
  const output = /** @type {HTMLElement} */ (document.getElementById('importSpaceResult'));
  const body = storageRequest();
  if (!body) {
    output.textContent = 'Finish choosing the source, destination and photos before checking space.';
    return;
  }
  button.disabled = true;
  output.textContent = 'Checking this computer and the NAS…';
  try {
    const response = await fetch('/api/import/storage-preview', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body,
    });
    /** @type {ImportStoragePreview} */ const plan = await response.json();
    if (!response.ok) throw new Error(plan.error || 'Could not check space.');
    if (body !== storageRequest()) {
      output.textContent = 'Selection changed. Check space again.';
      return;
    }
    output.textContent = 'Last check for ' + plan.file_count + ' photos before duplicate checks (videos excluded). '
      + formatBytes(plan.source_bytes) + ' originals, ' + formatBytes(plan.derived_bytes) + ' temporary files. '
      + capacitySummary('This computer', plan.staging) + '. ' + capacitySummary('NAS', plan.archive)
      + '. Each check leaves ' + formatBytes(plan.reserved_free_bytes) + ' in reserve.'
      + partsStorageNote(plan.parts);
  } catch (error) {
    output.textContent = error instanceof Error ? error.message : 'Could not check space.';
  } finally {
    button.disabled = false;
  }
}

export async function startImport() {
  showError('');
  addImportTagFromInput();
  const problem = importFormProblem();
  if (problem) {
    showError(problem.message, problem.target);
    updateStartGate();
    return;
  }
  const allowMissingExiftool = !!/** @type {HTMLInputElement} */ (document.getElementById('chkAllowMissingExiftool'))?.checked;
  const copyMode = state.newImagesSnapshotId === null && selectedImportMode() === 'copy';
  /** @type {ImportRequest} */ const body = state.newImagesSnapshotId !== null ? newImagesImportBody() : {
      sources: state.sources,
      recursive: /** @type {HTMLInputElement} */ (document.getElementById('chkRecursive')).checked,
    };
  if (allowMissingExiftool) body.allow_missing_exiftool = true;
  if (state.importTags.length) body.tags = state.importTags.slice();
  const locationChoices = importLocationChoices();
  if (locationChoices.length) body.location_choices = locationChoices;
  if (copyMode) {
    const fileTypes = selectedFileTypes();
    if (Array.isArray(fileTypes) && !fileTypes.length) {
      showError('Choose at least one file extension.');
      return;
    }
    const error = applyCopyDestination(body);
    if (error) { showError(error); return; }
    applyCopyOptions(body, fileTypes);
    applyPreviewSelection(body);
  }

  if (state.afterImportResolved) {
    body.after_import = selectedAfterImport();
  }
  // The chained NAS move is only offered while its row is visible (local
  // archive copy + chained process + eligible target) — a hidden row means
  // a stale checkbox must not send anything.
  body.after_process_move = afterMoveRequest();
  body.local_processing = localProcessingRequest();
  body.defer_nas_transfer = deferNasTransferRequest();
  // Photos that do not fit on this computer are imported in parts.
  if (body.local_processing) body.split_to_fit = true;
  // Freeze the submitted choices, including arrays shared with the form.
  return launchImport(structuredClone(body), copyMode);
}

/** @param {ImportRequest} body @param {boolean} copyMode */
async function launchImport(body, copyMode) {
  state.importStartPending = true;
  updateStartGate();
  const started = Date.now();
  const type = copyMode ? 'import' : 'import-in-place';
  let refused = false;
  jobLink('importJobLink', type);
  try {
    const resp = await fetch(copyMode ? '/api/jobs/import-photos' : '/api/jobs/import-in-place', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    refused = !resp.ok && resp.status < 500 && resp.status !== 408;
    /** @type {{job_id: string; error?: string; split_needs_transfer?: boolean; parts?: ImportParts}} */
    const data = await resp.json();
    if (body.defer_nas_transfer && data.split_needs_transfer && data.parts && await agreeToParts(data.parts)) {
      return launchImport({...body, defer_nas_transfer: false}, copyMode);
    }
    if (!resp.ok) throw new Error(data.error || 'import failed to start');
    if (!data?.job_id) throw new Error('Missing job id.');
    state.activeJobId = data.job_id;
    state.importStartPending = false;
    updateStartGate();
    /** @type {HTMLElement} */ (document.getElementById('progressCard')).style.display = '';
    /** @type {HTMLElement} */ (document.getElementById('resultCard')).style.display = 'none';
    watchJob(data.job_id);
  } catch (e) {
    state.importStartPending = false;
    if (!refused) jobLink('importJobLink', type, state.activeJobId, started);
    const message = e instanceof Error ? e.message : String(e);
    showError((refused ? '' : 'Import status unknown. Check Jobs before trying again. ') + message, /** @type {HTMLButtonElement} */ (document.getElementById('btnStart')));
    updateStartGate();
  }
}

/** @param {string} jobId */
export function watchJob(jobId) {
  jobLink('importJobLink', '', jobId);
  if (state.es) { state.es?.close(); state.es = null; }
  state.es = new EventSource('/api/jobs/' + encodeURIComponent(jobId) + '/stream');
  state.es.addEventListener('progress', (evt) => {
    try { renderProgress(JSON.parse(evt.data)); } catch (e) { /* ignore */ }
  });
  state.es.addEventListener('complete', () => { state.es?.close(); state.es = null; finishJob(jobId); });
  state.es.addEventListener('error', () => {
    // Stream dropped (server restart, network) — fall back to polling the
    // job once rather than pretending progress continues.
    if (state.es) { state.es?.close(); state.es = null; }
    finishJob(jobId);
  });
}

/** @param {ImportProgress} data */
function renderProgress(data) {
  let phaseText =
    (data.phase || '') + (data.current_file ? ' · ' + data.current_file : '');
  if (typeof data.copy_mib_per_second === 'number') {
    phaseText += ' · Average copy rate: ' + data.copy_mib_per_second.toFixed(1) + ' MiB/s';
  }
  // Remote imports report the current batch's network transfer as sub-phase
  // progress. The overall counter beside it counts files that are done
  // (copied, already in the archive, or failed) plus the files of this batch
  // that have crossed the network, so it never runs ahead of the copy.
  if (data.phase_total > 0 && data.phase_label) {
    phaseText += ' · This phase (' + data.phase_label + '): ' +
      (data.phase_current || 0) + ' / ' + data.phase_total;
    if ((data.total || 0) > 0) phaseText += ' · Overall: ' + (data.current || 0) + ' / ' + data.total;
  }
  if (data.import_status) phaseText += ' · ' + data.import_status;
  const estimate = phaseEstimate(data);
  /** @type {HTMLElement} */ (document.getElementById('progressPhase')).textContent = phaseText + (estimate ? ' · ' + estimate : '');
  // Once indexing finishes, working-copy generation becomes the active phase.
  // Drive the visible bar from that phase instead of leaving it pinned at the
  // indexing counter's 100% while thousands of files are still being rendered.
  // Other sub-phases, notably remote transfer batches, are intentionally local
  // to one batch and must not replace the import's overall progress bar.
  const workingCopyPhase =
    data.phase_label === 'Generating working copies' && data.phase_total > 0;
  const visibleCurrent = workingCopyPhase ? (data.phase_current || 0) : (data.current || 0);
  const visibleTotal = workingCopyPhase ? data.phase_total : data.total;
  const pct = visibleTotal ? Math.round(100 * visibleCurrent / visibleTotal) : 0;
  /** @type {HTMLElement} */ (document.getElementById('progressFill')).style.width = pct + '%';
  if (data.folders && Object.keys(data.folders).length) {
    renderFolderTable(/** @type {HTMLElement} */ (document.getElementById('folderProgress')), data.folders);
  }
}

/** @param {string} jobId */
export async function finishJob(jobId) {
  /** @type {ImportJob | null} */ let job = null;
  for (let i = 0; i < 30; i++) {
    try {
      const resp = await fetch('/api/jobs/' + encodeURIComponent(jobId));
      if (!resp.ok) throw new Error('Job status unavailable.');
      job = /** @type {ImportJob} */ (await resp.json());
      if (['queued', 'running', 'pausing', 'paused'].includes(job.status)) i = -1;
      if (['completed', 'failed', 'cancelled', 'expired'].includes(job.status)) break;
    } catch {
      job = null;
      if (i === 0) showError('Import status unavailable. Retrying… You can also open this job in Jobs.');
    }
    await new Promise(r => setTimeout(r, 1000));
  }
  if (!job || !['completed', 'failed', 'cancelled', 'expired'].includes(job.status)) {
    showError('Could not confirm whether the import finished. Open this job before trying again.');
    return;
  }
  showError('');
  // The job is over, so drop the id the gate reads as "Importing…". Nothing
  // else consumes activeJobId once watchJob() has its stream, and leaving it
  // set would keep Start disabled for the rest of the page's life.
  state.activeJobId = null;
  state.importStartPending = false;
  updateStartGate();
  if (!job.result) {
    showError('Import ended but its result could not be loaded — check the Jobs page.');
    return;
  }
  state.lastFinishedImportJob = job;
  renderResult(job.result, job.status);
}

/** @param {ImportJob | null} job */
export async function refreshImportRecoveryOptions(job) {
  const generation = ++state.importRecoveryGeneration;
  if (!job || !canRetryImportDirectToNas(job)) return;
  try {
    const response = await fetch('/api/import/' + encodeURIComponent(job.id) + '/recovery-options', {cache: 'no-store'});
    /** @type {{direct_to_nas_allowed?: boolean}} */ const options = await response.json();
    if (generation !== state.importRecoveryGeneration || state.lastFinishedImportJob !== job) return;
    if (response.ok && options.direct_to_nas_allowed === true) {
      /** @type {HTMLButtonElement} */ (document.getElementById('btnRetryImportDirectToNas')).style.display = '';
      const directHint = /** @type {HTMLElement} */ (document.getElementById('retryImportDirectHint'));
      directHint.textContent = 'Direct to NAS skips the local copy of the originals and keeps the same processing settings.';
      directHint.style.display = '';
    }
  } catch (_error) {
    // Unknown eligibility leaves the direct option hidden; regular recovery
    // remains available and the server revalidates every retry request.
  }
}

export function bindImportRecoveryRefresh() {
  function refresh() {
    if (document.hidden || state.importStartPending || state.activeJobId || !state.lastFinishedImportJob) return;
    /** @type {HTMLButtonElement} */ (document.getElementById('btnRetryImportDirectToNas')).style.display = 'none';
    /** @type {HTMLElement} */ (document.getElementById('retryImportDirectHint')).style.display = 'none';
    refreshImportRecoveryOptions(state.lastFinishedImportJob);
  }
  window.addEventListener('focus', refresh);
  document.addEventListener('visibilitychange', refresh);
}

/** @param {ImportJob | null} job */
export function retryBodyFromFinishedJob(job) {
  const cfg = (job && job.config) || {};
  // Recovery retry always POSTs to /api/jobs/import-photos, which rejects
  // requests without a destination. An in-place import finishes with a
  // non-empty sources list but cfg.destination === null / cfg.mode ===
  // "in_place", so exposing the retry action there would offer a run that
  // cannot start. Gate on the persisted job type/mode the same way the
  // Jobs page does.
  if (!job || job.type !== 'import' || cfg.mode === 'in_place') return null;
  if (!Array.isArray(cfg.sources) || !cfg.sources.length) return null;
  // The server binds the retry's carry list to this parent (below) and
  // — when the parent used a remote target — verifies the current
  // resolution still matches the parent's snapshot. Skip when the
  // parent has no id (defensive; production always has one).
  if (!job.id) return null;
  // Preserve `""` when the parent's config explicitly stored an empty
  // folder_template — that means "copy directly into the archive root",
  // and `||` here would silently redirect the retry to a date-tree the
  // user didn't ask for. Fall back to the default only when the key is
  // truly absent/nullish. Same treatment on the Jobs page.
  const folderTemplate = cfg.folder_template != null
    ? cfg.folder_template : '%Y/%Y-%m-%d';
  // Preserve the parent's duplicate-skip semantics. Forcing skip_duplicates
  // on for every retry means a failed file that happens to match some
  // existing catalog entry — including from an unrelated card — is
  // silently skipped again instead of getting the copy the user asked
  // for; that hits imports the user deliberately configured with
  // duplicate skipping OFF particularly hard. The copy layer treats
  // byte-identical prior successes already sitting at the destination
  // path as adoptable skips regardless of this flag, so preserving the
  // parent value still avoids re-copying files that landed successfully.
  const parentSkipDuplicates = cfg.skip_duplicates ?? true;
  /** @type {ImportRequest} */ const body = {
    sources: cfg.sources.slice(),
    destination: cfg.destination,
    recursive: cfg.recursive !== false,
    folder_template: folderTemplate,
    file_types: cfg.file_types || 'both',
    ...(cfg.include_videos ? {include_videos: true} : {}),
    skip_duplicates: parentSkipDuplicates,
    verify_by_hash: !!cfg.verify_by_hash,
    trust_likely_duplicates: !!cfg.trust_likely_duplicates,
    after_import: cfg.after_import == null ? null : cfg.after_import,
    tags: Array.isArray(cfg.tags) ? cfg.tags.slice() : [], location_from_gps: !!cfg.location_from_gps,
    location_choices: Array.isArray(cfg.location_choices) ? cfg.location_choices.slice() : [],
    allow_missing_exiftool: !!cfg.allow_missing_exiftool,
    parent_import_job_id: job.id,
  };
  // Carry forward the complete original import scope so the after-import
  // process runs on ALL files the user meant to import, not only the
  // ones this retry newly landed. The parent's failed run skipped
  // chaining entirely (its result.ok was false), so those photos are
  // still unprocessed even though they're on disk. On a retry-of-retry
  // the parent's own carry list must persist too, otherwise the second
  // retry would forget everything the first retry inherited from the
  // original attempt.
  const parentCarry = Array.isArray(cfg.carry_photo_ids)
    ? cfg.carry_photo_ids : [];
  // Everything the parent carried (its own carry list plus photos a
  // resume recovered from an interrupted run) stays in scope too.
  const parentImported = /** @type {const} */ (['photo_ids', 'carried_photo_ids', 'recovered_photo_ids'])
    .flatMap((key) => (job.result?.[key] || []));
  /** @type {number[]} */ const carry = [];
  const carrySeen = new Set();
  parentCarry.concat(parentImported).forEach((pid) => {
    if (typeof pid !== 'number' || !Number.isInteger(pid) || pid <= 0) return;
    if (carrySeen.has(pid)) return;
    carrySeen.add(pid);
    carry.push(pid);
  });
  if (carry.length) body.carry_photo_ids = carry;
  // Recover the parent's per-file selection so the retry stays scoped to
  // the same files the user originally chose. Without this the retry
  // would either be rejected by the source-signature drift check (the
  // parent's ``source_snapshots`` are captured pre-filter, so the
  // signatures agree, but the parent's ``include_paths`` is the real
  // ground truth for what should get copied) or — worse — silently
  // re-import the files the user deliberately deselected on the parent
  // run. All three fields travel together (see the server-side
  // ``include_paths, previewed_count and checked_count must be sent
  // together`` gate); sending a subset would 400. A parent that did not
  // persist ``include_paths`` omits it and retries its whole scope.
  if (Array.isArray(cfg.include_paths) && cfg.include_paths.length
      && typeof cfg.previewed_count === 'number'
      && typeof cfg.checked_count === 'number') {
    body.include_paths = cfg.include_paths.slice();
    body.previewed_count = cfg.previewed_count;
    body.checked_count = cfg.checked_count;
  }
  if (cfg.remote_target_id) {
    delete body.destination;
    body.remote_target_id = cfg.remote_target_id;
    body.remote_subpath = cfg.remote_subpath;
  }
  if (cfg.after_process_move && cfg.after_process_move.remote_target_id) {
    body.after_process_move = {
      remote_target_id: cfg.after_process_move.remote_target_id,
    };
  }
  body.local_processing = !!cfg.local_processing;
  body.defer_nas_transfer = !!cfg.defer_nas_transfer;
  return body;
}

/** @param {boolean} [directToNas] */
export async function retryFailedImport(directToNas) {
  if (state.importStartPending || state.activeJobId) return;
  const button = /** @type {HTMLButtonElement} */ (document.getElementById(directToNas ? 'btnRetryImportDirectToNas' : 'btnRetryImport'));
  const otherButton = /** @type {HTMLButtonElement} */ (document.getElementById(directToNas ? 'btnRetryImport' : 'btnRetryImportDirectToNas'));
  const hint = /** @type {HTMLElement} */ (document.getElementById('retryImportHint'));
  let body = retryBodyFromFinishedJob(state.lastFinishedImportJob);
  if (directToNas) body = directNasImportRetryBody(state.lastFinishedImportJob, body);
  if (!body) {
    hint.textContent = 'The original import settings are no longer available. Start a new import from the source card.';
    return;
  }
  const originalLabel = button.textContent;
  ++state.importRecoveryGeneration;
  button.disabled = true;
  otherButton.disabled = true;
  button.textContent = 'Starting retry…';
  hint.textContent = 'Already imported files will be skipped.';
  // Flip the in-flight flag BEFORE the retry request goes out — not after
  // its response arrives. Retry validation synchronously re-enumerates
  // sources and hashes every carried destination file to guard against
  // stealth overwrites, which pushes the fetch to a materially non-trivial
  // wall-clock. If the main Start button remains enabled during that
  // window, a click launches an ordinary import (no ``parent_import_job_id``
  // in its body) that the server-side retry exclusivity gate can't catch,
  // and the two runs race over the same card and destination. Mirror what
  // startImport() does: flag first, updateStartGate(), then fetch;
  // clear the flag on failure so the button re-enables.
  state.importStartPending = true;
  updateStartGate();
  let directAllowed = !directToNas;
  const started = Date.now();
  let uncertain = false;
  try {
    if (directToNas) {
      const optionsResponse = await fetch('/api/import/' + encodeURIComponent(body.parent_import_job_id || '') + '/recovery-options', {cache: 'no-store'});
      /** @type {{direct_to_nas_allowed?: boolean; error?: string}} */ const options = await optionsResponse.json().catch(() => ({}));
      directAllowed = optionsResponse.ok && options.direct_to_nas_allowed === true;
      if (!directAllowed) throw new Error(options.error || 'Direct-to-NAS recovery is no longer available for this import. Continue from Jobs.');
    }
    uncertain = true;
    const resp = await fetch('/api/jobs/import-photos', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    /** @type {{job_id: string; error?: string}} */ const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      uncertain = resp.status >= 500 || resp.status === 408;
      throw new Error(data.error || 'retry failed to start');
    }
    if (!data?.job_id) throw new Error('Missing job id.');
    state.activeJobId = data.job_id;
    /** @type {HTMLElement} */ (document.getElementById('progressCard')).style.display = '';
    /** @type {HTMLElement} */ (document.getElementById('resultCard')).style.display = 'none';
    /** @type {HTMLElement} */ (document.getElementById('progressCard')).scrollIntoView({
      behavior: preferredScrollBehavior(), block: 'center',
    });
    watchJob(data.job_id);
  } catch (e) {
    state.importStartPending = false;
    updateStartGate();
    button.disabled = false;
    otherButton.disabled = false;
    button.textContent = originalLabel;
    if (uncertain) jobLink('importJobLink', 'import', state.activeJobId, started);
    if (directToNas && !directAllowed) {
      button.style.display = 'none';
      /** @type {HTMLElement} */ (document.getElementById('retryImportDirectHint')).style.display = 'none';
    }
    hint.textContent = (uncertain ? 'Retry status unknown. Check Jobs before trying again. ' : '') +
      String(e instanceof Error ? e.message : e);
  }
}
