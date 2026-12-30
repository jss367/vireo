// Import result presentation and the card-cleanup handoff.
// ES module.

import { refreshImportRecoveryOptions, renderFolderTable, retryBodyFromFinishedJob } from './jobs.js';
import { renderPartsResult } from './parts.js';
import { importFailedBeforeStart } from './shared.js';
import { state } from './state.js';

/** @param {ImportResult} res @param {string} status */
function snapshotImportSummary(res, status) {
  const parts = [
    (res.requested || 0) + ' requested',
    (res.imported || 0) + ' imported',
  ];
  if (res.already_cataloged) {
    parts.push(res.already_cataloged + ' already cataloged');
  }
  if (res.missing) parts.push(res.missing + ' missing');
  if (res.unreadable) parts.push(res.unreadable + ' unreadable');
  if (res.unindexed) parts.push(res.unindexed + ' not indexed');
  if (res.excluded) {
    parts.push(res.excluded + ' left out (' + res.excluded_folders + ' folder' +
      (res.excluded_folders === 1 ? '' : 's') + ')');
  }
  if (status && status !== 'completed') parts.push('job ' + status);
  return parts.join(' · ');
}

/** @param {ImportResult} res @param {string} status */
export function renderResult(res, status) {
  /** @type {HTMLElement} */ (document.getElementById('resultCard')).style.display = '';
  const retryRow = /** @type {HTMLElement} */ (document.getElementById('retryImportRow'));
  const retryButton = /** @type {HTMLButtonElement} */ (document.getElementById('btnRetryImport'));
  const directRetryButton = /** @type {HTMLButtonElement} */ (document.getElementById('btnRetryImportDirectToNas'));
  directRetryButton.textContent = 'Retry directly to NAS';
  directRetryButton.style.display = 'none';
  /** @type {HTMLElement} */ (document.getElementById('retryImportDirectHint')).style.display = 'none';
  ++state.importRecoveryGeneration;
  directRetryButton.disabled = false;
  const retryHint = /** @type {HTMLElement} */ (document.getElementById('retryImportHint'));
  retryRow.style.display = 'none';
  retryHint.textContent = '';
  retryButton.disabled = false;
  // Card-cleanup entry point. Reset it here so an in-place run after a
  // copy run doesn't inherit the previous run's button and source path.
  const freeUpCardBtn = /** @type {HTMLButtonElement} */ (document.getElementById('btnFreeUpCardSpace'));
  freeUpCardBtn.style.display = 'none';
  state.cardCleanupImportSources = [];
  const pill = /** @type {HTMLElement} */ (document.getElementById('safeToFormatPill'));
  const unsafe = /** @type {HTMLElement} */ (document.getElementById('unsafeList'));
  unsafe.innerHTML = '';
  if (res.mode === 'in_place') {
    pill.className = res.ok === false ? 'pill pill-bad' : 'pill pill-ok';
    pill.textContent = res.ok === false
      ? 'Import finished with errors'
      : 'Imported in place';
    const errors = errorsWithoutSidecarFailures(res);
    unsafe.style.display = errors.length ? '' : 'none';
    errors.forEach((msg) => {
      const li = document.createElement('li');
      li.textContent = msg;
      unsafe.appendChild(li);
    });
    if (res.source_snapshot_id != null) {
      /** @type {[string, number | undefined, string[]][]} */ ([
        ['Missing', res.missing, res.missing_paths || []],
        ['Unreadable', res.unreadable, res.unreadable_paths || []],
        ['Not indexed', res.unindexed, res.unindexed_paths || []],
      ]).forEach(([label, count, paths]) => {
        (paths || []).forEach(path => {
          const li = document.createElement('li');
          li.textContent = label + ': ' + path;
          unsafe.appendChild(li);
        });
        if (Number(count || 0) > (paths || []).length) {
          const li = document.createElement('li');
          li.textContent = label + ': ' +
            (Number(count) - paths.length).toLocaleString() +
            ' additional path' +
            (Number(count) - paths.length === 1 ? '' : 's') +
            ' omitted from this summary';
          unsafe.appendChild(li);
        }
      });
      unsafe.style.display = unsafe.children.length ? '' : 'none';
    }
    if (res.source_snapshot_id != null) {
      /** @type {HTMLElement} */ (document.getElementById('resultSummary')).textContent =
        snapshotImportSummary(res, status);
    } else {
      /** @type {HTMLElement} */ (document.getElementById('resultSummary')).textContent =
        (res.indexed || res.discovered || 0) + ' indexed' +
        (res.failed ? ' · ' + res.failed + ' failed' : '') +
        (status && status !== 'completed' ? ' · job ' + status : '');
    }
    /** @type {HTMLElement} */ (document.getElementById('resultFolders')).innerHTML = '';
    renderResultNotes(res);
    return;
  }
  showCopyStatus(res, status, pill, unsafe);
  // Copy imports leave a second copy on the card, so offer the cleanup
  // page here — including (especially) when the card is NOT safe to
  // format, where deleting only the verified subset is the point. The
  // finished job's config carries the card paths the user picked.
  const importedSources = (((state.lastFinishedImportJob || {}).config || {}).sources
    || []).filter(s => typeof s === 'string' && s);
  if (importedSources.length) {
    state.cardCleanupImportSources = importedSources;
    freeUpCardBtn.style.display = '';
  }
  const importNotStarted = status === 'failed' && importFailedBeforeStart(res);
  /** @type {HTMLElement} */ (document.getElementById('resultSummary')).textContent = importNotStarted
    ? 'Import stopped before copying began.'
    : (res.videos ? res.videos.indexed + ' videos verified · ' + res.videos.errors.length + ' video errors · ' : '') +
      res.discovered + ' discovered · ' + res.copied + ' copied · ' +
      res.skipped_duplicate + ' duplicates skipped · ' + res.failed + ' failed' +
      (status && status !== 'completed' ? ' · job ' + status : '');
  for (const warning of res.videos?.warnings || []) {
    const line = document.createElement('li');
    line.textContent = warning;
    unsafe.appendChild(line);
    unsafe.style.display = '';
  }
  renderFolderTable(/** @type {HTMLElement} */ (document.getElementById('resultFolders')), res.folders || {});

  const failedCount = Number(res.failed || 0) + (res.videos?.errors?.length || 0);
  if ((failedCount > 0 || importNotStarted) && retryBodyFromFinishedJob(state.lastFinishedImportJob)) {
    retryRow.style.display = '';
    retryButton.textContent = importNotStarted
      ? 'Retry import'
      : 'Retry ' + failedCount + ' failed file' + (failedCount === 1 ? '' : 's');
    retryHint.textContent = importNotStarted
      ? 'Fix the error above, then retry with the same selection and settings.'
      : 'Uses the same source and destination; successful files are skipped.';
    refreshImportRecoveryOptions(state.lastFinishedImportJob);
  }

  renderResultNotes(res);
}

/** The lines under the result that both import modes share. @param {ImportResult} res */
function renderResultNotes(res) {
  const batch = /** @type {HTMLAnchorElement} */ (document.getElementById('openImportBatch'));
  const warning = /** @type {HTMLElement} */ (document.getElementById('importCollectionError'));
  warning.hidden = res.collection_error == null;
  warning.textContent = warning.hidden ? '' : 'Could not create the import collection. ' +
    res.collection_error + ' Open Browse and filter by destination folder to find the photos.';
  batch.hidden = !res.collection_id;
  if (res.collection_id) batch.href = '/library?collection_id=' + res.collection_id;
  renderChainInfo(res);
  renderTaggingInfo(res);
  renderTiming(res);
  renderModelWarning(res);
  renderWorkingCopyNotice(res);
  renderSidecarFailures(res);
  renderPartsResult(res);
}

/**
 * The result's errors less the sidecar lines ``renderSidecarFailures`` lists.
 * @param {ImportResult} res
 */
function errorsWithoutSidecarFailures(res) {
  const sidecarLines = new Set(res.sidecar_failures || []);
  return (res.errors || []).filter((msg) => !sidecarLines.has(msg));
}

// Photos imported without the keywords in their XMP sidecar. Each line is a
// failure the server words (the job fails on it), but the photo itself was
// imported, so it is listed apart from the errors about the photos.
var SIDECAR_FAILURES_SHOWN = 20;

/** @param {ImportResult} res */
function renderSidecarFailures(res) {
  const box = /** @type {HTMLElement} */ (document.getElementById('sidecarFailureNotice'));
  const list = /** @type {HTMLElement} */ (document.getElementById('sidecarFailures'));
  const failures = res.sidecar_failures || [];
  const n = failures.length;
  /** @type {HTMLElement} */ (document.getElementById('sidecarFailureNoticeText')).textContent = n === 1
    ? '1 photo was imported without the keywords in its XMP sidecar:'
    : n.toLocaleString() + ' photos were imported without the keywords in their XMP sidecars:';
  list.innerHTML = '';
  failures.slice(0, SIDECAR_FAILURES_SHOWN).forEach((msg) => {
    const li = document.createElement('li');
    li.textContent = msg;
    list.appendChild(li);
  });
  if (n > SIDECAR_FAILURES_SHOWN) {
    const li = document.createElement('li');
    li.textContent = 'and ' + (n - SIDECAR_FAILURES_SHOWN).toLocaleString() + ' more';
    list.appendChild(li);
  }
  box.style.display = n ? '' : 'none';
}

// Working copies the import could not make. The server words the notice;
// the import itself succeeded, so this sits beside the result, not in it.
var WORKING_COPY_FAILURES_SHOWN = 20;

/** @param {ImportResult} res */
function renderWorkingCopyNotice(res) {
  const box = /** @type {HTMLElement} */ (document.getElementById('workingCopyNotice'));
  const list = /** @type {HTMLElement} */ (document.getElementById('workingCopyFailures'));
  /** @type {HTMLElement} */ (document.getElementById('workingCopyNoticeText')).textContent =
    res.working_copy_notice || '';
  list.innerHTML = '';
  const failures = res.working_copy_failures || [];
  failures.slice(0, WORKING_COPY_FAILURES_SHOWN).forEach((path) => {
    const li = document.createElement('li');
    li.textContent = path;
    list.appendChild(li);
  });
  if (failures.length > WORKING_COPY_FAILURES_SHOWN) {
    const li = document.createElement('li');
    li.textContent = 'and ' + (failures.length - WORKING_COPY_FAILURES_SHOWN).toLocaleString() + ' more';
    list.appendChild(li);
  }
  list.style.display = failures.length ? '' : 'none';
  box.style.display = res.working_copy_notice ? '' : 'none';
}

// Where the import's time went (finding, copying, cataloging, working
// copies), in the server's words. Empty for a run that never started a phase.
/** @param {ImportResult} res */
function renderTiming(res) {
  /** @type {HTMLElement} */ (document.getElementById('importTiming')).textContent =
    res.timing_notice || '';
}

/** @param {ImportResult} res */
function renderTaggingInfo(res) {
  const el = /** @type {HTMLElement} */ (document.getElementById('taggingInfo'));
  const tagging = res.tagging;
  if (!tagging) {
    el.textContent = '';
    return;
  }
  const parts = [];
  if ((tagging.requested_tags || []).length) {
    parts.push(
      'Tags added to ' + (tagging.tagged_photos || 0) + ' photo' +
      ((tagging.tagged_photos || 0) === 1 ? '' : 's')
    );
  }
  if (tagging.location_requested) {
    const added = tagging.locations_added || 0;
    parts.push('Locations added to ' + added + ' photo' + (added === 1 ? '' : 's'));
    if (tagging.locations_kept) {
      parts.push(tagging.locations_kept + ' already had a location and kept it');
    }
    if (tagging.locations_unchosen) {
      parts.push(tagging.locations_unchosen + ' with GPS were in groups you skipped');
    }
    if (tagging.locations_no_gps) {
      parts.push(tagging.locations_no_gps + ' had no GPS');
    }
    if (tagging.locations_unresolved) {
      parts.push(tagging.locations_unresolved + ' could not be tagged');
    }
  }
  if ((tagging.errors || []).length) {
    parts.push((tagging.errors || []).join(' '));
  }
  if (tagging.skipped) parts.push('Tagging skipped: ' + tagging.skipped);
  el.textContent = parts.join(' · ');
}

/** @param {ImportResult} res */
function renderChainInfo(res) {
  const chain = /** @type {HTMLElement} */ (document.getElementById('chainInfo'));
  const parts = [];
  if (res.process_job_id) {
    parts.push('Processing started as its own job: ' + res.process_job_id);
  } else if (res.after_import_skipped) {
    parts.push('Processing not started: ' + res.after_import_skipped);
  }
  // Set only when the chained process job actually enqueued with a move
  // plan, so this states what WILL happen, not what was merely requested.
  // `note` carries the honest reason when folders were skipped (photos
  // cataloged directly on the archive root have no folder to move).
  if (res.after_process_move_planned) {
    const plan = res.after_process_move_planned;
    const n = (plan.folders || []).length;
    if (n === 0) {
      parts.push(
        'Move to NAS (' + plan.target_name + ') will not run: '
        + (plan.note || 'no folders to move') + '.');
    } else {
      parts.push(
        'Processing will be followed by a move to NAS ('
        + plan.target_name + '): '
        + n + ' folder' + (n === 1 ? '' : 's') + '.');
      if (plan.note) parts.push('Note: ' + plan.note + '.');
    }
  }
  // Pre-block path: processing couldn't start, so the import hook fired
  // the promised NAS move itself. `_chain_after_move` writes its outcome
  // (move_job_ids / after_move_skipped / after_move_note /
  // after_move_errors) onto the import result — surface it here so the
  // user isn't left thinking "processing paused" also means the requested
  // NAS move silently didn't happen.
  const moveIds = res.move_job_ids || [];
  if (moveIds.length) {
    parts.push(
      'Move to NAS: ' + moveIds.length + ' move job'
      + (moveIds.length === 1 ? '' : 's') + ' started.');
    if (res.after_move_note) parts.push('Note: ' + res.after_move_note + '.');
  } else if (res.after_move_skipped) {
    parts.push('Move to NAS skipped: ' + res.after_move_skipped + '.');
  }
  const moveErrors = res.after_move_errors || [];
  if (moveErrors.length) {
    parts.push(
      'Move to NAS: ' + moveErrors.length + ' folder'
      + (moveErrors.length === 1 ? '' : 's')
      + ' failed to start — ' + moveErrors.join('; ') + '.');
  }
  chain.textContent = parts.join(' ');
}

/** @param {ImportResult} res */
function renderModelWarning(res) {
  const warn = /** @type {HTMLElement} */ (document.getElementById('modelWarning'));
  if (res.model_warning) {
    warn.textContent = res.model_warning;
    warn.style.display = '';
  } else {
    warn.style.display = 'none';
  }
}

// Entry point from the card-safety pill. The cleanup flow lives on its own
// page (/card-cleanup); hand it this import's card folder so the user does
// not have to find it again. Multi-source imports send the first folder as
// `source` and the rest as `others`, which that page names in its hint.
export function openCardCleanupPage() {
  const params = new URLSearchParams();
  if (state.cardCleanupImportSources.length) {
    params.set('source', state.cardCleanupImportSources[0] || '');
    state.cardCleanupImportSources.slice(1).forEach((s) => params.append('others', s));
  }
  const qs = params.toString();
  window.location.href = '/card-cleanup' + (qs ? '?' + qs : '');
}

/** @param {ImportResult} res @param {string} status @param {HTMLElement} pill @param {HTMLElement} unsafe */
function showCopyStatus(res, status, pill, unsafe) {
  if (res.videos && !res.videos.errors.length && !res.unsafe_files?.length && !res.cancelled && !res.failed && !res.unverified_duplicates_only) {
    pill.className = 'pill pill-warn';
    pill.textContent = 'Keep the card until you have checked the photo and video copies.';
    unsafe.style.display = 'none';
  } else if (res.safe_to_format) {
    pill.className = 'pill pill-ok';
    pill.textContent = res.nas_transfer_deferred
      ? 'Photos kept locally for review — choose Send to NAS when you are ready'
      : res.parts
      ? 'Card files verified and on the NAS — check for other files before formatting'
      : res.local_processing
      ? 'Card files verified in local temporary storage — see the processing and NAS transfer jobs for archive completion'
      : 'Supported photos and XMP sidecars verified — check for other files before formatting';
    unsafe.style.display = 'none';
  } else if (
    res.unverified_duplicates_only
    && (!status || status === 'completed')
  ) {
    pill.className = 'pill pill-warn';
    pill.textContent = 'Import complete — keep the card until likely duplicates are verified';
    const files = res.unsafe_files || [];
    unsafe.style.display = '';
    if (!files.length) {
      const li = document.createElement('li');
      li.textContent = res.unverified_duplicate +
        ' likely duplicates matched by filename, byte size, and capture time, but were not compared byte-for-byte.';
      unsafe.appendChild(li);
    }
    files.forEach((u) => {
      const item = document.createElement('li');
      item.textContent = u.path + ' — ' + u.reason;
      unsafe.appendChild(item);
    });
  } else {
    pill.className = 'pill pill-bad';
    pill.textContent = 'Do NOT format the card yet';
    const files = res.unsafe_files || [];
    unsafe.style.display = files.length ? '' : 'none';
    files.forEach((u) => {
      const li = document.createElement('li');
      li.textContent = u.path + ' — ' + u.reason;
      unsafe.appendChild(li);
    });
    if (!files.length && res.cancelled) {
      const li = document.createElement('li');
      li.textContent = 'Import was cancelled before every file was verified.';
      unsafe.style.display = '';
      unsafe.appendChild(li);
    }
    if (res.error) {
      const li = document.createElement('li');
      li.textContent = res.error;
      unsafe.style.display = '';
      unsafe.appendChild(li);
    }
  }
}
