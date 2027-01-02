// The job card: header controls, meta, retry/resume row, banners, and results.

import { estimatedDuration, estimateRange, phaseEstimate } from './eta.js';
import { state } from './state.js';
import { activeProgress, formatElapsed, isLiveStatus, jobConfig, progressPct } from './format.js';
import {
  canRestartInPlace, hasActiveRetryFor, importResumeHint, importResumeTakeover, importRetryBody,
  importTakeoverNote, inPlaceRestartJobId, isResumableImport,
} from './import-retry.js';
import { renderPartsRecovery } from './import-parts.js';
import { findJob, followUpText, isSystemJob, repeatText } from './lineage.js';
import { renderOutcome } from './outcome.js';
import { renderMoveRoute } from './move-route.js';
import { renderSourceCleanup } from './source-cleanup.js';
import { renderRichStep } from './steps.js';
import { renderRunNext, shownStatus, waitingText } from './turns.js';
import {
  canRetryImportDirectToNas, escapeAttr, escapeHtml, formatDateTime, formatJobType, formatTime,
  importFailedBeforeStart,
} from './shared.js';

/** @param {JobsRow} job */ export function jobCollectionText(job) {
  var cfg = jobConfig(job);
  if (cfg.collection_name) return 'Collection: ' + cfg.collection_name;
  if (cfg.collection_id !== undefined && cfg.collection_id !== null && cfg.collection_id !== '') {
    return 'Collection #' + cfg.collection_id;
  }
  return '';
}

/** @param {JobsRow} job */ function renderJobControls(job) {
  var html = renderRunNext(job);
  if (job.status === 'queued' && job.origin !== 'system' && !job.parent_job_id) {
    html += '<button class="btn-pause" data-job-timing="' + escapeAttr(job.id) + '">When to start</button>';
  }
  if (job.pausable && job.cancellable !== false && job.status === 'running') {
    html += '<button class="btn-pause" data-pause-job="' + escapeAttr(job.id) + '">Pause</button>';
  } else if (job.pausable && job.status === 'pausing') {
    // The pause has been requested but not yet honored: the worker
    // stops at its next safe checkpoint, which can be minutes away
    // (e.g. label embeddings inside the model lock). The status pill
    // still reads "pausing" so the user can see it is underway; this
    // button withdraws the request via the resume endpoint, which
    // accepts pausing as well as paused.
    //
    // BUT: when the pipeline itself parked the job on a dead source
    // (``_handle_source_offline`` in pipeline_job.py publishes
    // ``pause_reason`` before flipping to ``pausing``), cancelling
    // the pause would immediately retry the unreachable volume and
    // burn one of the bounded ``_MAX_SOURCE_OFFLINE_PAUSES`` attempts
    // — repeated clicks can convert a recoverable outage into a
    // failed run. Only offer cancel for user-requested pauses; for
    // safety pauses, leave the disabled ``Pausing…`` button so the
    // banner tells the user to reconnect the source instead.
    var automaticPauseReason = job.progress && job.progress.pause_reason;
    if (automaticPauseReason) {
      html += '<button class="btn-pause" disabled title="This pause was triggered automatically (see the pause banner). Fix the underlying issue, then Resume.">Pausing…</button>';
    } else {
      html += '<button class="btn-pause" data-resume-job="' + escapeAttr(job.id) + '" data-cancel-pause="1" title="Pause is still pending; the job stops at its next safe checkpoint. Click to keep it running instead.">Cancel pause</button>';
    }
  } else if (job.pausable && job.status === 'paused') {
    html += '<button class="btn-pause" data-resume-job="' + escapeAttr(job.id) + '">Resume</button>';
  }
  if (job.cancellable === false) {
    html += '<button class="btn-cancel" disabled title="' + escapeAttr(job.control_unavailable_reason || 'Finishing safely') + '">Finishing…</button>';
  } else if (state.cancellingJobIds[job.id]) {
    html += '<button class="btn-cancel cancelling" disabled>Cancelling…</button>';
  } else {
    html += '<button class="btn-cancel" data-cancel-job="' + escapeHtml(job.id) + '">Cancel</button>';
  }
  return html;
}

/**
 * The card's header row (type, library label, status, a live job's
 * controls) and the banner explaining a control that is unavailable.
 * @param {JobsRow} job @param {{workspaceName?:string}} options @param {boolean} isLive
 */
function renderCardHeader(job, options, isLive) {
  var html = '<div class="job-card-header">';
  html += '<span class="job-detail-title">' + escapeHtml(formatJobType(job.type)) + '</span>';
  if (options.workspaceName) {
    html += '<span class="job-card-workspace">' + escapeHtml(options.workspaceName) + '</span>';
  }
  if (job.coverage_incomplete) {
    html += '<span class="job-detail-status partial">Completed with gaps</span>';
  } else {
    const shown = shownStatus(job);
    const status = shown === 'cancelled' ? 'Canceled' : shown.charAt(0).toUpperCase() + shown.slice(1);
    html += '<span class="job-detail-status ' + escapeAttr(shown) + '">' + escapeHtml(status) + '</span>';
  }
  const controls = isLive ? renderJobControls(job) : '';
  html += job.type === 'audit'
    ? '<div class="job-audit-actions">' + auditLink(job) + controls + '</div>'
    : controls;
  html += '</div>';
  const waiting = isLive ? waitingText(job) : '';
  if (waiting) {
    const prerequisite = job.queue_gate?.after;
    const link = prerequisite ? ' <a href="/jobs?job=' + encodeURIComponent(prerequisite) + '">View prerequisite</a>' : '';
    html += '<div class="job-turn-note">' + escapeHtml(waiting) + link + '</div>';
  }
  if (isLive && (job.control_unavailable_reason || (!job.pausable && job.pause_unavailable_reason))) {
    html += '<div class="job-pause-banner">' + escapeHtml(job.control_unavailable_reason || job.pause_unavailable_reason) + '</div>';
  }
  return html;
}

/**
 * Explain automatic jobs and follow-ups.
 * @param {JobsRow} job
 */
function renderProvenance(job) {
  var parts = [];
  if (job.parent_job_id) {
    var parent = findJob(job.parent_job_id, [state.activeJobs, state.historyJobs]);
    var text = escapeHtml(followUpText(job, parent));
    if (parent) {
      text += ' <button class="btn-link" data-show-job="' + escapeAttr(parent.id) + '">Show</button>';
    }
    parts.push(text);
  } else if (isSystemJob(job)) {
    parts.push('<span class="job-origin-chip">Started by Vireo</span>' +
      (job.reason ? ' ' + escapeHtml(job.reason) : ''));
  }
  var repeats = repeatText(job);
  if (repeats) parts.push(escapeHtml(repeats));
  if (!parts.length) return '';
  return '<div class="job-provenance">' + parts.join(' &middot; ') + '</div>';
}

// A Process run's overall current/total are stage weights, not photos, so its
// overall figure is a percent; every other job counts real items.
/** @param {JobsRow} job */
function overallText(job) {
  var overall = {current: (job.progress && job.progress.current) || 0, total: (job.progress && job.progress.total) || 0};
  if (job.type === 'pipeline' || job.progress?.unit === 'bytes') return progressPct(overall) + '%';
  return overall.current.toLocaleString() + ' / ' + overall.total.toLocaleString();
}

/** @param {JobsRow} job @param {{current:number,total:number,phase:boolean}} info */
function progressCountsText(job, info) {
  return info.phase ? info.current.toLocaleString() + ' / ' + info.total.toLocaleString() : overallText(job);
}

/** @param {JobsRow} job @param {{current:number,total:number,phase:boolean}} progress */
function scanEstimate(job, progress) {
  var eta = job.progress?.scan_eta;
  if (job.status !== 'running' || !eta) return '';
  var duration = estimatedDuration(eta.seconds);
  var phase = escapeHtml(eta.phase);
  var pct = progressPct(progress) + '%';
  if (eta.final_phase) {
    // Once thumbnail generation starts it is the only work left.
    return '<span>' + phase + ' ' + pct + ' · ~' + duration + ' left overall</span>';
  }
  var html = '<span>Scan files ' + overallText(job) + '</span>';
  html += '<span>' + phase + (progress.phase ? ' ' + pct : '') + ' · ~' + duration + ' left</span>';
  if (!eta.overall) {
    return html + (eta.more_roots ? '<span>Overall ETA pending remaining folders</span>' : '');
  }
  var range = estimateRange(eta.overall);
  var basis = eta.history ? 'based on ' + eta.history + (eta.history === 1 ? ' previous scan' : ' previous scans') : 'rough first estimate';
  return html + '<span>Overall ETA ' + range + ' (' + basis + ')</span>';
}

/** @param {JobsRow} job */
function renderProgressMeta(job) {
  if (job.type === 'audit' && !isLiveStatus(job.status)) return '';
  var visibleProgress = activeProgress(job.progress);
  if (!visibleProgress) return '';
  if (job.type === 'audit') visibleProgress.label = job.progress?.phase || 'Current check';
  var estimate = scanEstimate(job, visibleProgress);
  if (estimate) return estimate;
  var html = '';
  if (visibleProgress.phase && job.progress && (job.progress.total || 0) > 0) {
    html += '<span>Overall: ' + overallText(job) + '</span>';
  }
  html += '<span>' + escapeHtml(visibleProgress.label) + ': ' + progressPct(visibleProgress) + '%</span>';
  if (job.status === 'running' && job.progress) {
    var eta = job.progress.job_eta;
    var label = eta?.step && job.progress.phase ? escapeHtml(job.progress.phase) + ' · ' : '';
    var remaining = phaseEstimate(job.progress);
    if (remaining) html += '<span>' + label + remaining + '</span>';
    if (eta?.overall) html += '<span>Rough overall ETA ' + estimateRange(eta.overall) + '</span>';
  }
  return html;
}

/** @param {JobsRow} job @param {boolean} isLive */
function jobElapsed(job, isLive) {
  var elapsed = '';
  if (isLive && job.started_at) {
    elapsed = formatElapsed((Date.now() - new Date(job.started_at).getTime()) / 1000);
  } else if (job.duration != null) {
    elapsed = formatElapsed(job.duration);
  } else if (job.result && job.result.interrupted && !job.result?.last_progress_at) {
    elapsed = 'unknown (no progress recorded before the restart)';
  } else if (job.started_at && job.finished_at) {
    elapsed = formatElapsed((new Date(job.finished_at).getTime() - new Date(job.started_at).getTime()) / 1000);
  }
  return elapsed;
}

/** @param {JobsRow} job @param {{workspaceName?:string, followUp?:boolean}=} options */ export function renderJobCard(job, options) {
  options = options || {};
  // A queued pipeline already has an ID and can be canceled before a slot opens.
  var isLive = isLiveStatus(job.status);
  var elapsed = jobElapsed(job, isLive);
  var html = '<div class="job-card' + (options.followUp ? ' job-card-follow-up' : '') + '">';
  html += renderCardHeader(job, options, isLive);
  html += renderProvenance(job);

  if (isLive) {
    html += '<div class="job-detail-meta">';
    if (job.started_at) html += '<span>' + (job.status === 'queued' ? 'Queued' : 'Started') +
      ': ' + formatTime(new Date(job.started_at)) + '</span>';
    if (elapsed) html += '<span>Elapsed: ' + elapsed + '</span>';
    html += renderProgressMeta(job) + '</div>';
  } else {
    if (job.result?.interrupted) {
      html += '<div class="job-pause-banner">' + escapeHtml(interruptedText(job)) + '</div>';
    }
    html += renderOutcome(job);
    if (job.status === 'failed' || (job.status === 'completed' && job.coverage_incomplete)) {
      html += '<button type="button" class="btn-retry troubleshoot-job" data-troubleshoot="' +
        escapeAttr(job.id) + '">Troubleshoot…</button>';
    }
  }
  var collectionText = jobCollectionText(job);
  if (collectionText) html += '<div class="job-provenance">' + escapeHtml(collectionText) + '</div>';

  html += renderMoveRoute(job);
  html += renderSourceCleanup(job);

  html += renderImportRecovery(job, isLive);
  html += renderPartsRecovery(job);
  if (!isLive && job.recovery) html += renderRecovery(job);

  // Pause reason banner: when classify (or any pipeline stage) parks the
  // job on an outage — a dropped share, a missing volume, a disk that is
  // nearly full — it publishes ``pause_reason`` on job.progress. Without
  // this banner the user only sees a generic "paused" pill and can't tell
  // what to fix before pressing Resume.
  var pauseReason = job.progress && job.progress.pause_reason;
  if (pauseReason && (job.status === 'pausing' || job.status === 'paused')) {
    html += '<div class="job-pause-banner">' + escapeHtml(pauseReason) + '</div>';
  }
  if (isLive && job.pausable && job.type === 'video-proxy') {
    html += '<div class="job-provenance">Pausing stops conversion. Resume starts this clip from the beginning.</div>';
  }
  if (isLive && (job.type === 'folder-health' || job.type === 'library-discovery') &&
      (job.status === 'pausing' || job.status === 'paused')) {
    html += '<div class="job-provenance">Resume repeats the interrupted folder check.</div>';
  }
  if (isLive && job.progress && job.progress.space_warning) {
    html += '<div class="job-pause-banner">' + escapeHtml(job.progress.space_warning) + '</div>';
  }

  // Steps
  var steps = job.steps || job.tree || [];
  if (steps.length > 0) {
    html += '<div class="job-tree">';
    steps.forEach(function(step) {
      html += renderRichStep(step, job);
    });
    html += '</div>';
  } else if (isLive && job.progress) {
    // Fallback for running jobs without steps
    html += '<div class="job-tree"><div style="padding:8px;font-size:13px;color:var(--text-muted);">';
    if (job.progress.phase) html += '<div style="color:var(--accent);font-weight:500;margin-bottom:8px;">' + escapeHtml(job.progress.phase) + '</div>';
    var fallbackProgress = activeProgress(job.progress);
    if (fallbackProgress) {
      var pct = progressPct(fallbackProgress);
      html += '<div class="tree-step-bar" style="width:200px;margin-bottom:4px;"><div class="tree-step-bar-fill" style="width:' + pct + '%"></div></div>';
      html += '<div>' + escapeHtml(fallbackProgress.label) + ': ' + progressCountsText(job, fallbackProgress) + '</div>';
    }
    if (job.progress.current_file) html += '<div style="margin-top:4px;">' + escapeHtml(job.progress.current_file) + '</div>';
    html += '</div></div>';
  }
  if (!isLive) {
    const timing = [];
    if (elapsed) timing.push('Duration ' + elapsed);
    if (job.started_at) timing.push('Started ' + formatDateTime(new Date(job.started_at)));
    if (timing.length) html += '<div class="job-timing">' + escapeHtml(timing.join(' · ')) + '</div>';
  }
  html += '</div>';
  return html;
}

/** @param {JobsRow} job @param {boolean} isLive */
function renderImportRecovery(job, isLive) {
  var html = '';
  if (canRestartInPlace(job)) {
    var restartedJobId = inPlaceRestartJobId(job);
    var restarting = state.inPlaceRestarts[job.id]?.pending;
    html += '<div style="padding:10px 0 2px;font-size:12px;color:var(--text-muted);">';
    if (restartedJobId) {
      html += 'Already restarted. <button class="btn-retry" data-show-job="' +
        escapeAttr(restartedJobId) + '">Show restarted import</button>';
    } else {
      html += '<button class="btn-retry" data-restart-in-place="' + escapeAttr(job.id) + '"' +
        (restarting ? ' disabled aria-disabled="true"' : '') + '>' +
        (restarting ? 'Restarting…' : 'Restart import') + '</button>';
      html += '<span style="margin-left:8px;">Rescans the original selection, ' +
        'reusing unchanged catalog records. Progress starts over.</span>';
    }
    html += '</div>';
  }

  var failedImportCount = Number(job.result?.failed || 0) + (job.result?.videos?.errors?.length || 0);
  var importNotStarted = job.status === 'failed' && importFailedBeforeStart(job.result);
  // Once a later resume or retry took over, the server refuses both
  // Resume and Retry on this row (409), so neither is offered; say where
  // to go instead.
  var resumeTakeover = importResumeTakeover(job, state.historyJobs);
  var resumableImport = isResumableImport(job, state.historyJobs) && !resumeTakeover.by;
  if (!isLive && job.import_resume_pending) {
    html += '<div style="padding:10px 0 2px;font-size:12px;color:var(--text-muted);">Checking recovery options…</div>';
  }
  var recoveryOptions = job.import_recovery_options || {};
  var recoveryBlocksRetry = recoveryOptions.error && (!importNotStarted || !recoveryOptions.retryable);
  if (!isLive && !job.import_resume_pending && recoveryOptions.error) {
    html += '<div style="padding:10px 0 2px;font-size:12px;color:var(--text-muted);">' + escapeHtml(recoveryOptions.error);
    if (recoveryOptions.taken_over_by_job_id) {
      html += ' <button class="btn-retry" data-show-job="' + escapeAttr(recoveryOptions.taken_over_by_job_id) + '">Show that import</button>';
    }
    if (recoveryOptions.retryable) {
      html += ' <button class="btn-retry" data-check-import-recovery="' + escapeAttr(job.id) + '">Check again</button>';
    }
    html += '</div>';
  }
  if (!isLive && !job.import_resume_pending && !recoveryBlocksRetry &&
      (failedImportCount > 0 || importNotStarted || resumableImport || resumeTakeover.by) &&
      importRetryBody(job)) {
    var retryInFlight = hasActiveRetryFor(job.id);
    html += '<div style="padding:10px 0 2px;font-size:12px;color:var(--text-muted);">';
    if (resumeTakeover.by && !retryInFlight) {
      html += '<span>' + escapeHtml(importTakeoverNote(resumeTakeover)) + '</span> ' +
        '<button class="btn-retry" data-show-job="' + escapeAttr(resumeTakeover.by) +
        '" style="margin-left:8px;">Show that import</button>';
    } else if (retryInFlight) {
      // Same failed job, retry already running. A second Start would
      // race the first — same source, same destination, same carry
      // scope — so surface the in-flight status instead of a live
      // button. Re-enables automatically when the retry finishes and
      // ``activeJobs`` no longer contains it.
      html += '<button class="btn-retry" disabled aria-disabled="true" ' +
        'title="A retry for this import is already running">' +
        'Retry in progress…</button>';
      html += '<span style="margin-left:8px;">Retry already launched for this job; wait for it to finish before starting another.</span>';
    } else if (resumableImport) {
      html += '<button class="btn-retry" data-retry-import-job="' +
        escapeAttr(job.id) + '" data-import-resume>Resume import</button>';
      html += '<span style="margin-left:8px;">' + escapeHtml(importResumeHint(job)) + '</span>';
    } else if (importNotStarted) {
      html += '<button class="btn-retry" data-retry-import-job="' +
        escapeAttr(job.id) + '">Retry import</button>';
      var directAllowed = recoveryOptions.direct_to_nas_allowed === true &&
        !job.import_direct_pending && canRetryImportDirectToNas(job, state.historyJobs);
      if (directAllowed) {
        html += '<button class="btn-retry" data-retry-import-job="' +
          escapeAttr(job.id) + '" data-retry-direct-to-nas style="margin-left:8px;">Retry directly to NAS</button>';
      }
      html += '<span style="margin-left:8px;">Fix the error above, then retry with the same selection and settings.</span>';
      if (job.import_direct_pending) {
        html += '<span style="margin-left:8px;">Checking NAS retry option…</span>';
      }
      if (directAllowed) {
        html += '<span style="margin-left:8px;">Direct to NAS skips local temporary storage and processes photos in the archive.</span>';
      }
    } else {
      html += '<button class="btn-retry" data-retry-import-job="' +
        escapeAttr(job.id) + '">Retry ' + failedImportCount + ' failed file' +
        (failedImportCount === 1 ? '' : 's') + '</button>';
      html += '<span style="margin-left:8px;">Same source and destination; successful files are skipped.</span>';
    }
    html += '</div>';
  }

  return html;
}

// Plain-language account of a job the restart cut short: how far it
// got (steps finished, or the last recorded count) and when that was
// last recorded. Never claims more than the checkpoint actually saw.
/** @param {JobsRow} job */ export function interruptedText(job) {
  var parts = ['Interrupted by Vireo restart.'];
  var steps = job.steps || job.tree || [];
  var progress = job.progress || {};
  if (steps.length > 0) {
    var done = steps.filter(function(s) { return s.status === 'completed'; }).length;
    parts.push(done + ' of ' + steps.length + (steps.length === 1 ? ' step' : ' steps') +
      ' finished before the restart.');
  } else if (typeof progress.current === 'number' &&
             (progress.current > 0 || (progress.total || 0) > 0)) {
    // "0 of N" is worth saying: it tells the user nothing was done.
    var got = 'Got through ' + progress.current.toLocaleString();
    if ((progress.total || 0) > 0) got += ' of ' + (progress.total || 0).toLocaleString();
    if (progress.phase) got += ' (' + progress.phase + ')';
    parts.push(got + '.');
  }
  if (progress.current_file) {
    parts.push('Last file: ' + progress.current_file + '.');
  }
  if (job.result?.last_progress_at) {
    parts.push('Last progress was recorded at ' +
      formatDateTime(new Date(job.result?.last_progress_at)) + '.');
  } else {
    parts.push('No progress was recorded before the restart.');
  }
  return parts.join(' ');
}

/** @param {JobsRow} job */
function auditLink(job) {
  const cfg = jobConfig(job);
  const params = new URLSearchParams({job:job.id});
  if (cfg.review) {
    params.set('library_review', cfg.review);
    params.set('collection_id', String(cfg.collection_id));
  }
  const hash = cfg.check && !['all', 'photos', 'outstanding'].includes(cfg.check) ? '#' + encodeURIComponent(cfg.check) : '';
  return '<a class="job-audit-link" href="/audit?' + escapeAttr(params.toString() + hash) + '">' +
    'Open audit results <span aria-hidden="true">→</span></a>';
}

/** @param {JobsRow} job */
function renderRecovery(job) {
  const recovery = job.recovery;
  if (!recovery) return '';
  if (recovery.reason) return '<div class="job-recovery">' + escapeHtml(recovery.reason) + '</div>';
  const child = recovery.child || state.activeJobs.concat(state.historyJobs)
    .find(row => row.parent_job_id === job.id && row.type === job.type)?.id;
  if (child) return '<div class="job-recovery"><button class="btn-retry" data-show-job="' +
    escapeAttr(child) + '">Show later run</button></div>';
  if (!recovery.restart) return '';
  const pending = state.restarting.has(job.id);
  const label = job.status === 'completed' ? 'Run again' : recovery.resume ? 'Resume job' : 'Restart job';
  let note = recovery.resume ? 'Starts a new run and reuses valid results. Counts start over.'
    : 'Starts over with the saved choices and current library settings.';
  if (job.type === 'fetch-labels') note += ' The downloaded list becomes the active species list.';
  if (job.type === 'sharpness') note += ' Group favorites may be flagged.';
  if (job.type === 'catalog-backup') note = 'Creates a new backup of the current catalog.';
  return '<div class="job-recovery"><button class="btn-retry" data-restart-job="' + escapeAttr(job.id) +
    '"' + (pending ? ' disabled' : '') + '>' + (pending ? 'Starting…' : label) + '</button>' +
    '<span>' + escapeHtml(note) + '</span></div>';
}
