// A job's step tree: progress, throughput and ETA, errors, and file leaves.

import { LEAF_MAX, stepView } from './state.js';
import { formatElapsed, statusIcon, toggleIcon } from './format.js';
import { escapeAttr, escapeHtml } from './shared.js';

/** @param {JobsProgress} progress @returns {string[]} */
function classificationRegionParts(progress) {
  if (progress.inference_regions == null) return [];
  var parts = [progress.inference_regions.toLocaleString() + ' regions processed'];
  if (progress.estimated_remaining_regions) {
    parts.push('~' + progress.estimated_remaining_regions.toLocaleString() + ' regions left');
  }
  return parts;
}

// Seconds a running step has spent working: wall clock since it started,
// less the time the job has spent paused since then. Without the pauses
// taken out, a step resumed after an hour's pause divides its files by that
// hour too, and its rate and ETA read as if every file took far longer.
/** @param {JobsRow} job @param {JobsStep} step @returns {number} */
function activeStepSeconds(job, step) {
  var wallSecs = (Date.now() - new Date(String(step.started_at)).getTime()) / 1000;
  var pausedSecs = (Number(job.paused_seconds) || 0) -
    (Number(step.paused_seconds_at_start) || 0);
  return wallSecs - Math.max(0, pausedSecs);
}

// A running step's rate and ETA from its count and active time, or '' while
// there is no time to divide by. A paused job shows "Paused": its count is
// not moving, so a rate would only fall for as long as the pause lasts.
/** @param {JobsRow} job @param {JobsStep} step @returns {string} */
function stepRateLine(job, step) {
  if (job.status === 'paused' || job.status === 'pausing') return 'Paused';
  // The scan step spans metadata, indexing and working copies. Only
  // the worker knows which interval produced the current count.
  if (job.type === 'import-in-place' || job.type === 'audit') return '';
  var scan = job.type === 'scan' || job.type === 'metadata-repair';
  var progress = step.progress || {};
  var current = progress.current || 0;
  var total = progress.total || 0;
  var stepSecs = activeStepSeconds(job, step);
  if (!scan && !(stepSecs > 0)) return '';
  var perSec = scan ? job.progress?.rate || 0 : current / stepSecs;
  if (!perSec || (scan && job.status !== 'running')) return '';
  var perMin = perSec * 60;
  var line = perMin >= 1
    ? '~' + Math.round(perMin) + '/min'
    : '~' + (1 / perSec).toFixed(1) + 's each';
  // The scan card already shows both estimates.
  if (!scan && total > current && !(step.id && job.progress?.job_eta?.step === step.id)) {
    line += ' &middot; ETA ' + formatElapsed((total - current) / perSec);
  }
  return line;
}

// Import's visible counter advances while a batch is prepared, before its
// transfer and restricted catalog scan finish, so current / elapsed is badly
// skewed by fast duplicate checks and queued files. Use the backend's own
// estimate, and name the phase it describes: once every original has
// landed, the job generates working copies and publishes that pass's
// estimate as eta_phase "working_copies". The copy phase's finished
// "0s remaining" must never read as the import finishing while thousands
// of working copies are still pending.
/** @param {JobsProgress} progress @returns {string} */
function importEtaStatusLine(progress) {
  var workingCopies = progress.eta_phase === 'working_copies';
  var etaSeconds = Number(progress.eta_seconds);
  var etaRate = Number(progress.eta_rate_per_min);
  if (progress.eta_state !== 'ready' || !isFinite(etaSeconds)) {
    return workingCopies
      ? 'Estimating after the first working copies…'
      : 'Estimating after the first transfer batch…';
  }
  if (etaSeconds <= 0) {
    return workingCopies
      ? 'Working copies complete &middot; finishing import…'
      : 'Copy batches complete &middot; finishing import…';
  }
  var line;
  if (isFinite(etaRate) && etaRate > 0) {
    line = '~' + Math.round(etaRate) + '/min ' +
      (workingCopies ? 'working copies' : 'from completed batches');
  } else {
    line = workingCopies
      ? 'Based on completed working copies'
      : 'Based on completed batches';
  }
  return line + ' &middot; ETA ' + formatElapsed(etaSeconds);
}

/** @param {JobsStep} step */
function stepProgressHtml(step) {
  var html = '';
  if (step.progress && (step.progress.current || 0) > 0) {
    if ((step.progress.total || 0) > 0) {
      var pct = Math.round(((step.progress.current || 0) / (step.progress.total || 1)) * 100);
      html += '<span class="tree-step-progress-text">This phase: ' + (step.progress.current || 0).toLocaleString() + ' / ' + (step.progress.total || 0).toLocaleString() + '</span>';
      html += '<div class="tree-step-bar"><div class="tree-step-bar-fill" style="width:' + pct + '%"></div></div>';
      html += '<span class="tree-step-progress-text">' + pct + '%</span>';
    } else {
      html += '<span class="tree-step-progress-text">This phase: ' + (step.progress.current || 0).toLocaleString() + ' / ?</span>';
      html += '<div class="tree-step-bar"><div class="tree-step-bar-fill indeterminate"></div></div>';
    }
  }
  return html;
}

/** @param {JobsRow} job */
function hasImportSubphase(job) {
  // Import-in-place publishes explicit discovery and metadata sub-phases.
  // Its overall file counter intentionally pauses during those phases, so
  // extrapolating current / whole-step elapsed produces a fake ETA that
  // grows while useful work is happening. The phase counter in the card
  // header is the truthful progress signal until file processing resumes.
  return job.type === 'import-in-place' &&
    job.progress && typeof job.progress.phase_current === 'number' &&
    (job.progress.phase_total || 0) > 0;
}

// Earlier runs kept every failed ID but only a sample of the exceptions.
// Keep the example tied to its own photo, even when several causes occurred.
/** @param {JobsStageResult | null | undefined} result @returns {JobsPhotoIssue[]} */
function savedMaskFailures(result) {
  if (!Array.isArray(result?.failures) || !result.failures.length) return [];
  const example = Object.values(result.outcomes?.samples || {}).flat().find(sample => sample?.error);
  return [{
    count: result.failures.length,
    message: example ? 'Example from photo ' + example.photo_id + ' — ' + example.error :
      'Vireo could not extract features for these photos.',
    photo_ids: result.failures.slice(0, 100).map(item => item.photo_id),
    filenames: [],
  }];
}

/** @param {JobsPhotoIssue} issue */
function photoIssueHtml(issue) {
  const ids = issue.photo_ids.filter(id => Number.isSafeInteger(id) && id > 0);
  const count = issue.count.toLocaleString() + (issue.count === 1 ? ' photo' : ' photos');
  let html = '<div class="tree-photo-issue"><strong>' + count + '</strong> ' + escapeHtml(issue.message);
  if (issue.filenames.length) {
    html += '<div class="tree-issue-files">' + escapeHtml(issue.filenames.join(', '));
    if (issue.count > issue.filenames.length) {
      html += ' and ' + (issue.count - issue.filenames.length).toLocaleString() + ' more';
    }
    html += '</div>';
  }
  if (ids.length) {
    const rule = {field:'photo_ids', op:'in', value:ids};
    const filters = encodeURIComponent(JSON.stringify({root:{mode:'all', rules:[rule]}}));
    const label = ids.length < issue.count ? 'View first ' + ids.length + ' photos' : 'View ' + count;
    html += '<a href="/library?filters=' + escapeAttr(filters) + '">' + label + ' in Library</a>';
  }
  return html + '</div>';
}

/** @param {JobsStep} step @param {JobsRow} job */
function stepIssuesHtml(step, job) {
  let html = '';
  const stageResult = job.result?.stages?.[step.id];
  const issues = step.photo_issues || (step.id === 'extract_masks' ? savedMaskFailures(stageResult) : []);
  const error = step.error;
  if (error && !issues.some(issue => error.includes(issue.message))) {
    var detailClass = step.status === 'completed' ? ' warning' : '';
    html += '<div class="tree-step-error' + detailClass + '">' + escapeHtml(error) + '</div>';
  }

  for (const issue of issues) html += photoIssueHtml(issue);
  var repairPhotos = stageResult && stageResult.failed_photos;
  if (repairPhotos && repairPhotos.length > 0) {
    html += '<div class="tree-repair-list">';
    repairPhotos.forEach(function(photo) {
      var label = photo.filename || ('Photo ' + photo.id);
      html += '<div class="tree-repair-item"><b>' + escapeHtml(label) + '</b>' +
        (photo.reason ? ': ' + escapeHtml(photo.reason) : '') + '</div>';
    });
    if (stageResult?.failed_photos_truncated) {
      html += '<div class="tree-repair-item">And ' +
        stageResult?.failed_photos_truncated.toLocaleString() +
        ' more. Missing thumbnails remain available for later repair.</div>';
    }
    html += '</div>';
  }

  return html;
}

/** @param {JobsStep} step @param {JobsRow} job */ export function renderRichStep(step, job) {
  var isRunning = step.status === 'running';
  var warningCount = step.error_count || (step.error ? 1 : 0);
  const view = stepView(job.id, step.id);
  const defaultExpanded = isRunning || step.status === 'failed' || (step.status === 'completed' && warningCount > 0);
  const isExpanded = view.collapsed === undefined ? defaultExpanded : !view.collapsed;
  // Import-in-place reuses one scan step across every source. Clear the
  // prior source's filenames as soon as the backend advances that source
  // index, even if the step is currently collapsed.
  if (job.type === 'import-in-place' &&
      typeof step.source_index === 'number' &&
      view.sourceIndex !== step.source_index) {
    view.leaves = [];
    view.sourceIndex = step.source_index;
  }

  var html = '<div class="tree-step" data-step-id="' + escapeHtml(step.id) + '">';
  html += '<div class="tree-step-header" data-toggle-step="' + escapeAttr(step.id) +
    '" data-step-job="' + escapeAttr(job.id) + '" aria-expanded="' + isExpanded + '">';
  html += toggleIcon(isExpanded);
  html += statusIcon(step.status, warningCount);
  html += '<span class="tree-step-label' + (step.status === 'pending' ? ' pending' : '') + '">' + escapeHtml(step.label) + '</span>';

  if (step.status !== 'completed' || !step.summary) html += stepProgressHtml(step);

  // 7: Summary for terminal steps. The backend writes explanatory
  // summaries on completed, cancelled ("Cancelled (animal found in N
  // photos so far)"), and some failed steps (e.g. scan) — show them all.
  var isTerminal = step.status === 'completed' || step.status === 'cancelled' || step.status === 'failed';
  if (isTerminal && step.summary) {
    html += '<span class="tree-step-summary">(' + escapeHtml(step.summary) + ')</span>';
  }

  // 6: Duration — live timer for running, final for completed
  if (isRunning && step.started_at) {
    var stepElapsed = (Date.now() - new Date(step.started_at).getTime()) / 1000;
    html += '<span class="tree-step-duration">' + formatElapsed(stepElapsed) + '</span>';
  } else if (step.duration != null) {
    html += '<span class="tree-step-duration">' + formatElapsed(step.duration) + '</span>';
  }

  // 5: Error count (per-step, not global job.errors)
  var ec = step.error_count || 0;
  if (step.error) ec = Math.max(ec, 1);
  if (ec > 0) {
    var issueLabel = step.status === 'completed' ? 'warning' : 'error';
    var issueClass = step.status === 'completed' ? ' warning' : '';
    html += '<span class="tree-step-errors' + issueClass + '">' + ec + ' ' + issueLabel + (ec > 1 ? 's' : '') + '</span>';
  }

  html += '</div>'; // end header

  if (step.nas_verification) {
    html += '<div class="tree-step-summary">' + escapeHtml(step.nas_verification.message) + '</div>';
  }

  // Expanded content
  if (isExpanded) {
    // Which label space this classify step compares photos against. The
    // header names the model; the same model against a regional species
    // list and against Tree of Life are different classifiers as far as
    // the results go, so the list has to be named too.
    if (step.label_source) {
      html += '<div class="tree-step-label-source">' + escapeHtml(step.label_source) + '</div>';
    }

    if (isRunning && step.progress?.import_status) {
      html += '<div class="tree-step-summary">' + escapeHtml(step.progress.import_status) + '</div>';
    }

    var importInPlacePhaseActive = hasImportSubphase(job);
    // 8: Throughput + ETA for running steps
    if (isRunning && step.progress && (job.progress?.scan_eta || (step.progress.current || 0) > 0) &&
        step.started_at && !importInPlacePhaseActive && step.progress.unit !== 'labels') {
      if (job.type === 'import') {
        html += '<div class="tree-step-throughput">' +
          importEtaStatusLine(step.progress) + '</div>';
      } else if (step.progress.eta_kind === 'classification') {
        // Classification can walk cached photos far faster than it can
        // decode and infer uncached ones. Use the backend's model-work ETA;
        // current / elapsed would turn a cache-heavy prefix into a wildly
        // optimistic prediction for the uncached tail.
        var classifyParts = classificationRegionParts(step.progress);
        var cacheHits = Number(step.progress.cache_hits) || 0;
        var classified = Number(step.progress.classified) || 0;
        if (cacheHits > 0) {
          classifyParts.push(cacheHits.toLocaleString() + ' cached');
        }
        if (classified > 0) {
          classifyParts.push(
            classified.toLocaleString() + ' newly classified'
          );
        }
        var classifyEtaState = step.progress.eta_state;
        var classifyEtaSeconds = Number(step.progress.eta_seconds);
        var classifyRate = Number(step.progress.eta_rate_per_min);
        if (
          classifyEtaState === 'ready'
          && isFinite(classifyEtaSeconds)
          && isFinite(classifyRate)
          && classifyRate > 0
        ) {
          classifyParts.push('~' + Math.round(classifyRate) + '/min uncached');
          if (classifyEtaSeconds > 0) {
            classifyParts.push('ETA ' + formatElapsed(classifyEtaSeconds));
          } else {
            classifyParts.push('finishing…');
          }
        } else if (classifyEtaState === 'finishing') {
          classifyParts.push('finishing…');
        } else {
          classifyParts.push('Estimating after the first uncached batch…');
        }
        html += '<div class="tree-step-throughput">' +
          classifyParts.join(' &middot; ') + '</div>';
      } else {
        var rateLine = stepRateLine(job, step);
        if (rateLine) html += '<div class="tree-step-throughput">' + rateLine + '</div>';
      }
    }

    // 4: Current file (step-level preferred, fall back to job-level)
    var currentFile = step.current_file || (isRunning && job.progress && job.progress.current_file ? job.progress.current_file : '');
    if (isRunning && currentFile) {
      html += '<div class="tree-step-current-file">' + escapeHtml(currentFile) + '</div>';
    }

    html += stepIssuesHtml(step, job);

    // Leaf buffer (files processed). Hide stale filenames while an in-place
    // import is in a non-file sub-phase; the current status line above then
    // stands alone instead of looking like it applies to the previous
    // source's leaves.
    if (isRunning && !importInPlacePhaseActive) {
      const leaves = view.leaves;
      if (step.current_file && !leaves.includes(step.current_file)) {
        leaves.push(step.current_file);
        if (leaves.length > LEAF_MAX) leaves.shift();
      }
      if (leaves.length > 0) {
        html += '<div class="tree-leaves">';
        leaves.forEach(function(name) {
          var cls = name === step.current_file ? ' current' : '';
          html += '<div class="tree-leaf' + cls + '">' + escapeHtml(name) + '</div>';
        });
        html += '</div>';
      }
    }
  }

  html += '</div>'; // end tree-step
  return html;
}
