// Page initialization, empty states, readiness, and Browse handoff.
// ES module.

import { renderedAction } from './action-markup.js';
import { openGroupReview, openRequestedGroupReviewFromUrl } from './group-session.js';
import { renderResults } from './results.js';
import {
  applyReviewResults, cloneReviewData, loadReviewScopeOptions, renderDegradedBanner,
} from './scope.js';
import { loadingPhotos, reviewReadiness, safeFetch, showToast } from './shared.js';
import { currentReviewResults, requireReviewValue, state } from './state.js';
import { updateSummaryBar } from './summary.js';
import { initPipelineSidebarState, restorePipelineReviewViewState } from './view-controls.js';

// What Review reads from each photo, named with the Process stage that
// produces it so the stage's checkbox can be found on the Process page.
var STAGE_ROWS = {
  predictions: 'Species predictions (Classify)',
  masks: 'Subject masks (Extract Features)',
  embeddings: 'Similarity features (Extract Features)',
  eyes: 'Eye positions (Eye Keypoints)',
};

/**
 * The eye row's value when a count would mislead: the stage is optional and
 * off by default, and it can only measure a photo that already has a mask.
 * @param {ReviewReadiness} readiness @param {number} done @param {number} target
 * @returns {[string, string] | null} the text and its explanation
 */
function eyeRowNote(readiness, done, target) {
  if (readiness.eye_detect_enabled === false) {
    var off = 'Eye Keypoints is an optional Process stage, and it is off.';
    return done > 0 ? [done + ' / ' + target + ' · stage off', off] : ['Off', off];
  }
  if (target > 0 || readiness.eye_detect_enabled == null) return null;
  var needs = 'Eye positions are measured on photos that have a subject mask and a confident species prediction.';
  return [readiness.with_masks > 0 ? 'No photos to measure' : 'Needs subject masks first', needs];
}

/** @param {ReviewReadiness} readiness */
function renderReadinessRows(readiness) {
  var total = readiness.total_photos;
  var eyeDone = readiness.with_eye_keypoint_attempts != null
    ? (readiness.with_eye_keypoint_attempts || 0) : readiness.with_eye_keypoints;
  var eyeTarget = readiness.eye_keypoint_target_photos != null
    ? (readiness.eye_keypoint_target_photos || 0) : total;
  /** @type {[string, number, number, ([string, string] | null)?][]} */ var rows = [
    ['Photos', total, total],
    [STAGE_ROWS.predictions, readiness.with_predictions, readiness.prediction_target_photos || total],
    [STAGE_ROWS.masks, readiness.with_masks, readiness.mask_target_photos || total],
    [STAGE_ROWS.embeddings, readiness.with_embeddings, readiness.embedding_target_photos || total],
    [STAGE_ROWS.eyes, eyeDone, eyeTarget, eyeRowNote(readiness, eyeDone, eyeTarget)],
  ];
  var stages = /** @type {HTMLElement} */ (document.getElementById('readinessStages'));
  stages.replaceChildren();
  rows.forEach(function(r) {
    var n = r[1], count = r[2], note = r[3];
    var name = document.createElement('span');
    name.className = 'stage-name';
    name.textContent = r[0];
    var value = document.createElement('span');
    value.className = 'stage-count ' + (note ? 'stage-missing'
      : (n === count && requireReviewValue(count) > 0) ? 'stage-ok'
      : (requireReviewValue(n) > 0 ? 'stage-partial' : 'stage-missing'));
    value.textContent = note ? note[0] : n + ' / ' + count;
    if (note) value.title = note[1];
    stages.append(name, value);
  });
}

/** @param {ReviewReadiness} readiness */
function missingMasksText(readiness) {
  var target = readiness.mask_target_photos || readiness.total_photos;
  var missing = target - readiness.with_masks;
  var who = target < readiness.total_photos ? ' photos with a detected animal' : (target === 1 ? ' photo' : ' photos');
  var needed = readiness.masks_required
    ? ', and Review needs one on at least ' + readiness.masks_required : '';
  return 'Ranking measures sharpness inside the subject mask of each animal. '
    + missing + ' of ' + target + who + (missing === 1 ? ' has' : ' have') + ' no subject mask yet' + needed
    + '. On the Process page, check Extract Features and start the run.';
}

/** @param {ReviewReadiness | null} readiness */
function renderEmptyState(readiness) {
  var ready = requireReviewValue(readiness);
  var heading = /** @type {HTMLElement} */ (document.getElementById('emptyStateHeading'));
  var body = /** @type {HTMLElement} */ (document.getElementById('emptyStateBody'));
  var actions = /** @type {HTMLElement} */ (document.getElementById('readinessActions'));
  /** @type {HTMLElement} */ (document.getElementById('emptyState')).style.display = '';
  renderReadinessRows(ready);
  const source = document.getElementById('analysisSource');
  if (source) source.textContent = 'All ' + ready.total_photos.toLocaleString() +
    (ready.total_photos === 1 ? ' photo' : ' photos') + ' · independent of Browse filters';

  if (ready.state === 'empty') {
    heading.textContent = 'Get started with Review';
    body.textContent = '';
    reviewReadiness.show(actions, readiness);
    return;
  }

  var pendingNotice = ' Species saved now will be attached to encounters when grouping finishes.';
  if (ready.state === 'insufficient') {
    heading.textContent = 'Review needs subject masks first';
    body.textContent = missingMasksText(ready) + pendingNotice;
    actions.innerHTML = '<a href="/library?tool=process&amp;source=library" class="compute-btn">Open Process</a>';
    return;
  }

  // state === 'computable'
  heading.textContent = 'Ready to compute results';
  var enhancing = ready.enhancing_missing || [];
  if (enhancing.length === 0) {
    body.textContent = 'Every Process stage this page reads has run. '
      + 'Click below to group, score, and triage your photos.';
  } else {
    var labels = enhancing.map(function(k) {
      return ({masks_partial: 'subject masks on every photo (Extract Features)',
               embeddings: 'similarity features (Extract Features)',
               eye_keypoints: 'eye positions (Eye Keypoints)',
               species_predictions: 'species predictions (Classify)'})[k] || k;
    });
    body.textContent = 'You can compute results now. Quality will be lower without: '
      + labels.join(', ') + '. Run those stages on the Process page later to improve it.';
  }
  body.textContent += pendingNotice;
  actions.innerHTML = '<button class="compute-btn"' + renderedAction('click', 'computeReviewNow') + '>'
    + 'Compute results now</button>';
}

export function computeReviewNow() {
  var btn = /** @type {HTMLButtonElement | null} */ (document.querySelector('.readiness-actions .compute-btn'));
  if (btn) { btn.disabled = true; btn.textContent = 'Computing…'; }
  safeFetch('/api/pipeline/regroup-live', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({})
  }).then(function(data) {
    if (!data || !data.encounters) {
      if (btn) { btn.disabled = false; btn.textContent = 'Compute results now'; }
      return;
    }
    // Hide empty state, render results inline
    /** @type {HTMLElement} */ (document.getElementById('emptyState')).style.display = 'none';
    state.resultsCacheInfo = {
      workspace_photo_count: state.reviewReadiness ? state.reviewReadiness.total_photos : data.summary.total_photos,
      cached_photo_count: data.summary.total_photos,
      missing_photo_count: Math.max(
        (state.reviewReadiness ? state.reviewReadiness.total_photos : data.summary.total_photos)
          - data.summary.total_photos,
        0
      ),
      is_partial: false,
      group_fingerprint_status: 'current',
      review_mode: data.review_mode || null
    };
    state.cachedPipelineResults = cloneReviewData(data);
    state.cachedResultsCacheInfo = cloneReviewData(state.resultsCacheInfo);
    // Parity with initPipelineReviewPage's happy path:
    if (state.workspaceOverrides && state.workspaceOverrides.review_min_confidence != null) {
      state.minConfidence = state.workspaceOverrides.review_min_confidence;
      /** @type {HTMLInputElement} */ (document.getElementById('confSlider')).value = String(state.minConfidence);
      /** @type {HTMLElement} */ (document.getElementById('confSliderVal')).textContent = state.minConfidence + '%';
    }
    restorePipelineReviewViewState();
    applyReviewResults(data, state.resultsCacheInfo);
    openRequestedGroupReviewFromUrl();
    loadReviewScopeOptions();
  }).catch(function() {
    // safeFetch toasts the error; re-enable the button so the user can retry.
    if (btn) { btn.disabled = false; btn.textContent = 'Compute results now'; }
  });
}

export function initPipelineReviewPage() {
  initPipelineSidebarState();
  if (isBrowseBurstReviewRequest()) {
    openBrowseBurstReviewFromStorage();
    return;
  }
  loadPipelinePageInit();
}

function loadPipelinePageInit() {
  loadingPhotos.clear();
  void loadingPhotos.load('/api/pipeline/review-preview', 'Photos from your saved review');
  // Readiness counts every photo in the library and takes longer than the
  // saved review, so it loads beside the results and never holds up the
  // photos. Captured so computeReviewNow() can re-render the degraded banner
  // with the current missing-features set after compute completes.
  /** @type {Promise<ReviewReadiness | null>} */
  var readinessRequest = safeFetch('/api/pipeline/page-init?include=readiness', reviewReadiness.readOptions(), { toast: false })
    .then(function(data) {
      state.reviewReadiness = (data && data.review_readiness) || null;
      return state.reviewReadiness;
    });
  // Each branch below reports a failure where it reads the readiness.
  readinessRequest.catch(function() { /* Reported by the branch that reads it. */ });
  safeFetch('/api/pipeline/page-init?include=results', reviewReadiness.readOptions(), { toast: false })
  .then(function(data) {
    loadingPhotos.clear();
    state.pipelineReviewWorkspaceId = data.workspace_id ?? null;
    // Capture overrides regardless of state so computeReviewNow() can apply
    // the same review_min_confidence logic when the user clicks Compute.
    state.workspaceOverrides = (data && data.workspace_overrides) || null;
    if (!('results' in data)) throw new Error('Invalid results response.');
    if (!data.results) {
      // The empty state is the readiness counts, so it waits for them.
      return readinessRequest.then(function(readiness) {
        if (!readiness) throw new Error('Library readiness is unavailable.');
        renderEmptyState(readiness);
      });
    }
    readinessRequest.then(function(readiness) {
      renderDegradedBanner(readiness && readiness.enhancing_missing);
    }).catch(function(error) {
      showToast('Could not check which analysis steps are missing: ' + (error.message || error), 'error');
    });
    // Hide empty state, show results UI
    var empty = /** @type {HTMLElement} */ (document.getElementById('emptyState'));
    if (empty) empty.style.display = 'none';

    state.resultsCacheInfo = data.results_cache_info || null;
    state.cachedPipelineResults = cloneReviewData(data.results);
    state.cachedResultsCacheInfo = cloneReviewData(state.resultsCacheInfo);

    if (data.workspace_overrides && data.workspace_overrides.review_min_confidence != null) {
      state.minConfidence = data.workspace_overrides.review_min_confidence;
      /** @type {HTMLInputElement} */ (document.getElementById('confSlider')).value = String(state.minConfidence);
      /** @type {HTMLElement} */ (document.getElementById('confSliderVal')).textContent = state.minConfidence + '%';
    }

    restorePipelineReviewViewState();
    applyReviewResults(data.results, state.resultsCacheInfo);
    openRequestedGroupReviewFromUrl();
    loadReviewScopeOptions();
  }).catch(function(error) {
    loadingPhotos.clear();
    var empty = /** @type {HTMLElement} */ (document.getElementById('emptyState'));
    if (empty) {
      empty.style.display = '';
      reviewReadiness.show(empty, null, error);
    }
    showToast('Could not load review: ' + (error.message || error), 'error');
  });
}

/* Show a "Review misses (N)" shortcut in the summary bar when the current
 * pipeline run actually recomputed miss flags. Gated on
 * currentReviewResults().miss_computed_at (set by pipeline_job's miss_stage);
 * without the marker we'd surface stale miss flags from a prior run as
 * current-run misses — e.g. when miss_enabled=false or the stage was
 * skipped. The link is scoped to that same timestamp so /misses only
 * shows misses written during this run. */
export function refreshMissesReviewBtn() {
  var btn = /** @type {HTMLAnchorElement} */ (document.getElementById('missesReviewBtn'));
  if (!btn || !state.pipelineResults) return;
  var sinceTs = currentReviewResults().miss_computed_at;
  if (!sinceTs) return;  // miss stage didn't run this pipeline

  fetch('/api/misses?since=' + encodeURIComponent(sinceTs || '')).then(function(r) {
    if (!r.ok) return null;
    return r.json();
  }).then(function(data) {
    if (!data) return;
    var all = (data.no_subject || []).concat(data.clipped || []).concat(data.oof || []);
    var count = all.length;
    if (count === 0) return;  // stays hidden
    /** @type {HTMLElement} */ (document.getElementById('missesReviewCount')).textContent = count;
    btn.href = '/misses?since=' + encodeURIComponent(sinceTs || '');
    btn.style.display = '';
  }).catch(function() { /* no-op */ });
}

function isBrowseBurstReviewRequest() {
  var params = new URLSearchParams(window.location.search || '');
  return params.get('browse_burst') === '1';
}

function browseBurstStoredIds() {
  try {
    var raw = window.sessionStorage.getItem('vireo.browseBurstReviewIds');
    var parsed = raw ? JSON.parse(raw) : [];
    if (!Array.isArray(parsed)) return [];
    /** @type {Record<number,boolean>} */ var seen = {};
    return parsed.map(function(id) { return parseInt(String(id), 10); })
      .filter(function(id) {
        if (!Number.isInteger(id) || seen[id]) return false;
        seen[id] = true;
        return true;
      });
  } catch (e) {
    return [];
  }
}

function renderBrowseBurstReviewShell() {
  const source = document.getElementById('analysisSource');
  if (source) source.textContent = 'Browse selection';
  var empty = /** @type {HTMLElement} */ (document.getElementById('emptyState'));
  if (empty) empty.style.display = 'none';
  var sb = /** @type {HTMLElement} */ (document.getElementById('summaryBar'));
  if (sb) sb.style.display = '';
  var fb = /** @type {HTMLElement} */ (document.getElementById('filterBar'));
  if (fb) fb.style.display = '';
  var ss = /** @type {HTMLElement} */ (document.getElementById('sidebarScoring'));
  if (ss) ss.style.display = 'none';
  var sg = /** @type {HTMLElement} */ (document.getElementById('sidebarGrouping'));
  if (sg) sg.style.display = 'none';
}

// Drop the one-shot Browse→burst handoff (session storage + ?browse_burst=1).
// Only call this once the burst workflow has actually completed (flags
// applied) or we've decided to degrade to normal review — clearing it while
// the modal is still in play makes Esc/× and the /group/state retry path
// non-recoverable.
export function clearBrowseBurstHandoff() {
  try {
    window.sessionStorage.removeItem('vireo.browseBurstReviewIds');
    window.history.replaceState(null, '', '/pipeline/review');
  } catch (e) { /* Storage can be disabled; there is then nothing to clear. */ }
}

// Stale URL, cleared session storage, or a failed handoff should not strand
// the user on an empty page reachable only from Browse. Clear the one-shot
// handoff state and degrade to the standard page-init flow so the route
// stays self-recoverable on reload.
/** @param {string} message */
export function fallbackToNormalPipelineReview(message) {
  clearBrowseBurstHandoff();
  if (message) showToast(message, 'error');
  loadPipelinePageInit();
}

function openBrowseBurstReviewFromStorage() {
  var ids = browseBurstStoredIds();
  if (ids.length < 2) {
    fallbackToNormalPipelineReview('Burst review selection was missing. Showing the latest results in Review.');
    return;
  }

  safeFetch('/api/pipeline/selection-results', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({photo_ids: ids}),
  }).then(function(data) {
    if (!data || !data.photos || data.photos.length < 2 || !data.encounters || data.encounters.length === 0) {
      fallbackToNormalPipelineReview('Could not load the selected photos for burst review. Showing the latest results in Review.');
      return;
    }

    /** @type {{encIdx: number; burstIdx: number; photoId: number} | null} */ var target = null;
    data.encounters.some(function(enc, encIdx) {
      var bursts = Array.isArray(enc.bursts) ? enc.bursts : [];
      return bursts.some(function(burst, burstIdx) {
        var firstIds = burst && (burst.photo_ids || burst);
        if (!firstIds || !firstIds.length) return false;
        target = { encIdx: encIdx, burstIdx: burstIdx, photoId: requireReviewValue(firstIds[0]) };
        return true;
      });
    });
    if (!target) {
      fallbackToNormalPipelineReview('Could not find a burst to review. Showing the latest results in Review.');
      return;
    }

    state.pipelineReviewWorkspaceId = data.workspace_id ?? null;
    state.pipelineResults = data;
    currentReviewResults().source = 'browse-selection';

    state.collapsedEncounters = new Set();
    renderBrowseBurstReviewShell();
    updateSummaryBar(currentReviewResults().summary);
    renderResults();
    // Keep the handoff state (session storage + ?browse_burst=1) in place so
    // closing the modal via Esc/× or hitting the /group/state retry path stays
    // recoverable across a plain reload. clearBrowseBurstHandoff() runs only
    // once the user applies (workflow complete) or we fall back to normal review.
    /** @type {{encIdx: number; burstIdx: number; photoId: number}} */ const selectedTarget = requireReviewValue(target); openGroupReview(selectedTarget.encIdx, selectedTarget.burstIdx, selectedTarget.photoId);
  }).catch(function() {
    fallbackToNormalPipelineReview('Could not open burst review. Showing the latest results in Review.');
  });
}
