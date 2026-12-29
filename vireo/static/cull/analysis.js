// Running and recomputing the analysis: storing results, the request body
// for the current scope, the busy state behind Apply, and the debounced
// reflow and regroup.

import { pipelineToCullData } from './data.js';
import { unappliedPinCount } from './decisions.js';
import {
  cullScopePhotoIds, hasCullFilters, onCullScopeChange, recomputeCulling, renderCullSpeciesOptions,
  syncCullSourceFlags,
} from './favorites.js';
import { renderCulling } from './render.js';
import { historyBusy, reviewReadiness, safeFetch } from './shared.js';
import { state } from './state.js';

/** @param {string} text @param {'running' | 'ready' | 'error' | 'idle' | 'invalid' | 'save-error'} phase */
export function showCullStatus(text, phase) {
  const status = /** @type {HTMLElement} */ (document.getElementById('cullStatus'));
  status.textContent = text;
  status.className = phase === 'save-error' ? 'is-error' : 'is-' + phase;
  const analyze = /** @type {HTMLButtonElement} */ (document.getElementById('cullAnalyze'));
  analyze.disabled = phase === 'running' || phase === 'invalid';
  analyze.textContent = phase === 'error' ? 'Retry analysis' : state.cullData ? 'Analyze again' : 'Analyze for Culling';
  analyze.className = 'btn ' + (phase === 'error' || phase === 'idle' ? 'btn-primary' : 'btn-secondary');
}

/** @param {CullSourceResults} data @param {string=} statusText @param {boolean=} scoped */
export function setPipelineResults(data, statusText, scoped) {
  state.pipelineResults = data;
  if (scoped) syncCullSourceFlags(data);
  else state.cullSourceResults = data;
  renderCullSpeciesOptions();
  rebuildCullDataFromPipeline();
  state.cullDirty = unappliedPinCount() > 0;
  var kept = state.cullData ? (state.cullData.pinned_count || 0) : 0;
  var parts = [statusText || 'Analysis complete'];
  // Say what the recompute did NOT touch, so a preserved decision never
  // looks like the analysis quietly agreed with you.
  if (kept) parts.push(kept + ' pinned decision' + (kept === 1 ? '' : 's') + ' kept');
  showCullStatus(parts.join(' · '), 'ready');
}

/** @param {Record<string, number>} config @param {boolean=} sourceOnly */
export function pipelineBody(config, sourceOnly) {
  /** @type {{config: Record<string, number>, save_cache: boolean, photo_ids?: number[], collection_id?: number}} */
  var body = {config: config, save_cache: false};
  if (!sourceOnly && hasCullFilters()) body.photo_ids = cullScopePhotoIds();
  else if (state.selectedCollectionId != null) body.collection_id = state.selectedCollectionId;
  return body;
}

export function cullOperationPending() {
  return state.cullBusy || state.cullScopeFailed || state.cullAnalysisPending > 0 || state.reflowTimer != null || state.regroupTimer != null
    || !!document.querySelector('#deleteModal.open')
    || historyBusy();
}

export function updateCullApplyButton() {
  const busy = cullOperationPending();
  const pending = state.cullData?.pending_count || 0;
  const apply = /** @type {HTMLButtonElement} */ (document.getElementById('applyBtn'));
  apply.disabled = !!busy || !pending;
  apply.hidden = !pending;
  apply.textContent = 'Save flags (' + pending + ')';
  const status = document.getElementById('cullDecisionStatus');
  const data = state.cullData;
  if (status && data) {
    const suggestions = (data.proposed_picks || 0) + (data.proposed_rejects || 0);
    if (state.cullAnalysisPending || state.regroupTimer != null || state.reflowTimer != null) {
      status.textContent = 'Updating the review…';
    } else if (state.cullScopeFailed) {
      status.textContent = 'Review paused. Check your selection and retry analysis.';
    } else if (pending) {
      status.textContent = pending + (pending === 1 ? ' unsaved choice' : ' unsaved choices') +
        ' across this selection. Saving updates flags only. No files will be deleted.';
    } else if (suggestions && state.cullView !== 'review') {
      status.textContent = 'Accept suggestions individually or together, then save flags. No files will be deleted.';
    } else if (data.total_photos && data.total_photos === data.suggested_reviews && !data.confirmed_count) {
      status.textContent = 'No suggestions for this selection. Choose favorites or reject photos below.';
    } else if (state.cullView === 'review' && data.suggested_reviews) {
      status.textContent = 'Choose Keep or Reject, or leave these photos undecided.';
    } else {
      status.textContent = 'No unsaved choices in this selection.';
    }
  }
  document.querySelectorAll('#cullSummary button').forEach(function(el) {
    /** @type {HTMLButtonElement} */ (el).disabled = !!busy;
  });
  /** @type {HTMLElement} */ (document.getElementById('cullContent')).inert = !!busy;
  var editing = state.cullBusy || historyBusy() ||
    !!document.querySelector('#deleteModal.open');
  document.querySelectorAll('.cull-filters input, .cull-filters button, #cullCollection').forEach(function(el) { /** @type {HTMLInputElement} */ (el).disabled = !!editing; });
}


export function doReflow() {
  if (state.reflowTimer != null) clearTimeout(state.reflowTimer);
  state.reflowTimer = null;
  if (!state.pipelineResults) return runCulling();
  // Reflow also groups photos, so send both sets of current slider values.
  return recomputeCulling('/api/pipeline/reflow');
}

export function doRegroupLive() {
  if (state.regroupTimer != null) clearTimeout(state.regroupTimer);
  state.regroupTimer = null;
  return recomputeCulling('/api/pipeline/regroup-live');
}

export function toggleCullSettings() {
  var panel = /** @type {HTMLElement} */ (document.getElementById('cullSettings'));
  panel.style.display = panel.style.display === 'none' ? '' : 'none';
  document.getElementById('cullSettingsBtn')?.setAttribute('aria-expanded', String(panel.style.display !== 'none'));
}

export async function runCulling() {
  return recomputeCulling('/api/pipeline/regroup-live', 'Analysis complete', !state.cullSourceResults);
}

/** @param {Promise<void>} defaultsReady */
export async function loadCullingResults(defaultsReady) {
  const seq = state.cullAnalysisSeq;
  const host = /** @type {HTMLElement} */ (document.getElementById('cullContent'));
  try {
    // A fixed review runs its own analysis. Skip the library-wide cache entirely.
    if (state.selectedCollectionId != null) {
      await defaultsReady;
      if (seq === state.cullAnalysisSeq) return runCulling();
      return;
    }
    var data = await safeFetch('/api/pipeline/cull-results', reviewReadiness.readOptions(), { toast: false });
    // A scoped recompute reads the sliders, including library defaults.
    await defaultsReady;
    if (seq !== state.cullAnalysisSeq && (state.pipelineResults || state.cullAnalysisPending || state.cullSourceResults)) return;
    if (state.selectedCollectionId != null) return runCulling();
    if (data && data.results) {
      setPipelineResults(data.results);
      if (hasCullFilters()) onCullScopeChange();
    } else {
      if (!data || !('results' in data)) throw new Error('Invalid results response.');
      const readiness = await reviewReadiness.missing();
      if (seq === state.cullAnalysisSeq) {
        showCullStatus('', 'idle');
        reviewReadiness.show(host, readiness);
      }
    }
  } catch (error) {
    if (seq === state.cullAnalysisSeq) {
      showCullStatus('', 'idle');
      reviewReadiness.show(host, null, error);
    }
  }
}

export function rebuildCullDataFromPipeline() {
  state.cullData = pipelineToCullData(state.pipelineResults);
  renderCulling();
}
