// The scoring and grouping sliders: reading them into request configs,
// defaults and resets, saving grouping defaults, and the debounced
// recompute on change.

import { doReflow, doRegroupLive, updateCullApplyButton } from './analysis.js';
import { safeFetch, showToast, VireoPipelineConfig } from './shared.js';
import { state } from './state.js';

/** @param {string} id */
function sliderVal(id) {
  var el = /** @type {HTMLInputElement | null} */ (document.getElementById(id));
  return el ? parseFloat(el.value) : 0;
}

/** @param {HTMLInputElement} slider */
function updateSliderDisplay(slider) {
  var id = slider.id;
  var valEl = document.getElementById('val' + id.substring(2));
  if (!valEl) return;
  var INT_SLIDERS = [
    'slBurstKeep','slEncKeep',
    'slBurstTime',
    'slTauEnc','slHardCutTime',
    'slMergeMaxGap','slMergeTau',
  ];
  valEl.textContent = INT_SLIDERS.indexOf(id) >= 0
    ? slider.value
    : (Number(slider.value) / 100).toFixed(2);
}

export function getScoringConfig() {
  return {
    reject_crop_complete: sliderVal('slRejectCrop') / 100,
    reject_clip_high: sliderVal('slRejectClip') / 100,
    reject_composite: sliderVal('slRejectComposite') / 100,
    burst_lambda: sliderVal('slBurstLambda') / 100,
    burst_max_keep: Math.round(sliderVal('slBurstKeep')),
    encounter_lambda: sliderVal('slEncLambda') / 100,
    encounter_max_keep: Math.round(sliderVal('slEncKeep')),
  };
}

export function getGroupingConfig() {
  /** @param {string} id */
  function pct(id) { return parseFloat(/** @type {HTMLInputElement} */ (document.getElementById(id)).value) / 100.0; }
  /** @param {string} id */
  function num(id) { return parseFloat(/** @type {HTMLInputElement} */ (document.getElementById(id)).value); }
  return {
    w_time: pct('slWTime'),
    w_subj: pct('slWSubj'),
    w_global: pct('slWGlobal'),
    w_species: pct('slWSpecies'),
    w_meta: pct('slWMeta'),
    tau_enc: num('slTauEnc'),
    hard_cut_time: num('slHardCutTime'),
    hard_cut_score: pct('slEncCut'),
    soft_cut_score: pct('slSoftCut'),
    merge_score: pct('slEncMerge'),
    merge_max_gap: num('slMergeMaxGap'),
    merge_tau: num('slMergeTau'),
    burst_time_gap: num('slBurstTime'),
    burst_embedding_threshold: VireoPipelineConfig.embeddingDistancePercentToThreshold(
      sliderVal('slBurstEmb')
    ),
  };
}

export function applyScoringDefaults() {
  /** @type {HTMLInputElement} */ (document.getElementById('slRejectCrop')).value = String(state.scoringDefaults.reject_crop_complete);
  /** @type {HTMLInputElement} */ (document.getElementById('slRejectFocus')).value = String(state.scoringDefaults.reject_focus);
  /** @type {HTMLInputElement} */ (document.getElementById('slRejectClip')).value = String(state.scoringDefaults.reject_clip_high);
  /** @type {HTMLInputElement} */ (document.getElementById('slRejectComposite')).value = String(state.scoringDefaults.reject_composite);
  /** @type {HTMLInputElement} */ (document.getElementById('slBurstLambda')).value = String(state.scoringDefaults.burst_lambda);
  /** @type {HTMLInputElement} */ (document.getElementById('slBurstKeep')).value = String(state.scoringDefaults.burst_max_keep);
  /** @type {HTMLInputElement} */ (document.getElementById('slEncLambda')).value = String(state.scoringDefaults.encounter_lambda);
  /** @type {HTMLInputElement} */ (document.getElementById('slEncKeep')).value = String(state.scoringDefaults.encounter_max_keep);
  /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('#cullSettings input[type="range"]')).forEach(updateSliderDisplay);
}

export function applyGroupingDefaults() {
  /** @param {string} id @param {number | undefined} v */
  function setVal(id, v) { var el = /** @type {HTMLInputElement | null} */ (document.getElementById(id)); if (el) el.value = String(v); }
  setVal('slWTime', state.groupingDefaults.w_time);
  setVal('slWSubj', state.groupingDefaults.w_subj);
  setVal('slWGlobal', state.groupingDefaults.w_global);
  setVal('slWSpecies', state.groupingDefaults.w_species);
  setVal('slWMeta', state.groupingDefaults.w_meta);
  setVal('slTauEnc', state.groupingDefaults.tau_enc);
  setVal('slHardCutTime', state.groupingDefaults.hard_cut_time);
  setVal('slEncCut', state.groupingDefaults.hard_cut_score);
  setVal('slSoftCut', state.groupingDefaults.soft_cut_score);
  setVal('slEncMerge', state.groupingDefaults.merge_score);
  setVal('slMergeMaxGap', state.groupingDefaults.merge_max_gap);
  setVal('slMergeTau', state.groupingDefaults.merge_tau);
  setVal('slBurstTime', state.groupingDefaults.burst_time_gap);
  setVal('slBurstEmb', state.groupingDefaults.burst_embedding_distance);
  /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('#cullSettings input[type="range"]')).forEach(updateSliderDisplay);
}

export function resetScoringDefaults() {
  applyScoringDefaults();
  doReflow();
}

export function resetGroupingDefaults() {
  applyGroupingDefaults();
  doRegroupLive();
}

export function saveGroupingDefaults() {
  safeFetch('/api/pipeline/save-grouping-defaults', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({pipeline: getGroupingConfig()}),
  })
  .then(function() { showToast('Saved as defaults', 'success'); })
  .catch(function() {});
}

/** @param {HTMLInputElement} slider */
export function onScoringChange(slider) {
  updateSliderDisplay(slider);
  if (state.reflowTimer != null) clearTimeout(state.reflowTimer);
  var indicator = /** @type {HTMLElement} */ (document.getElementById('reflowIndicator'));
  if (indicator) { indicator.style.display = 'block'; indicator.textContent = 'Recomputing...'; }
  state.reflowTimer = setTimeout(doReflow, 250);
  updateCullApplyButton();
}

/** @param {HTMLInputElement} slider */
export function onGroupingChange(slider) {
  updateSliderDisplay(slider);
  if (state.regroupTimer != null) clearTimeout(state.regroupTimer);
  var indicator = /** @type {HTMLElement} */ (document.getElementById('reflowIndicator'));
  if (indicator) { indicator.style.display = 'block'; indicator.textContent = 'Regrouping...'; }
  state.regroupTimer = setTimeout(doRegroupLive, 500);
  updateCullApplyButton();
}
