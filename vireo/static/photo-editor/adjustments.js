// Tone, color, manual lens corrections, defringing, and detail controls.
// ES module.

import { syncPointControls } from './color.js';
import { markChanged } from './crop.js';
import { adjustmentValues, advancedColorValues, syncControls, TONE_CURVE_DEFAULTS } from './recipe.js';
import { cloneRecipe, state } from './state.js';

/** @param {EditorNumericKey} key @param {string|number} value */ export function setAdjustment(key, value) {
  if (state.loading || state.showBefore) return;
  var vals = adjustmentValues(state.recipe);
  vals[key] = Number(value) || 0;
  if (key === 'exposure' || key === 'sharpen_radius') /** @type {HTMLElement} */ (document.getElementById(key + 'Value')).textContent = vals[key].toFixed(1);
  else /** @type {HTMLElement} */ (document.getElementById(key + 'Value')).textContent = String(Math.round(vals[key]));
  var adj = cloneRecipe(state.recipe.adjustments || {});
  /** @type {EditorNumericKey[]} */ (['exposure', 'highlights', 'shadows', 'whites', 'blacks', 'contrast', 'vibrance', 'saturation', 'texture', 'clarity', 'dehaze', 'sharpen', 'noise_reduction', 'distortion', 'vignetting', 'defringe_purple', 'defringe_green']).forEach(function(name) {
    if (Math.abs(vals[name]) > 0.000001) adj[name] = vals[name];
    else delete adj[name];
  });
  if (adj.sharpen && Math.abs(vals.sharpen_radius - 1) > 0.000001) adj.sharpen_radius = vals.sharpen_radius;
  else delete adj.sharpen_radius;
  var wb = {};
  if (Math.abs(vals.temperature) > 0.000001) wb.temperature = vals.temperature;
  if (Math.abs(vals.tint) > 0.000001) wb.tint = vals.tint;
  if (Object.keys(wb).length) adj.white_balance = wb;
  else delete adj.white_balance;
  if (Object.keys(adj).length) state.recipe.adjustments = adj;
  else delete state.recipe.adjustments;
  markChanged(true);
}

export function resetAdjustments() {
  // Detail, lens corrections, tone curve, color mixer, and color grading live in their
  // own panel band with a dedicated reset button; only clear the basic
  // tone, presence, and white-balance keys owned by this panel.
  var adj = cloneRecipe(state.recipe.adjustments || {});
  /** @type {EditorAdjustments} */ var kept = {};
  [
    'sharpen', 'sharpen_radius', 'noise_reduction', 'denoise_mode',
    'distortion', 'vignetting', 'defringe_purple', 'defringe_green', 'lens_profile',
    'tone_curve', 'point_curves', 'point_color', 'hsl', 'color_grading',
  ].forEach(function(key) {
    copyEditorAdjustment(kept, adj, /** @type {keyof EditorAdjustments} */ (key));
  });
  if (Object.keys(kept).length) state.recipe.adjustments = kept;
  else delete state.recipe.adjustments;
  syncControls();
  markChanged(true);
}

// --- Advanced colour and tone ---------------------------------------------

/** @template {'tone_curve'|'point_curves'|'point_color'|'hsl'|'color_grading'} K @param {K} name @param {EditorAdjustments[K]|null} value */ export function _setAdjustmentSection(name, value) {
  var adj = cloneRecipe(state.recipe.adjustments || {});
  if (value && typeof value === 'object' && Object.keys(value).length) adj[name] = value;
  else delete adj[name];
  if (Object.keys(adj).length) state.recipe.adjustments = adj;
  else delete state.recipe.adjustments;
}

export function syncAdvancedColorControls() {
  syncPointControls();
  var values = advancedColorValues(state.recipe);
  Object.keys(TONE_CURVE_DEFAULTS).forEach(function(key) {
    var input = /** @type {HTMLInputElement} */ (document.getElementById('curve_' + key + 'Range'));
    var label = /** @type {HTMLElement} */ (document.getElementById('curve_' + key + 'Value'));
    if (input) input.value = String(values.tone_curve[key]);
    if (label) label.textContent = String(Math.round(values.tone_curve[key] || 0));
  });

  var hslSelect = /** @type {HTMLSelectElement} */ (document.getElementById('hslColorSelect'));
  var color = hslSelect ? hslSelect.value : 'red';
  var hsl = values.hsl[color] || {};
  /** @type {[string,string][]} */ ([['Hue', 'hue'], ['Saturation', 'saturation'], ['Luminance', 'luminance']]).forEach(function(pair) {
    var value = Number(hsl[pair[1]] || 0);
    var input = /** @type {HTMLInputElement} */ (document.getElementById('hsl' + pair[0] + 'Range'));
    var label = /** @type {HTMLElement} */ (document.getElementById('hsl' + pair[0] + 'Value'));
    if (input) input.value = String(value);
    if (label) label.textContent = String(Math.round(value));
  });

  var zoneSelect = /** @type {HTMLSelectElement & {value:EditorGradeZone}} */ (document.getElementById('colorGradeZoneSelect'));
  var zone = zoneSelect ? zoneSelect.value : 'shadows';
  var grade = values.color_grading[zone] || {};
  var hue = Number(grade.hue || 0);
  var saturation = Number(grade.saturation || 0);
  var balance = Number(values.color_grading.balance || 0);
  var hueInput = /** @type {HTMLInputElement} */ (document.getElementById('colorGradeHueRange'));
  var satInput = /** @type {HTMLInputElement} */ (document.getElementById('colorGradeSaturationRange'));
  var balanceInput = /** @type {HTMLInputElement} */ (document.getElementById('colorGradeBalanceRange'));
  if (hueInput) hueInput.value = String(hue);
  if (satInput) satInput.value = String(saturation);
  if (balanceInput) balanceInput.value = String(balance);
  var hueLabel = /** @type {HTMLElement} */ (document.getElementById('colorGradeHueValue'));
  var satLabel = /** @type {HTMLElement} */ (document.getElementById('colorGradeSaturationValue'));
  var balanceLabel = /** @type {HTMLElement} */ (document.getElementById('colorGradeBalanceValue'));
  if (hueLabel) hueLabel.textContent = Math.round(hue) + '°';
  if (satLabel) satLabel.textContent = String(Math.round(saturation));
  if (balanceLabel) balanceLabel.textContent = String(Math.round(balance));
}

/** @param {string} key @param {string} raw */ export function setToneCurvePoint(key, raw) {
  var values = advancedColorValues(state.recipe).tone_curve;
  values[key] = Number(raw);
  /** @type {HTMLElement} */ (document.getElementById('curve_' + key + 'Value')).textContent = String(Math.round(values[key]));
  /** @type {Record<string,number>} */ var section = {};
  Object.keys(TONE_CURVE_DEFAULTS).forEach(function(name) {
    if (Math.abs((values[name] || 0) - (TONE_CURVE_DEFAULTS[name] || 0)) > 0.000001) section[name] = values[name] || 0;
  });
  _setAdjustmentSection('tone_curve', section);
  syncPointControls();
  markChanged(true);
}

export function resetToneCurve() {
  _setAdjustmentSection('point_curves', null);
  _setAdjustmentSection('tone_curve', null);
  syncAdvancedColorControls();
  markChanged(true);
}

/** @param {string} key @param {string} raw */ export function setHslControl(key, raw) {
  var select = /** @type {HTMLSelectElement} */ (document.getElementById('hslColorSelect'));
  var color = select ? select.value : 'red';
  var values = advancedColorValues(state.recipe).hsl;
  var section = cloneRecipe(values[color] || {});
  var value = Number(raw) || 0;
  if (Math.abs(value) > 0.000001) section[key] = value;
  else delete section[key];
  if (Object.keys(section).length) values[color] = section;
  else delete values[color];
  var labelName = key.charAt(0).toUpperCase() + key.slice(1);
  /** @type {HTMLElement} */ (document.getElementById('hsl' + labelName + 'Value')).textContent = String(Math.round(value));
  _setAdjustmentSection('hsl', values);
  markChanged(true);
}

export function resetHslColor() {
  var select = /** @type {HTMLSelectElement} */ (document.getElementById('hslColorSelect'));
  var color = select ? select.value : 'red';
  var values = advancedColorValues(state.recipe).hsl;
  delete values[color];
  _setAdjustmentSection('hsl', values);
  syncAdvancedColorControls();
  markChanged(true);
}

export function resetHslMixer() {
  _setAdjustmentSection('hsl', null);
  syncAdvancedColorControls();
  markChanged(true);
}

/** @param {string} key @param {string} raw */ export function setColorGradeControl(key, raw) {
  var select = /** @type {HTMLSelectElement & {value:EditorGradeZone}} */ (document.getElementById('colorGradeZoneSelect'));
  var zone = select ? select.value : 'shadows';
  var values = advancedColorValues(state.recipe).color_grading;
  var section = cloneRecipe(values[zone] || {});
  section[key] = Number(raw) || 0;
  values[zone] = section;
  var label = /** @type {HTMLElement} */ (document.getElementById(
    key === 'hue' ? 'colorGradeHueValue' : 'colorGradeSaturationValue'
  ));
  if (label) label.textContent = String(Math.round(section[key])) + (key === 'hue' ? '°' : '');
  _setAdjustmentSection('color_grading', values);
  markChanged(true);
}

/** @param {string} raw */ export function setColorGradeBalance(raw) {
  var values = advancedColorValues(state.recipe).color_grading;
  var value = Number(raw) || 0;
  if (Math.abs(value) > 0.000001) values.balance = value;
  else delete values.balance;
  /** @type {HTMLElement} */ (document.getElementById('colorGradeBalanceValue')).textContent = String(Math.round(value));
  _setAdjustmentSection('color_grading', values);
  markChanged(true);
}

export function resetColorGradeZone() {
  var select = /** @type {HTMLSelectElement & {value:EditorGradeZone}} */ (document.getElementById('colorGradeZoneSelect'));
  var zone = select ? select.value : 'shadows';
  var values = advancedColorValues(state.recipe).color_grading;
  delete values[zone];
  _setAdjustmentSection('color_grading', values);
  syncAdvancedColorControls();
  markChanged(true);
}

export function resetColorGrading() {
  _setAdjustmentSection('color_grading', null);
  syncAdvancedColorControls();
  markChanged(true);
}

export function syncDenoiseControls() {
  var mode = (state.recipe.adjustments || {}).denoise_mode || 'standard';
  /** @type {HTMLSelectElement} */ (document.getElementById('denoiseModeSelect')).value = mode;
  var status = /** @type {HTMLElement} */ (document.getElementById('denoiseProfileStatus'));
  if (mode !== 'camera') {
    status.textContent = '';
    return;
  }
  var profile = (state.photo || {}).denoise_profile || {};
  var camera = profile.camera_model || profile.camera_make || 'Unknown camera';
  var iso = profile.iso ? ' · ISO ' + profile.iso : '';
  var message = profile.source === 'camera'
    ? 'Camera profile + image noise estimate'
    : 'No matching camera/ISO profile; using image noise estimate';
  if (profile.match === 'nearest') message += ' (nearest measured ISO ' + profile.profile_iso?.[0] + ')';
  if (profile.match === 'interpolated') message += ' (interpolated ISO)';
  status.textContent = camera + iso + '. ' + message + '. Adjust Denoise below; inspect at 100% zoom. Larger previews and exports can take longer.';
}

/** @param {string} mode */ export function setDenoiseMode(mode) {
  if (state.loading || state.showBefore) return;
  var adj = cloneRecipe(state.recipe.adjustments || {});
  if (mode === 'camera') adj.denoise_mode = 'camera';
  else delete adj.denoise_mode;
  if (Object.keys(adj).length) state.recipe.adjustments = adj;
  else delete state.recipe.adjustments;
  syncDenoiseControls();
  markChanged(true);
}

export function resetDetail() {
  var adj = cloneRecipe(state.recipe.adjustments || {});
  delete adj.sharpen;
  delete adj.sharpen_radius;
  delete adj.noise_reduction;
  delete adj.denoise_mode;
  if (Object.keys(adj).length) state.recipe.adjustments = adj;
  else delete state.recipe.adjustments;
  syncControls();
  markChanged(true);
}

/** @template {keyof EditorAdjustments} K @param {EditorAdjustments} target @param {EditorAdjustments} source @param {K} key */
function copyEditorAdjustment(target, source, key) {
  var value = source[key];
  if (value) target[key] = value;
}

export function resetOptics() {
  if (state.loading || state.showBefore) return;
  var adj = cloneRecipe(state.recipe.adjustments || {});
  delete adj.lens_profile;
  delete adj.distortion;
  delete adj.vignetting;
  delete adj.defringe_purple;
  delete adj.defringe_green;
  if (Object.keys(adj).length) state.recipe.adjustments = adj;
  else delete state.recipe.adjustments;
  syncControls();
  markChanged(true);
}
