// Auto Tone requests and their result messages.
// ES module.

import { markChanged } from './crop.js';
import { previewRecipeFor, recipeKey, syncControls } from './recipe.js';
import { safeFetch, showToast } from './shared.js';
import { cloneRecipe, editorErrorMessage, state } from './state.js';

// --- Auto Tone -------------------------------------------------------------
// The server fits Auto Tone by rendering candidates through the real tone
// pipeline (see vireo/auto_tone.py), metering on the subject when the photo
// has a mask or detection. It sets exposure, highlights, shadows, contrast,
// whites, blacks, vibrance and saturation. White balance and the presence
// controls stay as the user set them so a wanted cast such as golden-hour
// warmth is never neutralised; the fit renders them, so it balances the photo
// as it will look with them.
//
// Each style has its own button: Balanced (Auto Tone), Subject (expose for
// the subject, letting the background go bright) and Gentle (half strength).
// The buttons share one request at a time.

/** @type {EditorNumericKey[]} */ var AUTO_TONE_KEYS = ['exposure', 'highlights', 'shadows', 'contrast', 'whites', 'blacks', 'vibrance', 'saturation'];
/** @type {Record<string,{button:string;label:string}>} */ var AUTO_TONE_STYLES = {
  balanced: {button: 'autoToneBtn', label: 'Auto Tone'},
  subject: {button: 'autoToneSubjectBtn', label: 'Auto Tone (Subject style)'},
  gentle: {button: 'autoToneGentleBtn', label: 'Auto Tone (Gentle style)'},
};

/** @param {EditorAutoTone} result @param {boolean} changedControls */ function autoToneMessage(result, changedControls) {
  var notes = (result && result.notes) || [];
  var style = AUTO_TONE_STYLES[result.style || ''] || {button:'autoToneBtn',label:'Auto Tone'};
  var name = style.label;
  var metering = '';
  if (result && result.metering === 'subject') {
    metering = result.subject_source === 'detection'
      ? ' (metered on the detected subject)'
      : ' (metered on the subject mask)';
  }
  // Subject style without a subject meters like Balanced; say so even when
  // that fit changes nothing, or the click looks like a subject fit.
  var fallback = result && result.style === 'subject' && result.metering !== 'subject'
    ? 'no subject found, so metered the whole frame as Balanced does; ' : '';
  if (!changedControls) return name + metering + ': ' + fallback + 'already balanced, nothing changed';
  if (!notes.length) {
    return name + metering + ': Reset previous tone adjustments; source already balanced. White balance left unchanged.';
  }
  var text = notes.join(', ');
  return name + metering + ': ' + text.charAt(0).toUpperCase() + text.slice(1) +
    '. White balance left unchanged.';
}

/** @param {string} src @returns {Promise<HTMLImageElement>} */ export function _loadImage(src) {
  return new Promise(function(resolve, reject) {
    var im = new Image();
    im.addEventListener('load', function() { resolve(im); });
    im.addEventListener('error', function() { reject(new Error('image load failed')); });
    im.src = src;
  });
}

function autoToneButtons() {
  return Object.keys(AUTO_TONE_STYLES).map(function(key) {
    return /** @type {HTMLElement} */ (document.getElementById(AUTO_TONE_STYLES[key]?.button || ''));
  }).filter(function(button) { return button instanceof HTMLButtonElement; });
}

/** @param {string} style */ export async function autoTone(style) {
  if (!state.photoId) return;
  if (state.recipe.disabledSections?.includes('adjustments')) {
    showToast('Turn on Adjustments to use Auto Tone.', 'info');
    return;
  }
  if (!AUTO_TONE_STYLES[style]) style = 'balanced';
  var photoId = state.photoId;
  var loadSeq = state.loadSeq;
  var buttons = autoToneButtons();
  if (buttons.some(function(b) { return b.disabled; })) return;
  var btn = /** @type {HTMLElement} */ (document.getElementById(AUTO_TONE_STYLES[style]?.button || ''));
  var prevLabel = btn ? btn.textContent : '';
  buttons.forEach(function(b) { b.disabled = true; });
  if (btn) btn.textContent = 'Analyzing...';
  try {
    // The fit reads the frame (geometry and crop), white balance and
    // presence from this recipe; its tonal values do not affect the result,
    // so repeated clicks are idempotent. Snapshot the recipe: if the user
    // edits while the fit runs, the result describes a stale frame and
    // applying it would overwrite newer edits.
    var startKey = recipeKey(state.recipe);
    var analysed = previewRecipeFor(state.recipe, true);
    delete analysed.local;
    /** @type {EditorAutoTone} */ var result = await safeFetch('/api/photos/' + photoId + '/auto-tone?style=' + style +
      '&recipe=' + encodeURIComponent(JSON.stringify(analysed)), {}, {toast: false});
    if (state.photoId !== photoId || state.loadSeq !== loadSeq ||
        recipeKey(state.recipe) !== startKey) return;
    var auto = result.adjustments || {};

    // Replace the fitted controls; keep every other choice (white balance,
    // presence, detail, curves, HSL, grading, denoise mode) as it was.
    var adj = cloneRecipe(state.recipe.adjustments || {});
    var changedControls = false;
    AUTO_TONE_KEYS.forEach(function(k) {
      var value = Number(auto[k] || 0);
      if (Math.abs(Number(adj[k] || 0) - value) > 0.000001) changedControls = true;
      if (Math.abs(value) > 0.000001) adj[k] = value;
      else delete adj[k];
    });
    if (Object.keys(adj).length) state.recipe.adjustments = adj;
    else delete state.recipe.adjustments;

    syncControls();
    markChanged(true);
    showToast(autoToneMessage(result, changedControls), 'success');
  } catch (e) {
    if (state.photoId !== photoId || state.loadSeq !== loadSeq) return;
    showToast('Could not analyze this photo for Auto Tone' +
      (e && editorErrorMessage(e) ? ': ' + editorErrorMessage(e) : ''), 'error');
  } finally {
    buttons.forEach(function(b) { b.disabled = false; });
    if (btn) btn.textContent = prevLabel;
  }
}
