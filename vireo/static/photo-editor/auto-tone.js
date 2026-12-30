// Auto Tone requests and their result messages.
// ES module.

import { markChanged } from './crop.js';
import { ensureLocalMask, rebuildLocalSection } from './local-adjustments.js';
import { previewRecipeFor, recipeKey, syncControls } from './recipe.js';
import { safeFetch, showToast } from './shared.js';
import { cloneRecipe, editorErrorMessage, setAutoToneStatus, state } from './state.js';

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
// the subject, letting the background go bright without turning a toned sky
// white) and Gentle (half strength).
// The buttons share one request at a time.

/** @type {EditorNumericKey[]} */ var AUTO_TONE_KEYS = ['exposure', 'highlights', 'shadows', 'contrast', 'whites', 'blacks', 'vibrance', 'saturation'];
/** @type {Record<string,{button:string;label:string}>} */ var AUTO_TONE_STYLES = {
  balanced: {button: 'autoToneBtn', label: 'Balanced'},
  subject: {button: 'autoToneSubjectBtn', label: 'Subject'},
  gentle: {button: 'autoToneGentleBtn', label: 'Gentle'},
};

/** @param {string} style @param {EditorAutoTone} result */ function meteringMessage(style, result) {
  if (style === 'subject' && result.metering !== 'subject') {
    return 'No subject found · Balanced on full frame';
  }
  var source = 'full frame';
  if (result.metering === 'subject') {
    source = result.subject_source === 'detection' ? 'detected subject' : 'subject mask';
  }
  return AUTO_TONE_STYLES[style]?.label + ' · Metered on ' + source;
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
  buttons.forEach(function(b) { b.disabled = true; });
  setAutoToneStatus('Analyzing…');
  var message = '';
  try {
    // The fit reads the frame (geometry and crop), white balance and
    // presence from this recipe; its tonal values do not affect the result,
    // so repeated clicks are idempotent. Snapshot the recipe: if the user
    // edits while the fit runs, the result describes a stale frame and
    // applying it would overwrite newer edits.
    var startKey = recipeKey(state.recipe);
    var analysed = previewRecipeFor(state.recipe, true);
    // The server recognizes its own unmodified range when changing styles.
    // Local settings never enter the global fit.
    const maskSeq = state.localMaskUpdateSeq;
    const current = () => state.photoId === photoId && state.loadSeq === loadSeq &&
      state.localMaskUpdateSeq === maskSeq && recipeKey(state.recipe) === startKey;
    /** @type {EditorAutoTone} */ var result = await safeFetch('/api/photos/' + photoId + '/auto-tone?style=' + style +
      '&recipe=' + encodeURIComponent(JSON.stringify(analysed)), {}, {toast: false});
    if (!current()) return;
    const localOff = state.recipe.disabledSections?.includes('local') || (state.recipe.local && !analysed.local);
    const ranges = localOff ? undefined : result.subject_ranges;
    const addingLift = ranges && !state.recipe.local?.ranges?.length && ranges.length > 0;
    if (addingLift) {
      // Freeze the mask just as for a hand-made range. A stale response or a
      // failed snapshot must never leave half of the fit in the recipe.
      const snapshot = await ensureLocalMask().catch(() => null);
      if (!snapshot || !current() || snapshot !== state.localMask) return;
      if (!state.recipe.local) state.localDraft.feather = 6;
    }
    if (ranges) rebuildLocalSection(ranges);
    var auto = result.adjustments || {};

    // Replace the fitted controls; keep every other choice (white balance,
    // presence, detail, curves, HSL, grading, denoise mode) as it was.
    var adj = cloneRecipe(state.recipe.adjustments || {});
    var changedControls = !!ranges;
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
    message = meteringMessage(style, result);
    if (addingLift) message += ' · Lifted subject shadows';
    else if (!changedControls) message += ' · No change';
    else if (!AUTO_TONE_KEYS.some(k => adj[k])) message += ' · Tone reset';
  } catch (e) {
    if (state.photoId !== photoId || state.loadSeq !== loadSeq) return;
    showToast('Could not analyze this photo for Auto Tone' +
      (e && editorErrorMessage(e) ? ': ' + editorErrorMessage(e) : ''), 'error');
  } finally {
    buttons.forEach(function(b) { b.disabled = false; });
    setAutoToneStatus(message);
  }
}
