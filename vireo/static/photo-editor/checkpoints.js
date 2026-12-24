// Edit History checkpoints and the saved-edit undo/redo hooks.
// ES module.

import { cancelPointColorPicker } from './color.js';
import { ensureCrop } from './crop-geometry.js';
import { updateAspectButtons } from './crop.js';
import { loadPhoto } from './loading.js';
import { confirmDiscardEdits } from './navigation.js';
import { updatePreview } from './preview.js';
import { recipeForSave, recipeKey, syncControls } from './recipe.js';
import { saveRecipe } from './save.js';
import { recipeForEditing } from './sections.js';
import { safeFetch, showToast, VireoTime } from './shared.js';
import { isEditorDirty, setEditorLoading, state } from './state.js';
import { editorRecipeUrl } from './versions.js';

export function beforeHistoryChange() {
  if (state.loading || Object.keys(state.savingPhotoIds).length || isEditorDirty()) {
    showToast('Save or discard your editor changes before undoing saved edits.', 'info');
    return false;
  }
  return true;
}

// Undo/redo of saved edits (navbar history controls) announces when its request
// is in flight so the editor freezes until the reload it triggers takes over.
/** @type {number|null} */ var editorHistoryLoadSeq = null;
export function bindEditHistoryBusyEvents() {
  document.addEventListener('vireo:edit-history-busy', function(event) {
    if (event.detail.busy) {
      editorHistoryLoadSeq = state.loadSeq;
      setEditorLoading(true);
    } else {
      // A reload (including its failure state) owns the controls once it starts.
      // Only release our freeze if the history request failed before that reload.
      if (editorHistoryLoadSeq === state.loadSeq) setEditorLoading(false);
      editorHistoryLoadSeq = null;
    }
  });
}

export async function afterHistoryChange() {
  if (!state.photoId) return;
  var photoId = state.photoId, versionId = state.versionId, seq = state.loadSeq;
  if (versionId) {
    // A probe rejection must still fall through to loadPhoto, which owns the
    // editor-specific load and error state; without the guard the shared
    // dispatcher's generic toast would stand in for an actual reload.
    try {
      var response = await fetch(editorRecipeUrl(photoId, versionId));
      if (seq !== state.loadSeq) return;
      if (response.status === 404) versionId = null;
    } catch (_) {
      if (seq !== state.loadSeq) return;
    }
  }
  await loadPhoto(photoId, {versionId: versionId});
}

/** @param {EditorRecipe|null} recipe @param {string=} prompt */
export async function restoreRecipe(recipe, prompt = 'Replace unsaved edits with this checkpoint?') {
  // The history panel is also pointer-events: none while loading, but guard
  // here too so a programmatic restore (or any escape from the CSS gate) can't
  // copy a previous photo's checkpoint onto the photoId currently loading.
  if (state.loading || Object.keys(state.savingPhotoIds).length) return;
  var seq = state.loadSeq;
  if (!(await confirmDiscardEdits(prompt, 'Replace edits'))) return;
  if (seq !== state.loadSeq || state.loading || Object.keys(state.savingPhotoIds).length) return;
  cancelPointColorPicker();
  state.recipe = recipeForEditing(recipe || {});
  ensureCrop(state.recipe);
  // The restored checkpoint's crop needn't match the locked ratio.
  state.cropAspect = null;
  updateAspectButtons();
  syncControls();
  updatePreview();
  await saveRecipe('Restored photo edit checkpoint');
}

/** @param {string|undefined} value */ function timeLabel(value) {
  if (!value) return '';
  var d = new Date(value + 'Z');
  if (Number.isNaN(d.getTime())) return value;
  return VireoTime.dateTime(d, {
    month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit'
  });
}

/** @param {EditorRecipe|null} recipe */ function checkpointName(recipe) {
  var key = recipeKey(recipe || {});
  if (key === '{}') return 'Original';
  var r = recipeForSave(recipe || {});
  var names = [];
  if (r.crop) names.push('Crop');
  if (r.rotation || r.flip || r.straighten) names.push('Transform');
  if (r.adjustments) names.push('Adjustments');
  return names.length ? names.join(', ') : 'Edit recipe';
}

/** @param {string} title @param {string} subtitle @param {EditorRecipe|null} recipe @param {boolean} current @param {boolean} disabled */ function historyRow(title, subtitle, recipe, current, disabled) {
  var row = document.createElement('div');
  row.className = 'history-row' + (current ? ' current' : '');
  var text = document.createElement('div');
  var strong = document.createElement('strong');
  var span = document.createElement('span');
  strong.textContent = title;
  span.textContent = subtitle || '';
  text.appendChild(strong);
  text.appendChild(span);
  var btn = document.createElement('button');
  btn.className = 'editor-btn';
  btn.type = 'button';
  btn.textContent = current ? 'Current' : 'Restore';
  btn.disabled = !!disabled || !!current;
  btn.addEventListener('click', function() { restoreRecipe(recipe); });
  row.appendChild(text);
  row.appendChild(btn);
  return row;
}

/** @param {number|null=} photoId */ export async function loadHistory(photoId) {
  // Rapid Next/Prev can leave multiple /edit-history requests in flight; bail
  // out if the editor has moved on so an earlier response can't paint Restore
  // rows pointing at another photo's recipes.
  if (photoId == null) photoId = state.photoId;
  var versionId = state.versionId, seq = state.loadSeq;
  var list = /** @type {HTMLElement} */ (document.getElementById('historyList'));
  list.innerHTML = '<div class="history-empty">Loading history...</div>';
  try {
    /** @type {{history?:{new_recipe?:EditorRecipe;created_at?:string;description?:string;undone?:boolean}[]}} */ var data = await safeFetch('/api/photos/' + photoId + (versionId ? '/versions/' + versionId + '/history' : '/edit-history?limit=100'), {}, {toast: false});
    if (seq !== state.loadSeq) return;
    list.innerHTML = '';
    var currentKey = recipeKey(state.savedRecipe);
    var visibleHistoryRows = 0;
    list.appendChild(historyRow('Current saved edit', checkpointName(state.savedRecipe), state.savedRecipe, true, true));
    list.appendChild(historyRow('Original', 'No edit recipe', null, currentKey === '{}', false));
    (data.history || []).forEach(function(entry) {
      var recipe = entry.new_recipe || null;
      if (recipeKey(recipe) === currentKey) return;
      visibleHistoryRows++;
      var title = checkpointName(recipe);
      var subtitle = timeLabel(entry.created_at) + ' - ' + (entry.description || 'Saved edit');
      if (entry.undone) subtitle += ' (undone)';
      list.appendChild(historyRow(title, subtitle, recipe, false, false));
    });
    if ((data.history || []).length === 0 || visibleHistoryRows === 0) {
      var empty = document.createElement('div');
      empty.className = 'history-empty';
      empty.textContent = 'No saved edit checkpoints for this photo yet.';
      list.appendChild(empty);
    }
  } catch (e) {
    if (seq !== state.loadSeq) return;
    list.innerHTML = '<div class="history-empty">Could not load history.</div>';
  }
}
