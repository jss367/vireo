// Resetting all edits and saving the recipe.
// ES module.

import { loadHistory } from './checkpoints.js';
import { cancelPointColorPicker } from './color.js';
import { ensureCrop } from './crop-geometry.js';
import { markChanged, updateAspectButtons } from './crop.js';
import { finishEditorHistoryGesture, resetEditorHistory } from './history.js';
import { cancelMaskBrush, maskBrush } from './mask-brush.js';
import { updatePreview } from './preview.js';
import { recipeForSave, recipeKey, syncControls, updateDirtyState } from './recipe.js';
import { recipeForEditing } from './sections.js';
import { refreshEditRecipeCache, renderHistoryControls, safeFetch, showToast } from './shared.js';
import { editorErrorMessage, setStatus, state } from './state.js';
import { editorRecipeUrl, loadEditorVersions } from './versions.js';

export function resetAllEdits() {
  cancelPointColorPicker();
  cancelMaskBrush();
  state.recipe = {};
  ensureCrop(state.recipe);
  state.cropAspect = null;
  updateAspectButtons();
  syncControls();
  markChanged(true);
}

/** @param {string=} description */ export async function saveRecipe(description) {
  if (!state.photoId || state.loading || maskBrush.busy || maskBrush.stroke) return false;
  if (state.savingPhotoIds[String(state.photoId)]) return false;
  // Capture the photo being saved so a Prev/Next during the PUT can't make us
  // write the previous photo's returned recipe back into the editor state for
  // a different photo (or refresh the cache under the wrong photoId).
  var savedPhotoId = state.photoId;
  var savedVersionId = state.versionId;
  var savedLoadSeq = state.loadSeq;
  state.savingPhotoIds[String(savedPhotoId)] = true;
  finishEditorHistoryGesture();
  renderHistoryControls();
  var acceptingCropEdit = state.cropEditing &&
    !!recipeForSave(state.recipe).crop;
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('saveBtn'));
  btn.disabled = true;
  setStatus('Saving...');
  // The sliders stay live during the PUT, so remember what we sent: an edit
  // made while the request is in flight must survive its response.
  var sentKey = recipeKey(state.recipe);
  try {
    /** @type {{recipe?:EditorRecipe;local_mask_stale?:boolean;version?:EditorVersion}} */ var data = await safeFetch(editorRecipeUrl(savedPhotoId, savedVersionId), {
      method: 'PUT',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        recipe: recipeForSave(state.recipe),
        expected_recipe: state.inatDraft ? null : undefined,
        revision: state.version ? state.version.revision : undefined,
        description: description || 'Updated photo edit recipe',
      }),
    }, {toast: false});
    // Sync the shared edit-recipe cache against the photo we actually saved,
    // regardless of where the editor is now.
    if (!savedVersionId) {
      /** @type {Record<string,EditorRecipe|null>} */ var updates = {};
      updates[String(savedPhotoId)] = data.recipe || null;
      refreshEditRecipeCache(updates);
    }
    showToast('Edit saved', 'success');
    // If the user navigated to a different photo while the PUT was in flight,
    // the editor now owns that other photo's recipe / savedRecipe / Save
    // button — don't overwrite it with the previous photo's saved data.
    if (state.loadSeq !== savedLoadSeq) return false;
    state.inatDraft = false;
    if (data.version) state.version = data.version;
    loadEditorVersions();
    state.savedRecipe = recipeForEditing(data.recipe || {});
    state.savedRecipeSeq++;
    document.querySelector('#editorExports .export-history[open]')?.dispatchEvent(new Event('vireo:exports-changed'));
    if (recipeKey(state.recipe) !== sentKey) {
      // The user kept editing while the PUT was in flight. What we sent is
      // now the saved baseline, but the newer edits are still in the editor:
      // keep them and their undo history, and show them as unsaved. Report
      // false so save-then-export doesn't render a recipe older than the
      // canvas.
      state.savedLocalStale = !!data.local_mask_stale;
      updateDirtyState();
      loadHistory();
      return false;
    }
    state.recipe = recipeForEditing(data.recipe || {});
    state.savedLocalStale = !!data.local_mask_stale;
    state.localStale = state.savedLocalStale;
    ensureCrop(state.recipe);
    state.cropEditing = !recipeForSave(state.recipe).crop;
    resetEditorHistory();
    if (acceptingCropEdit && !state.cropEditing) {
      state.zoomMode = 'fit';
    }
    syncControls();
    updatePreview();
    loadHistory();
    return true;
  } catch (e) {
    // Only re-enable the Save button / surface the error if the editor is
    // still on the photo we were saving; otherwise the new photo's controls
    // own these surfaces.
    if (state.loadSeq === savedLoadSeq) {
      btn.disabled = false;
      setStatus(editorErrorMessage(e) || 'Save failed', true);
    }
    return false;
  } finally {
    delete state.savingPhotoIds[String(savedPhotoId)];
    renderHistoryControls();
  }
}
