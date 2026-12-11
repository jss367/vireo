// Copy settings, revert, export, iNaturalist, and the right-click menu.
// ES module.

import { autoTone } from './auto-tone.js';
import { cancelPointColorPicker } from './color.js';
import { ensureCrop } from './crop-geometry.js';
import { beginCropEdit, flipRecipe, resetCrop, rotateRecipe, updateAspectButtons } from './crop.js';
import { openExportModal } from './export.js';
import { recordEditorHistory } from './history.js';
import { confirmDiscardEdits } from './navigation.js';
import { updatePreview } from './preview.js';
import { recipeForSave, syncControls } from './recipe.js';
import { resetAllEdits, saveRecipe } from './save.js';
import { editNav, hasContextMenu, hasToast, openContextMenu, showToast, submitToInat } from './shared.js';
import { cloneRecipe, isEditorDirty, setStatus, state } from './state.js';
import {
  editorIsActualZoom, setEditorZoomToActual, setEditorZoomToFit, toggleBeforePreview,
} from './zoom.js';

export async function copyEditSettings() {
  var nav = editNav();
  if (!state.photoId || !nav) return;
  var recipe = recipeForSave(state.recipe);
  if (!recipe || Object.keys(recipe).length === 0) {
    if (hasToast()) showToast('No edits to copy', 'error');
    else setStatus('No edits to copy', true);
    return;
  }
  await nav.setCopiedRecipe(recipe, {
    source: (state.photo && state.photo.filename) || null,
    at: Date.now(),
  });
  if (hasToast()) showToast('Edit settings copied — paste onto a selection in Browse', 'success');
  else setStatus('Settings copied');
}

function revertBlocked() {
  return state.loading || !!state.savingPhotoIds[String(state.photoId)] || !isEditorDirty();
}

async function revertUnsavedEdits() {
  if (revertBlocked()) return;
  var photoId = state.photoId;
  if (!(await confirmDiscardEdits('Discard unsaved edits and return to the last saved version?'))) return;
  if (revertBlocked() || state.photoId !== photoId) return;
  // A mask update may still be awaiting its snapshot POST. Its result belongs
  // to the discarded working state and must not make the restored recipe dirty.
  state.localMaskUpdateSeq++;
  cancelPointColorPicker();
  state.recipe = cloneRecipe(state.savedRecipe);
  state.localStale = state.savedLocalStale;
  ensureCrop(state.recipe);
  state.showBefore = false;
  state.cropEditing = !recipeForSave(state.recipe).crop;
  state.cropAspect = null;
  state.zoomMode = 'fit';
  updateAspectButtons();
  recordEditorHistory();
  syncControls();
  updatePreview();
  if (hasToast()) showToast('Unsaved edits discarded', 'success');
  else setStatus('Unsaved edits discarded');
}

function exportCurrentEditedPhoto() {
  if (!state.photoId || state.loading ||
      state.savingPhotoIds[String(state.photoId)]) return;
  return openExportModal();
}

function sendCurrentEditedPhotoToInat() {
  if (!state.photoId || state.loading ||
      state.savingPhotoIds[String(state.photoId)] || isEditorDirty()) return;
  if (state.versionId) { showToast('Export this virtual copy to upload it to iNaturalist.', 'info'); return; }
  submitToInat(state.photoId);
}

export function buildPhotoEditorContextMenu() {
  var unavailable = !state.photoId || state.loading;
  var dirty = !unavailable && isEditorDirty();
  var savePending = !unavailable &&
    !!state.savingPhotoIds[String(state.photoId)];
  var recipe = unavailable ? {} : recipeForSave(state.recipe);
  var hasEdits = Object.keys(recipe || {}).length > 0;
  var beforeLabel = state.showBefore ? 'Show Current Edits' : 'Show Saved Version';

  return [
    {
      label: 'Save Changes',
      disabled: !dirty || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : 'No unsaved changes'),
      onClick: function() { saveRecipe(); },
    },
    {
      label: 'Revert to Saved',
      disabled: !dirty || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : 'No unsaved changes'),
      onClick: revertUnsavedEdits,
    },
    { separator: true },
    {
      label: beforeLabel,
      disabled: !dirty && !state.showBefore,
      disabledHint: unavailable ? 'No photo is ready to edit' : 'Make an edit to compare it with the saved version',
      onClick: toggleBeforePreview,
    },
    {
      label: 'Fit to Window',
      disabled: unavailable || state.zoomMode === 'fit',
      disabledHint: unavailable ? 'No photo is ready to edit' : 'Already fit to the window',
      onClick: setEditorZoomToFit,
    },
    {
      label: 'View at 100%',
      disabled: unavailable || editorIsActualZoom(),
      disabledHint: unavailable ? 'No photo is ready to edit' : 'Already viewing at 100%',
      onClick: setEditorZoomToActual,
    },
    { separator: true },
    {
      label: 'Auto Tone',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : undefined),
      onClick: function() { autoTone('balanced'); },
    },
    {
      label: 'Auto Tone: Subject',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : undefined),
      onClick: function() { autoTone('subject'); },
    },
    {
      label: 'Auto Tone: Gentle',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : undefined),
      onClick: function() { autoTone('gentle'); },
    },
    {
      label: 'Edit Crop',
      disabled: unavailable || savePending || state.cropEditing || state.showBefore,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending
          ? 'Saving changes'
          : (state.showBefore ? 'Return to the current edit first' : 'Crop editing is already active')),
      onClick: beginCropEdit,
    },
    {
      label: 'Full Frame',
      disabled: unavailable || savePending || !recipe.crop,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : 'The full frame is already selected'),
      onClick: resetCrop,
    },
    {
      label: 'Rotate Left',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : undefined),
      onClick: function() { rotateRecipe(-90); },
    },
    {
      label: 'Rotate Right',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : undefined),
      onClick: function() { rotateRecipe(90); },
    },
    {
      label: 'Flip Horizontal',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : undefined),
      onClick: function() { flipRecipe('horizontal'); },
    },
    {
      label: 'Flip Vertical',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : undefined),
      onClick: function() { flipRecipe('vertical'); },
    },
    { separator: true },
    {
      label: 'Copy Edit Settings',
      disabled: unavailable || !hasEdits,
      disabledHint: unavailable ? 'No photo is ready to edit' : 'There are no edit settings to copy',
      onClick: copyEditSettings,
    },
    {
      label: 'Reset All Edits',
      disabled: unavailable || savePending || !hasEdits,
      disabledHint: unavailable
        ? 'No photo is ready to edit'
        : (savePending ? 'Saving changes' : 'There are no edits to reset'),
      onClick: resetAllEdits,
    },
    { separator: true },
    {
      label: 'Export\u2026',
      disabled: unavailable || savePending,
      disabledHint: unavailable
        ? 'No photo is ready to export'
        : (savePending ? 'Saving changes' : undefined),
      onClick: exportCurrentEditedPhoto,
    },
    {
      label: 'Send to iNaturalist',
      disabled: unavailable || dirty || savePending || !!state.versionId,
      disabledHint: unavailable
        ? 'No photo is ready to send'
        : (savePending ? 'Saving changes' :
          (dirty ? 'Save changes before sending to iNaturalist' : (state.versionId ? 'Export this virtual copy to upload it to iNaturalist' : undefined))),
      onClick: sendCurrentEditedPhotoToInat,
    },
  ];
}

export function initEditorContextMenu() {
  var shell = document.querySelector(/** @type {'div'} */ ('.editor-shell'));
  if (!shell || !hasContextMenu()) return;
  shell.addEventListener('contextmenu', function(e) {
    // Keep the browser's native spelling/copy/paste menu anywhere text can be
    // entered or selected. The Vireo menu owns the rest of the editor surface.
    var target = e.target instanceof Element ? e.target : null;
    if (target && target.closest &&
        target.closest('input, textarea, select, [contenteditable]')) return;
    var selection = window.getSelection ? window.getSelection() : null;
    if (selection && !selection.isCollapsed && String(selection).trim()) return;
    if (target && target.closest && target.closest('.vireo-ctx-menu')) return;
    e.preventDefault();
    e.stopPropagation();
    openContextMenu(e, buildPhotoEditorContextMenu());
  });
}
