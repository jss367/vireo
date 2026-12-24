// Edit presets: loading, applying, saving, and deleting.
// ES module.

import { ensureCrop } from './crop-geometry.js';
import { markChanged } from './crop.js';
import { recipeForSave, recipeKey, syncControls } from './recipe.js';
import { recipeForEditing } from './sections.js';
import { confirmInPage, safeFetch, showToast, VireoBatchEdits } from './shared.js';
import { editorErrorMessage, state } from './state.js';

// --- Presets ---------------------------------------------------------------
// Presets explicitly select the settings they own; application merges those
// settings into the working recipe and rebinds local masks to this photo.

/** @param {number|string=} selectId */ export async function loadPresets(selectId) {
  try {
    /** @type {{presets?:EditorPreset[]}} */ var data = await safeFetch('/api/edit-presets', {}, {toast: false});
    state.presets = data.presets || [];
  } catch (e) {
    state.presets = [];
  }
  renderPresetOptions(selectId);
}

/** @param {number|string=} selectId */ export function renderPresetOptions(selectId) {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('presetSelect'));
  if (!sel) return;
  var current = selectId != null ? String(selectId) : sel.value;
  sel.innerHTML = '';
  var placeholder = document.createElement('option');
  placeholder.value = '';
  placeholder.textContent = state.presets.length
    ? 'Select a preset...'
    : 'No presets saved yet';
  sel.appendChild(placeholder);
  state.presets.forEach(function(p) {
    var opt = document.createElement('option');
    opt.value = String(p.id);
    opt.textContent = p.name;
    sel.appendChild(opt);
  });
  sel.value = current;
  if (sel.value !== current) sel.value = '';
  onPresetSelected();
}

function selectedPreset() {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('presetSelect'));
  var id = sel ? Number(sel.value) : NaN;
  return state.presets.find(function(p) { return p.id === id; }) || null;
}

export function onPresetSelected() {
  var preset = selectedPreset();
  /** @type {HTMLButtonElement} */ (document.getElementById('applyPresetBtn')).disabled = !preset;
  /** @type {HTMLButtonElement} */ (document.getElementById('deletePresetBtn')).disabled = !preset;
  if (preset) /** @type {HTMLInputElement} */ (document.getElementById('presetNameInput')).value = preset.name;
}

export async function applySelectedPreset() {
  var preset = selectedPreset();
  if (!preset || state.loading || state.savingPhotoIds[String(state.photoId)]) return;
  var photoId = state.photoId;
  var savedRecipeSeq = state.savedRecipeSeq;
  var startingKey = recipeKey(state.recipe);
  var loadSeq = state.loadSeq;
  var button = /** @type {HTMLButtonElement} */ (document.getElementById('applyPresetBtn'));
  button.disabled = true;
  try {
    var defs = await VireoBatchEdits.fields();
    var available = preset.fields || defs.filter(function(f) {
      return f.path.indexOf('adjustments.') === 0;
    }).map(function(f) { return f.path; });
    var fields = await VireoBatchEdits.selectFields({
      title: 'Apply preset “' + preset.name + '”', fields: available, available: available,
    });
    if (!fields || photoId !== state.photoId || loadSeq !== state.loadSeq) return;
    /** @type {{recipe?:EditorRecipe}} */ var data = await safeFetch('/api/photos/' + photoId + '/edit-recipe/compose', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({current: recipeForSave(state.recipe), recipe: preset.recipe || {}, fields: fields}),
    }, {toast: false});
    if (photoId !== state.photoId || loadSeq !== state.loadSeq ||
        savedRecipeSeq !== state.savedRecipeSeq || state.savingPhotoIds[String(photoId)] ||
        startingKey !== recipeKey(state.recipe)) {
      showToast('The photo changed while applying the preset. Apply it again to the current edits.', 'warning');
      return;
    }
    state.localMaskUpdateSeq++;
    state.recipe = recipeForEditing(data.recipe || {});
    if (fields.indexOf('local') !== -1) state.localStale = false;
    ensureCrop(state.recipe);
    state.cropEditing = !recipeForSave(state.recipe).crop;
    syncControls();
    markChanged(true);
    showToast('Applied preset "' + preset.name + '" (not saved yet)', 'success');
  } catch (error) {
    showToast(editorErrorMessage(error) || 'Could not apply preset', 'error');
  } finally { onPresetSelected(); }
}

export async function saveCurrentAsPreset() {
  var current = recipeForSave(state.recipe);
  delete current.disabled;
  var name = /** @type {HTMLInputElement} */ (document.getElementById('presetNameInput')).value.trim();
  if (!name) {
    showToast('Enter a preset name first', 'error');
    return;
  }
  // The server upserts by name, and selecting a preset auto-fills the name
  // field — without this, tweak-then-Save silently replaces that preset when
  // the user may have meant to create a new one.
  var existing = state.presets.find(function(p) { return p.name === name; });
  if (existing && !(await confirmInPage({
    title: 'Overwrite preset "' + name + '" with the current adjustments?',
    confirmLabel: 'Overwrite preset',
    danger: true,
  }))) return;
  try {
    var fields = await VireoBatchEdits.selectFields({
      title: 'Save preset “' + name + '”', action: 'Save preset',
      hint: 'Choose the settings this preset will change. Unchecked settings stay untouched when applying it. Subject and background settings use each photo’s own mask. Presets skip painted ranges.',
    });
    if (!fields) return;
    /** @type {{preset:EditorPreset}} */ var data = await safeFetch('/api/edit-presets', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        name: name,
        recipe: current,
        fields: fields,
      }),
    }, {toast: false});
    await loadPresets(data.preset && data.preset.id);
    showToast('Saved preset "' + data.preset.name + '"', 'success');
  } catch (e) {
    showToast(editorErrorMessage(e) || 'Could not save preset', 'error');
  }
}

export async function deleteSelectedPreset() {
  var preset = selectedPreset();
  if (!preset) return;
  if (!(await confirmInPage({
    title: 'Delete preset "' + preset.name + '"?', confirmLabel: 'Delete preset', danger: true,
  }))) return;
  try {
    await safeFetch('/api/edit-presets/' + preset.id, {method: 'DELETE'}, {toast: false});
    /** @type {HTMLInputElement} */ (document.getElementById('presetNameInput')).value = '';
    await loadPresets('');
    showToast('Deleted preset "' + preset.name + '"', 'success');
  } catch (e) {
    showToast(editorErrorMessage(e) || 'Could not delete preset', 'error');
  }
}
