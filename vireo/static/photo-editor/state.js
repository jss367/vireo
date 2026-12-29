// Shared editor state (the `state` object), loading freeze, dirty tracking, and status text.
// ES module.

import { updateAspectButtons } from './crop.js';
import { recipeKey } from './recipe.js';
import { renderHistoryControls } from './shared.js';
import { updateEditorZoomControl } from './zoom.js';

/** @type {EditorState} */ export const state = {
  photoId: null,
  inatDraft: false,
  versionId: null,
  version: null,
  photo: null,
  savedRecipe: {},
  savedRecipeSeq: 0,
  recipe: {},
  presets: [],
  localDraft: {subject: {}, background: {}, feather: 0, backgroundDenoise: 0},
  localMask: null,
  localMaskPromise: null,
  localMaskUpdateSeq: 0,
  localAvailable: false,
  localStale: false,
  savedLocalStale: false,
  maskOverlay: false,
  rangeOverlay: false,
  rangeIndex: 0,
  maskOverlaySeq: 0,
  maskOverlayTimer: null,
  previewSeq: 0,
  previewTimer: null,
  previewRefineTimer: null,
  previewInputAt: null,
  previewTimings: [],
  drag: null,
  pan: null,
  spacePan: false,
  showBefore: false,
  // Crop handles live on the uncropped source while a crop is being edited.
  // Once saved, the editor switches to the actual cropped render and fits it
  // in the stage; Edit Crop reopens the full source when another change is
  // needed.
  cropEditing: true,
  zoomMode: 'fit',
  zoomPercent: 100,
  cropAspect: null,
  navIds: [],
  baseNavIds: [],
  loadSeq: 0,
  loading: false,
  histogramTimer: null,
  searchTimer: null,
  searchSeq: 0,
  searchQuery: '',
  // Seq under which the current `searchQuery` was dispatched. When the input
  // is retyped back to `searchQuery` after an intermediate keystroke bumped
  // `searchSeq`, this mismatch tells us the in-flight response was already
  // invalidated so a replacement fetch is required.
  searchQuerySeq: 0,
  savingPhotoIds: {},
  suppressUnloadPrompt: false,
};

/** @param {boolean} loading */ export function setEditorLoading(loading) {
  // While a new photo is fetching, freeze the editing surface so a slider
  // tweak or crop drag can't mutate state that ends up applied to (and saved
  // onto) the photo currently loading. markChanged() and the crop pointerdown
  // handler also gate on state.loading as belt-and-braces.
  state.loading = !!loading;
  if (loading) setAutoToneStatus('');
  var shell = document.querySelector('.editor-shell');
  if (shell) shell.classList.toggle('editor-loading', !!loading);
  var resetAll = /** @type {HTMLButtonElement} */ (document.getElementById('resetAllBtn'));
  if (resetAll) resetAll.disabled = !!loading;
  var copyBtn = /** @type {HTMLButtonElement} */ (document.getElementById('copySettingsBtn'));
  if (copyBtn) copyBtn.disabled = !!loading;
  var exportBtn = /** @type {HTMLButtonElement} */ (document.getElementById('exportBtn'));
  if (exportBtn) exportBtn.disabled = !!loading || !state.photoId;
  setButtonDisabled('publicationHistoryBtn', !!loading || !state.photoId);
  updateEditorZoomControl();
  updateAspectButtons();
  renderHistoryControls();
}

export function isEditorDirty() {
  return recipeKey(state.recipe) !== recipeKey(state.savedRecipe);
}

/** @template {object} T @param {T} recipe @returns {T} */ export function cloneRecipe(recipe) {
  if (!recipe || typeof recipe !== 'object') return /** @type {T} */ ({});
  try { return JSON.parse(JSON.stringify(recipe)); }
  catch (_) { return /** @type {T} */ ({}); }
}

/** @param {string} text @param {boolean=} isError */ export function setStatus(text, isError) {
  var el = /** @type {HTMLElement} */ (document.getElementById('editorStatus'));
  if (!el) return;
  el.textContent = text || '';
  el.classList.toggle('error', !!isError);
}

/** @param {string} text */ export function setAutoToneStatus(text) {
  var el = document.getElementById('autoToneStatus');
  if (el && el.textContent !== text) el.textContent = text;
}

/** @param {string} id @param {boolean} active */ export function setButtonActive(id, active) {
  var btn = /** @type {HTMLElement} */ (document.getElementById(id));
  if (btn) btn.classList.toggle('active', !!active);
}

/** @param {string} id @param {boolean} disabled */ export function setButtonDisabled(id, disabled) {
  var btn = /** @type {HTMLElement} */ (document.getElementById(id));
  if (btn instanceof HTMLButtonElement || btn instanceof HTMLInputElement || btn instanceof HTMLSelectElement) btn.disabled = !!disabled;
}

export function updateFeedbackControls() {
  setButtonActive('beforeBtn', state.showBefore);
  var beforeBtn = /** @type {HTMLButtonElement} */ (document.getElementById('beforeBtn'));
  if (beforeBtn) beforeBtn.textContent = state.showBefore ? 'After' : 'Before';
  var canvas = /** @type {HTMLElement} */ (document.getElementById('editorCanvas'));
  if (canvas) canvas.classList.toggle('show-before', !!state.showBefore);
  var note = /** @type {HTMLElement} */ (document.getElementById('feedbackNote'));
  if (note) {
    note.textContent = state.showBefore ? 'Approximate saved preview' : 'Approximate current preview';
  }
  updateEditorZoomControl();
  updateAspectButtons();
}

/** @param {unknown} error */
export function editorErrorMessage(error) {
  return error && typeof error === 'object' && 'message' in error && typeof error.message === 'string' ? error.message : '';
}
