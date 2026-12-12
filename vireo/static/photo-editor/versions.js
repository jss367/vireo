// The compact copy selector, named snapshots, and version switching.
// ES module.

import { restoreRecipe } from './checkpoints.js';
import { finishEditorHistoryGesture } from './history.js';
import { loadPhoto } from './loading.js';
import { maskBrush } from './mask-brush.js';
import { confirmDiscardEdits } from './navigation.js';
import { recipeForSave } from './recipe.js';
import { confirmInPage, promptInPage, renderHistoryControls, safeFetch, showToast } from './shared.js';
import { editorErrorMessage, setEditorLoading, state } from './state.js';

// Virtual copies keep their own saved recipe; snapshots restore into the current edit.
var editorVersionsRequestSeq = 0;

/** @param {number} photoId @param {string|null} versionId */
export function editorRecipeUrl(photoId, versionId) {
  return '/api/photos/' + photoId + (versionId ? '/versions/' + versionId : '/edit-recipe');
}

// A load or a save in flight owns the editor: no version may be switched,
// renamed, deleted or restored until it finishes.
function editorVersionChangeBlocked() {
  return state.loading || Object.keys(state.savingPhotoIds).length > 0;
}

/** @param {string|null} versionId */
async function switchEditorVersion(versionId) {
  if (editorVersionChangeBlocked() || versionId === state.versionId) return;
  var photoId = state.photoId;
  if (!(await confirmDiscardEdits('Discard unsaved edits before switching versions?'))) return;
  if (editorVersionChangeBlocked() || state.photoId !== photoId) return;
  if (photoId) await loadPhoto(photoId, {versionId: versionId});
}

function editorSnapshotBlocked() {
  return !state.photoId || maskBrush.busy || !!maskBrush.stroke || editorVersionChangeBlocked();
}

export async function saveEditorSnapshot() {
  if (editorSnapshotBlocked()) return;
  var photoId = state.photoId, seq = state.loadSeq;
  var name = await promptInPage({
    title: 'Save a snapshot', label: 'Snapshot name', placeholder: 'Optional', confirmLabel: 'Save snapshot',
  });
  if (name === null) return;
  if (editorSnapshotBlocked() || state.photoId !== photoId || state.loadSeq !== seq) return;
  finishEditorHistoryGesture();
  setEditorLoading(true);
  try {
    await safeFetch('/api/photos/' + photoId + '/versions', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({kind: 'snapshot', name: name.trim() || undefined, recipe: recipeForSave(state.recipe)}),
    }, {toast: false});
    if (state.loadSeq !== seq) return;
    await loadEditorVersions();
    showToast('Snapshot saved', 'success');
    renderHistoryControls();
  } catch (error) { showToast(editorErrorMessage(error) || 'Could not save snapshot', 'error'); }
  finally { if (state.loadSeq === seq) setEditorLoading(false); }
}

/** @param {EditorVersion} version @param {boolean} remove */
async function changeEditorVersion(version, remove) {
  if (!state.photoId || editorVersionChangeBlocked()) return;
  var photoId = state.photoId, seq = state.loadSeq;
  var name = null;
  if (remove) {
    if (!(await confirmInPage({
      title: 'Delete “' + version.name + '”?',
      message: 'The original file is kept. You can undo this in Edit History.',
      confirmLabel: 'Delete version',
      danger: true,
    }))) return;
  } else {
    name = await promptInPage({
      title: 'Rename version', label: 'Version name', value: version.name, confirmLabel: 'Rename',
    });
    if (name === null) return;
  }
  if (editorVersionChangeBlocked() || state.photoId !== photoId || state.loadSeq !== seq) return;
  // The picker can refresh independently of the canvas (for example after
  // saving a snapshot). Only the revision loaded with the recipe can authorize
  // a rename or deletion of the active copy.
  var target = version.id === state.versionId ? state.version : version;
  if (!target) return;
  setEditorLoading(true);
  try {
    /** @type {{version:EditorVersion}} */ var result = await safeFetch(editorRecipeUrl(photoId, version.id), {
      method: remove ? 'DELETE' : 'PUT', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({revision: target.revision, name: name}),
    }, {toast: false});
    if (seq !== state.loadSeq) return;
    if (version.id === state.versionId) {
      if (remove) { await loadPhoto(photoId); return; }
      state.version = result.version;
      var subhead = document.getElementById('editorSubhead');
      if (subhead) subhead.textContent = (subhead.textContent || '').split(' · ')[0] + ' · ' + result.version.name;
    }
    await loadEditorVersions();
    renderHistoryControls();
  } catch (error) { showToast(editorErrorMessage(error) || 'Could not change version', 'error'); }
  finally { if (seq === state.loadSeq) setEditorLoading(false); }
}

/** @param {string} label @param {() => unknown} action */
function versionButton(label, action) {
  var button = document.createElement('button');
  button.type = 'button'; button.className = 'editor-btn'; button.textContent = label;
  button.addEventListener('click', action);
  return button;
}

/** @param {string} id @param {string} title @param {EditorVersion[]} versions @param {string} firstOption */
function editorVersionPicker(id, title, versions, firstOption) {
  var row = document.createElement('div'); row.className = 'editor-version-picker';
  var label = document.createElement('label'); label.htmlFor = id; label.textContent = title;
  var select = document.createElement('select'); select.id = id; select.className = 'advanced-select';
  select.add(new Option(firstOption, ''));
  for (var version of versions) select.add(new Option(version.name, version.id));
  row.append(label, select);
  return {row: row, select: select};
}

/** @param {HTMLElement} row @param {EditorVersion|null} version */
function appendEditorVersionActions(row, version) {
  if (!version) return;
  var actions = document.createElement('div'); actions.className = 'editor-version-actions';
  actions.appendChild(versionButton('Rename', function() { changeEditorVersion(version, false); }));
  actions.appendChild(versionButton('Delete', function() { changeEditorVersion(version, true); }));
  row.appendChild(actions);
}

/** @param {EditorVersion[]} versions */
function editorCopyPicker(versions) {
  var picker = editorVersionPicker('editorVersionSelect', 'Editing', versions, 'Original');
  picker.select.value = state.versionId || '';
  picker.select.addEventListener('change', function() {
    var versionId = picker.select.value || null;
    // Keep the label truthful when switching is blocked or the discard prompt is canceled.
    picker.select.value = state.versionId || '';
    switchEditorVersion(versionId);
  });
  appendEditorVersionActions(picker.row, versions.find(function(version) { return version.id === state.versionId; }) || null);
  return picker.row;
}

/** @param {EditorVersion[]} versions */
function editorSnapshotPicker(versions) {
  var picker = editorVersionPicker('editorSnapshotSelect', 'Snapshots', versions, 'Choose a snapshot…');
  var actions = document.createElement('div'); actions.className = 'editor-version-actions';
  picker.row.appendChild(actions);
  picker.select.addEventListener('change', function() {
    actions.replaceChildren();
    const version = versions.find(function(item) { return item.id === picker.select.value; });
    if (!version) return;
    actions.appendChild(versionButton('Restore', function() {
      return restoreRecipe(version.recipe, 'Replace unsaved edits with this snapshot?');
    }));
    appendEditorVersionActions(actions, version);
  });
  return picker.row;
}

export async function loadEditorVersions() {
  var list = document.getElementById('editorVersions'); if (!list || !state.photoId) return;
  var photoId = state.photoId, seq = state.loadSeq, requestSeq = ++editorVersionsRequestSeq;
  list.textContent = 'Loading versions…';
  try {
    /** @type {{versions:EditorVersion[]}} */ var result = await safeFetch('/api/photos/' + photoId + '/versions', {}, {toast: false});
    if (seq !== state.loadSeq || requestSeq !== editorVersionsRequestSeq) return;
    list.replaceChildren(editorCopyPicker(result.versions.filter(function(version) { return version.kind === 'copy'; })));
    var snapshots = result.versions.filter(function(version) { return version.kind === 'snapshot'; });
    if (snapshots.length) list.appendChild(editorSnapshotPicker(snapshots));
  } catch (_) {
    if (seq === state.loadSeq && requestSeq === editorVersionsRequestSeq) list.textContent = 'Could not load versions. Reload this photo to try again.';
  }
}
