// Page startup: the module the template loads. Registers the page hooks,
// binds the template's data-editor-on controls and every listener the page
// attaches at load, then schedules initEditor() for DOMContentLoaded.
// ES module.

import {
  resetAdjustments, resetColorGradeZone, resetColorGrading, resetDetail, resetHslColor, resetHslMixer,
  resetOptics, resetToneCurve, setAdjustment, setColorGradeBalance, setColorGradeControl, setDenoiseMode,
  setHslControl, setToneCurvePoint, syncAdvancedColorControls,
} from './adjustments.js';
import { autoTone } from './auto-tone.js';
import { afterHistoryChange, beforeHistoryChange, bindEditHistoryBusyEvents } from './checkpoints.js';
import {
  addCurvePoint, addPointColorHex, bindPointColorEditor, colorEditor, deleteCurvePoint, removePointColor,
  resetCurveChannel, resetPointColor, setCurveCoordinate, setPointColorControl, syncPointControls,
  togglePointColorPicker,
} from './color.js';
import { copyEditSettings } from './context-menu.js';
import { setRememberCropRatio } from './crop-ratio.js';
import {
  beginCropEdit, flipRecipe, resetCrop, rotateRecipe, setAspect, setCropField, setStraighten, toggleAspectLock,
} from './crop.js';
import {
  applyExportPreset, bindExportControls, browseForExportDestination, buildExportPreflightRequest,
  closeExportModal, createExportFolderBrowser, insertTemplateVar, markExportCustom, openExportModal,
  selectedExportMetadataFields, startExport, updateExportFormatControls, updateExportPreview,
} from './export.js';
import { bindEditorHistoryEvents, changeLocalHistory, localHistoryStatus } from './history.js';
import { initEditor } from './loading.js';
import {
  resetLocal, setBackgroundDenoise, setLocalFeather, toggleMaskOverlay, updateLocalMask,
} from './local-adjustments.js';
import { bindMaskBrush, setMaskBrushMode, updateMaskBrushControls } from './mask-brush.js';
import { editorNav, goBackToBrowse } from './navigation.js';
import { setLensProfile } from './optics.js';
import { applySelectedPreset, deleteSelectedPreset, onPresetSelected, saveCurrentAsPreset } from './presets.js';
import { bindPreviewPageHide, retryEditorPreview } from './preview.js';
import { bindRangeMasks } from './range-masks.js';
import { resetAllEdits, saveRecipe } from './save.js';
import { runEditorSearch, scheduleEditorSearch } from './search.js';
import { bindSectionToggles } from './sections.js';
import { isEditorDirty, state } from './state.js';
import { registerPageHooks } from './shared.js';
import { saveEditorSnapshot } from './versions.js';
import {
  setEditorZoomFromSlider, setEditorZoomToActual, setEditorZoomToFit, stepEditorZoom, toggleBeforePreview,
} from './zoom.js';

/** The control's `data-editor-arg`. @param {HTMLElement} el */
function arg(el) {
  return el.dataset.editorArg || '';
}

/** What the range, number, color or select control holds. @param {HTMLElement} el */
function value(el) {
  return /** @type {HTMLInputElement|HTMLSelectElement} */ (el).value;
}

/** Whether the checkbox is ticked. @param {HTMLElement} el */
function checked(el) {
  return /** @type {HTMLInputElement} */ (el).checked;
}

/**
 * The template's controls name their handlers in `data-editor-on="event:name"`
 * instead of inline on*= attributes; an unknown name throws so a typo fails
 * loudly. A handler that takes a fixed argument reads the control's
 * `data-editor-arg`, and one that reads the control's value gets the element.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
var EDITOR_HANDLERS = {
  // Top bar.
  goBackToBrowse: function() { return goBackToBrowse(); },
  editorNav: function(_event, el) { return editorNav(Number(arg(el))); },
  scheduleEditorSearch: function() { scheduleEditorSearch(); },
  searchOnEnter: function(event) {
    if (/** @type {KeyboardEvent} */ (event).key !== 'Enter') return;
    event.preventDefault();
    return runEditorSearch({immediate: true});
  },
  runEditorSearch: function() { return runEditorSearch({immediate: true}); },
  toggleBeforePreview: function() { toggleBeforePreview(); },
  stepEditorZoom: function(_event, el) { stepEditorZoom(Number(arg(el))); },
  setEditorZoomFromSlider: function(_event, el) { setEditorZoomFromSlider(value(el)); },
  setEditorZoomToFit: function() { setEditorZoomToFit(); },
  setEditorZoomToActual: function() { setEditorZoomToActual(); },
  copyEditSettings: function() { return copyEditSettings(); },
  resetAllEdits: function() { resetAllEdits(); },
  saveRecipe: function() { return saveRecipe(); },
  openExportModal: function() { return openExportModal(); },
  retryEditorPreview: function() { retryEditorPreview(); },
  // Basic adjustments, lens corrections and detail: the control's
  // data-adjustment names the recipe key.
  autoTone: function(_event, el) { return autoTone(arg(el)); },
  setAdjustment: function(_event, el) {
    setAdjustment(/** @type {EditorNumericKey} */ (el.dataset.adjustment), value(el));
  },
  resetAdjustments: function() { resetAdjustments(); },
  setLensProfile: function(_event, el) { setLensProfile(checked(el)); },
  resetOptics: function() { resetOptics(); },
  setDenoiseMode: function(_event, el) { setDenoiseMode(value(el)); },
  resetDetail: function() { resetDetail(); },
  // Transform and crop.
  rotateRecipe: function(_event, el) { rotateRecipe(Number(arg(el))); },
  flipRecipe: function(_event, el) { flipRecipe(/** @type {keyof EditorFlip} */ (arg(el))); },
  setStraighten: function(_event, el) { setStraighten(value(el)); },
  beginCropEdit: function() { beginCropEdit(); },
  resetCrop: function() { resetCrop(); },
  toggleAspectLock: function() { toggleAspectLock(); },
  setAspect: function(_event, el) { setAspect(Number(arg(el))); },
  setRememberCropRatio: function(_event, el) { setRememberCropRatio(checked(el)); },
  setCropField: function(_event, el) { setCropField(/** @type {keyof EditorCrop} */ (arg(el)), value(el)); },
  // Versions and presets.
  saveEditorSnapshot: function() { return saveEditorSnapshot(); },
  onPresetSelected: function() { onPresetSelected(); },
  applySelectedPreset: function() { return applySelectedPreset(); },
  saveCurrentAsPreset: function() { return saveCurrentAsPreset(); },
  deleteSelectedPreset: function() { return deleteSelectedPreset(); },
  // Point curves and the five-point tone curve.
  selectCurveChannel: function() {
    colorEditor.curveIndex = 0;
    syncPointControls();
  },
  selectCurvePoint: function(_event, el) {
    colorEditor.curveIndex = Number(value(el));
    syncPointControls();
  },
  setCurveCoordinate: function(_event, el) { setCurveCoordinate(arg(el) === '1' ? 1 : 0, value(el)); },
  addCurvePoint: function() { addCurvePoint(); },
  deleteCurvePoint: function() { deleteCurvePoint(); },
  resetCurveChannel: function() { resetCurveChannel(); },
  setToneCurvePoint: function(_event, el) { setToneCurvePoint(arg(el), value(el)); },
  resetToneCurve: function() { resetToneCurve(); },
  // Color mixer, Point Color and color grading.
  syncAdvancedColorControls: function() { syncAdvancedColorControls(); },
  setHslControl: function(_event, el) { setHslControl(arg(el), value(el)); },
  resetHslColor: function() { resetHslColor(); },
  resetHslMixer: function() { resetHslMixer(); },
  togglePointColorPicker: function() { togglePointColorPicker(); },
  addPointColorHex: function(_event, el) { addPointColorHex(value(el)); },
  selectPointColorSample: function(_event, el) {
    colorEditor.sampleIndex = Number(value(el));
    syncPointControls();
  },
  setPointColorControl: function(_event, el) {
    setPointColorControl(/** @type {EditorPointColorKey} */ (arg(el)), value(el));
  },
  removePointColor: function() { removePointColor(); },
  resetPointColor: function() { resetPointColor(); },
  setColorGradeControl: function(_event, el) { setColorGradeControl(arg(el), value(el)); },
  setColorGradeBalance: function(_event, el) { setColorGradeBalance(value(el)); },
  resetColorGradeZone: function() { resetColorGradeZone(); },
  resetColorGrading: function() { resetColorGrading(); },
  // Subject and background adjustments and the mask brush. The brush's Done
  // button carries no data-editor-arg, and an empty mode leaves brush mode.
  setBackgroundDenoise: function(_event, el) { setBackgroundDenoise(value(el)); },
  updateLocalMask: function() { return updateLocalMask(); },
  toggleMaskOverlay: function() { toggleMaskOverlay(); },
  resetLocal: function() { resetLocal(); },
  setLocalFeather: function(_event, el) { setLocalFeather(value(el)); },
  setMaskBrushMode: function(_event, el) { return setMaskBrushMode(arg(el)); },
  updateMaskBrushControls: function() { updateMaskBrushControls(); },
  // The Export dialog.
  browseForExportDestination: function() { return browseForExportDestination(); },
  insertTemplateVar: function(_event, el) { insertTemplateVar(arg(el)); },
  startExport: function() { return startExport(); },
  closeExportModal: function() { closeExportModal(); },
};

function bindEditorMarkup() {
  document.querySelectorAll('[data-editor-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.editorOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = EDITOR_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Photo Editor handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

// Keep the export filename preview in sync when it uses the rating token.
document.addEventListener('photo:metadatachanged', ({detail}) => {
  if (state.photo && state.photoId && detail.photoIds.includes(state.photoId) && detail.field === 'rating') {
    state.photo.rating = Number(detail.value);
  }
});

registerPageHooks({
  getLightboxBrowseDisabledHint: (_id, inPlace) => {
    if (!inPlace) return null;
    if (state.photoId && state.savingPhotoIds[String(state.photoId)]) return 'Wait for the photo to finish saving';
    return isEditorDirty() ? 'Save or revert your edits before leaving the editor' : null;
  },
  // The navbar's undo/redo asks the editor's working history first, then
  // undoes saved edits.
  localHistoryStatus: localHistoryStatus,
  changeLocalHistory: changeLocalHistory,
  beforeHistoryChange: beforeHistoryChange,
  afterHistoryChange: afterHistoryChange,
  moveBrowseSelection: editorNav,
  // The navbar's native Export command.
  openExportModal: openExportModal,
  // The export modal's shared controllers.
  applyExportPreset: applyExportPreset,
  markExportCustom: markExportCustom,
  updateExportFormatControls: updateExportFormatControls,
  updateExportPreview: updateExportPreview,
  selectedExportMetadataFields: selectedExportMetadataFields,
  buildExportPreflightRequest: buildExportPreflightRequest,
});

// The template's controls come first: each is the first listener on its
// element. The rest bind in a fixed order, because several share an event on
// one target: the mask brush's capture-phase pointer and key listeners run
// ahead of Point Color's, and both ahead of the undo/redo key handler.
bindEditorMarkup();
bindSectionToggles();
bindPreviewPageHide();
bindMaskBrush();
bindRangeMasks();
bindEditHistoryBusyEvents();
createExportFolderBrowser();
bindExportControls();
document.addEventListener('DOMContentLoaded', initEditor);
bindPointColorEditor();
bindEditorHistoryEvents();
