// Page startup: the module the template loads. Registers the page hook, binds
// the template's data-process-on controls and the delegated listener for
// rendered markup, queues the load handlers, and starts the slot poller.
// ES module.

import { bindProcessRenderedMarkup } from './events.js';
import { onModelConfigChange } from './extract-config.js';
import { closePipelineLabelsModal, fetchPipelineLabels, openPipelineLabelsModal, searchPipelinePlacesDebounced } from './labels-modal.js';
import { loadLegacyDetections, reclassifyLegacyFolders } from './legacy-detections.js';
import { initPipelinePage } from './page-init.js';
import { refreshPipelineUI, schedulePlanRefresh, toggleCard } from './plan.js';
import { toggleSelectAll } from './preview.js';
import {
  closeProcessDialog, deleteProcess, loadSavedProcesses, onPostOptToggle, onProcessSelect, renameProcess,
  saveProcess, saveProcessAsNew, submitProcessDialog, updateAdvancedPipelineOptions,
} from './processes.js';
import { onStartButtonClick, startPipeline } from './run.js';
import { registerPageHooks } from './shared.js';
import { bindSlotPolling } from './slots.js';
import { onCollectionChange, selectSourceMode } from './sources.js';
import { onStageToggle } from './start-gate.js';
// The standalone Classify and Extract step runners. No control on the page
// starts them; this import keeps the file loaded with the rest of the page.
import './steps.js';
import { bindSubjectCounts } from './subject-counts.js';

/**
 * The template's controls name their handlers in `data-process-on="event:name"`
 * instead of inline on*= attributes; an unknown name throws so a typo fails
 * loudly. A handler that reads its control's data attributes gets the element.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
var PROCESS_HANDLERS = {
  // data-card names the stage card the header belongs to.
  toggleCard: function(_event, el) { toggleCard(el.dataset.card || ''); },
  // data-source-mode is 'folders' or 'collection'.
  selectSourceMode: function(_event, el) { selectSourceMode(el.dataset.sourceMode || ''); },
  collectionChange: function() { onCollectionChange(); },
  processSelect: function() { onProcessSelect(); },
  saveProcess: function() { return saveProcess(); },
  saveProcessAsNew: function() { saveProcessAsNew(); },
  renameProcess: function() { renameProcess(); },
  deleteProcess: function() { deleteProcess(); },
  postOptToggle: function() { onPostOptToggle(); },
  // data-stage is the stage whose enable checkbox changed.
  stageToggle: function(_event, el) { onStageToggle(el.dataset.stage || ''); },
  // A stage's enable checkbox sits in its card header: a click on it must not
  // also expand or collapse the card.
  stopPropagation: function(event) { event.stopPropagation(); },
  openLabelsModal: function() { openPipelineLabelsModal(); },
  planRefresh: function() { schedulePlanRefresh(); },
  modelConfigChange: function() { onModelConfigChange(); },
  startOrStopPipeline: function() { return onStartButtonClick(); },
  // The × of a banner hides the banner it sits in.
  dismissBanner: function(_event, el) {
    if (el.parentElement) el.parentElement.style.display = 'none';
  },
  toggleSelectAll: function() { toggleSelectAll(); },
  // A modal's overlay closes it on a click outside the dialog, not inside it.
  processDialogBackdrop: function(event, el) { if (event.target === el) closeProcessDialog(); },
  submitProcessDialog: function(event) { return submitProcessDialog(event); },
  closeProcessDialog: function() { closeProcessDialog(); },
  labelsModalBackdrop: function(event, el) { if (event.target === el) closePipelineLabelsModal(); },
  searchPlaces: function() { searchPipelinePlacesDebounced(); },
  closeLabelsModal: function() { closePipelineLabelsModal(); },
  fetchLabels: function() { return fetchPipelineLabels(); },
};

function bindProcessMarkup() {
  document.querySelectorAll('[data-process-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.processOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = PROCESS_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Process handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

// The native menu's Run Pipeline command (vireo-page-hooks.js).
registerPageHooks({startPipeline: startPipeline});

bindProcessMarkup();
bindProcessRenderedMarkup();

// The load handlers run in this order: page-init, legacy detections, the
// plan, the advanced options, then saved processes.
document.addEventListener('DOMContentLoaded', initPipelinePage);
document.addEventListener('DOMContentLoaded', function() {
  loadLegacyDetections();
  /** @type {HTMLElement} */ (document.getElementById('btnReclassifyLegacy')).addEventListener('click', reclassifyLegacyFolders);
});
// Render the source prompt immediately while page-init is in flight.
document.addEventListener('DOMContentLoaded', refreshPipelineUI);
document.addEventListener('DOMContentLoaded', updateAdvancedPipelineOptions);
window.addEventListener('advancedmodechange', updateAdvancedPipelineOptions);
window.addEventListener('devmodechange', updateAdvancedPipelineOptions);

document.addEventListener('DOMContentLoaded', function() { loadSavedProcesses(null); });

bindSlotPolling();
bindSubjectCounts();
