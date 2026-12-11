// Delegated listeners for the markup the page renders after load: the theme
// picker, the card-field checkboxes, the darktable status panel, the two model
// lists, the species lists, the place dropdown, the taxonomy panel, the saved
// scan folders and the schema-driven Advanced rows. The rendered markup names
// its action in a data attribute and each container gets one listener here, so
// a re-render needs no rebinding.
// ES module.

import { onSchemaInputChange, onSchemaListChange, resetSchemaSetting } from './all-settings.js';
import { saveConfig } from './config.js';
import {
  deleteLabelSet, downloadTaxonomy, selectPlace, updateActiveLabels,
} from './labels.js';
import { removeScanRoot } from './maintenance.js';
import {
  deletePipelineModel, downloadModel, downloadPipelineModel, removeModel, setActiveModel, verifyAllModels,
} from './models.js';
import { loadThemePicker } from './page.js';
import { setTheme } from './shared.js';
import { downloadDarktable, loadDarktableStatus } from './system-tools.js';

/**
 * Listen on a container for an event from the markup rendered inside it. The
 * handler gets the nearest element matching `selector` that the event started
 * in; an event from anywhere else in the container is ignored.
 *
 * @param {string} containerId @param {string} type @param {string} selector
 * @param {(element: HTMLElement, event: Event) => unknown} handler
 */
function delegate(containerId, type, selector, handler) {
  var container = document.getElementById(containerId);
  if (!container) return;
  container.addEventListener(type, function(event) {
    var target = event.target instanceof Element ? event.target.closest(selector) : null;
    if (target instanceof HTMLElement && container?.contains(target)) handler(target, event);
  });
}

function bindModelLists() {
  // The processing models table (loadPipelineModels).
  delegate('pipelineModelsContainer', 'click', '[data-pipeline-model-action]', function(button) {
    var id = button.dataset.modelId || '';
    if (button.dataset.pipelineModelAction === 'delete') deletePipelineModel(id, button.dataset.modelName || '');
    else downloadPipelineModel(id, /** @type {HTMLButtonElement} */ (button));
  });
  // The species identification model cards (loadModels).
  delegate('modelsContent', 'click', '[data-model-action]', function(button) {
    var id = button.dataset.modelId || '';
    var action = button.dataset.modelAction;
    if (action === 'download') downloadModel(id);
    else if (action === 'verify-all') verifyAllModels();
    else if (action === 'activate') setActiveModel(id);
    else if (action === 'remove') removeModel(id);
  });
}

function bindSpeciesLists() {
  delegate('labelsContent', 'change', '.label-active-cb', function() { updateActiveLabels(); });
  delegate('labelsContent', 'click', '[data-label-action="delete"]', function(button) {
    deleteLabelSet(button.dataset.labelPath || '', button.dataset.labelName || '');
  });
  // A place row is highlighted while the pointer is over it.
  delegate('placeDropdown', 'mouseover', '[data-place-id]', function(row) {
    row.style.background = 'var(--bg-tertiary)';
  });
  delegate('placeDropdown', 'mouseout', '[data-place-id]', function(row) { row.style.background = ''; });
  delegate('placeDropdown', 'click', '[data-place-id]', function(row) {
    selectPlace(row.dataset.placeId || '', row.dataset.placeName || '');
  });
  delegate('taxonomyContent', 'click', '[data-taxonomy-action="download"]', function() { downloadTaxonomy(); });
}

// The Advanced rows (renderSettingRow). A typed field (number, secret, text)
// is marked dirty while it holds unsaved typing, saves on `change`, and is
// clean again once it saves or loses focus; a checkbox or a select saves on
// `change` alone.
function bindSchemaRows() {
  var typed = 'input[data-input-key]:not([type="checkbox"])';
  delegate('allSettingsCategories', 'input', typed, function(input) { input.dataset.dirty = '1'; });
  delegate('allSettingsCategories', 'change', '[data-input-key]', function(control) {
    if (control.matches(typed)) delete control.dataset.dirty;
    onSchemaInputChange(/** @type {HTMLInputElement|HTMLSelectElement} */ (control), true);
  });
  delegate('allSettingsCategories', 'focusout', typed, function(input) { delete input.dataset.dirty; });
  delegate('allSettingsCategories', 'change', '[data-list-key]', function(checkbox) {
    onSchemaListChange(checkbox.dataset.listKey || '');
  });
  delegate('allSettingsCategories', 'click', '[data-setting-reset]', function(button) {
    resetSchemaSetting(button.dataset.settingReset || '');
  });
}

/** Bind the delegated listeners for everything the page renders after load. */
export function bindSettingsRenderedMarkup() {
  delegate('themePicker', 'click', '[data-theme-id]', function(button) {
    setTheme(button.dataset.themeId || '');
    loadThemePicker();
  });
  delegate('cfgCardFieldsContainer', 'change', 'input[type="checkbox"]', function() { saveConfig(); });
  delegate('darktableStatus', 'click', '[data-darktable-action]', function(button) {
    if (button.dataset.darktableAction === 'download') downloadDarktable();
    else loadDarktableStatus();
  });
  delegate('scanRootsContent', 'click', '[data-scan-root-index]', function(button) {
    removeScanRoot(Number(button.dataset.scanRootIndex));
  });
  bindModelLists();
  bindSpeciesLists();
  bindSchemaRows();
}
