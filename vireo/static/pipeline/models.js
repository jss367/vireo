// Load the shared classifier picker and keep the standalone plan up to date.
import { schedulePlanRefresh } from './plan.js';
import { updateReadiness } from './readiness.js';
import { processEditor, safeFetch } from './shared.js';

const {models} = processEditor;
export const {selectedModelIds, applySavedModels, updateLabelsPickerState, getSelectedLabelFiles} = models;
models.connect(() => {
  updateReadiness();
  schedulePlanRefresh();
}, processEditor.markProcessModified);

/** Say why a picker has no choices. A picker that already lists some keeps them.
 * @param {string} pickerId @param {string} message */
export function reportPickerFailure(pickerId, message) {
  var picker = /** @type {HTMLElement} */ (document.getElementById(pickerId));
  if (!picker.childElementCount) picker.textContent = message;
}

export async function loadModels() {
  try {
    models.renderModels(await safeFetch('/api/models'));
    updateReadiness();
  } catch(e) {
    reportPickerFailure('modelPicker', 'Could not load the models. Reload the page to try again.');
  }
}
