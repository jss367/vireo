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

export async function loadModels() {
  try {
    models.renderModels(await safeFetch('/api/models', {}, {toast:false}));
    updateReadiness();
  } catch(e) {}
}
