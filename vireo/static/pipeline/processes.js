// The saved process controls are shared with the Library preview.
import { refreshPipelineUI, schedulePlanRefresh } from './plan.js';
import { updateStartButton } from './start-gate.js';
import { processEditor } from './shared.js';

processEditor.connect({
  changed() {
    updateStartButton();
    refreshPipelineUI();
    schedulePlanRefresh();
  },
});

export const {
  closeProcessDialog, deleteProcess, loadSavedProcesses, markProcessModified,
  onPostOptToggle, onProcessSelect, renameProcess, saveProcess, saveProcessAsNew,
  submitProcessDialog, updateAdvancedPipelineOptions,
} = processEditor;
