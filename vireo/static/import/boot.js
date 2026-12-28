// Page startup: the module the template loads. Binds the template's
// data-import-on controls, builds the folder browser, binds the return/mode
// and recovery listeners, then runs page initialization.
// ES module.

import { bindAfterImportEvents, updateAfterMoveUI } from './after-import.js';
import {
  onImportDestModeChange, updateDestinationModeHint, updateFolderTemplateControls, updateRemoteDestPreview,
} from './destinations.js';
import { browseForDestination, browseForSource, createImportFolderBrowser } from './folder-browser.js';
import {
  addImportTagFromInput, handleImportTagKeydown, updateFileTypeControls, updateImportMode, updateStartGate,
} from './form.js';
import { bindImportRecoveryRefresh, checkImportSpace, retryFailedImport, startImport } from './jobs.js';
import { initImportPage } from './loading.js';
import { onHideDuplicatesToggle } from './preview-grid.js';
import { clearScheduledImportPreview, previewImport } from './preview.js';
import { cancelImportLocations } from './locations.js';
import { continuePartsImport } from './parts.js';
import { state } from './state.js';
import { installImportExiftool, startMetadataRepair } from './readiness.js';
import { openCardCleanupPage } from './results.js';
import { addSource, refreshSourceCounts } from './sources.js';

/**
 * The template's controls name their handlers in `data-import-on="event:name"`
 * instead of inline on*= attributes; an unknown name throws so a typo fails
 * loudly. A handler that reads its control's data attributes gets the element.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
const IMPORT_HANDLERS = {
  installImportExiftool: () => installImportExiftool(),
  startMetadataRepair: () => startMetadataRepair(),
  updateImportMode: () => updateImportMode(),
  browseForSource: () => browseForSource(),
  // Enter in the source field adds the typed folder.
  sourceInputKeydown: (event) => {
    if (/** @type {KeyboardEvent} */ (event).key === 'Enter') { event.preventDefault(); addSource(); }
  },
  addSource: () => addSource(),
  refreshSourceCounts: () => refreshSourceCounts(),
  fileTypePresetChange: () => { updateFileTypeControls(); refreshSourceCounts(); },
  handleImportTagKeydown: (event) => handleImportTagKeydown(/** @type {KeyboardEvent} */ (event)),
  addImportTagFromInput: () => addImportTagFromInput(),
  updateStartGate: () => updateStartGate(),
  onImportDestModeChange: () => onImportDestModeChange(),
  browseForDestination: () => browseForDestination(),
  updateRemoteDestPreview: () => updateRemoteDestPreview(),
  updateFolderTemplateControls: () => updateFolderTemplateControls(),
  updateAfterMoveUI: () => updateAfterMoveUI(),
  updateDestinationModeHint: () => updateDestinationModeHint(),
  previewImport: () => previewImport(),
  onHideDuplicatesToggle: () => onHideDuplicatesToggle(),
  openCardCleanupPage: () => openCardCleanupPage(),
  // data-import-retry="direct" retries the failed files straight to the NAS.
  retryFailedImport: (_event, el) => (el.dataset.importRetry === 'direct' ? retryFailedImport(true) : retryFailedImport()),
  checkImportSpace: () => checkImportSpace(),
  continuePartsImport: () => continuePartsImport(),
  startImport: () => startImport(),
};

window.addEventListener('pagehide', event => {
  if (event.persisted) return;
  clearScheduledImportPreview();
  state.importPreviewAbort?.abort();
  cancelImportLocations();
});

function bindImportMarkup() {
  if (document.documentElement.dataset.libraryMode) {
    document.getElementById('importOwnership')?.removeAttribute('open');
  }
  document.querySelectorAll('[data-import-on]').forEach((node) => {
    const el = /** @type {HTMLElement} */ (node);
    (el.dataset.importOn || '').split(/\s+/).filter(Boolean).forEach((spec) => {
      const parts = spec.split(':');
      const handler = IMPORT_HANDLERS[parts[1] || ''];
      if (!handler) throw new Error('Unknown Import handler: ' + spec);
      el.addEventListener(parts[0] || '', (event) => { handler(event, el); });
    });
  });
}

// The markup's handlers are bound first, so a control's own handler runs
// before the listeners initImportPage() adds to the same control.
bindImportMarkup();

// Setup order: folder browser, return/mode listeners, then page init.
createImportFolderBrowser();
bindAfterImportEvents();
bindImportRecoveryRefresh();
initImportPage();
