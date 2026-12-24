// Native folder pickers and the shared folder-browser integration.
// ES module.

import { showError } from './form.js';
import { createFolderBrowser, hasPickDirectory, isTauri, pickDirectory } from './shared.js';
import { addSourcePath, selectedSourceCountOptions } from './sources.js';

// The page's one folder browser, built by createImportFolderBrowser() when
// boot.js starts the page.
/** @type {VireoFolderBrowser} */ let importFolderBrowser;

export async function browseForSource() {
  if (hasPickDirectory()) {
    const seqBeforePicker = importFolderBrowser.sequence;
    let result;
    try {
      result = await pickDirectory('Select source folders', { multiple: true });
    } catch {
      return openImportFolderBrowser('source');
    }
    if (result) {
      const paths = Array.isArray(result) ? result : [result];
      paths.forEach(addSourcePath);
      return;
    }
    if (isTauri()) return;
    if (importFolderBrowser.sequence !== seqBeforePicker) {
      openImportFolderBrowser('source', { skipInitialBrowse: true });
      return;
    }
  }
  openImportFolderBrowser('source');
}

export async function browseForDestination() {
  if (hasPickDirectory()) {
    const seqBeforePicker = importFolderBrowser.sequence;
    let result;
    try {
      result = await pickDirectory('Select archive folder');
    } catch {
      return openImportFolderBrowser('destination');
    }
    if (result) {
      const path = Array.isArray(result) ? result[0] : result;
      if (path) {
        const destination = /** @type {HTMLInputElement} */ (document.getElementById('destInput'));
        destination.value = path;
        // Notify destInput listeners (dest-structure invalidation, NAS-move
        // row) exactly like a manual edit would — matches
        // selectRecentDestination().
        destination.dispatchEvent(new Event('input', { bubbles: true }));
      }
      return;
    }
    if (isTauri()) return;
    if (importFolderBrowser.sequence !== seqBeforePicker) {
      openImportFolderBrowser('destination', { skipInitialBrowse: true });
      return;
    }
  }
  openImportFolderBrowser('destination');
}

export function createImportFolderBrowser() {
  importFolderBrowser = createFolderBrowser({
    overlayId: 'folderBrowser',
    defaultMode: 'source',
    onError: (message) => showError(message),
    modes: {
      source: {
        title: 'Select Source Folders',
        multiple: true,
        showCounts: true,
        fileTypes: () => selectedSourceCountOptions().file_types,
        startPath: '',
        onSelect: (paths) => paths.forEach(addSourcePath),
      },
      destination: {
        title: 'Select Destination Folder',
        multiple: false,
        showCounts: false,
        startPath: () => (/** @type {HTMLInputElement} */ (document.getElementById('destInput')).value || '').trim(),
        onSelect: (path) => {
          const destination = /** @type {HTMLInputElement} */ (document.getElementById('destInput'));
          destination.value = path;
          // Notify destination-preview listeners exactly like a manual edit.
          destination.dispatchEvent(new Event('input', { bubbles: true }));
        },
      },
    },
  });
}

// Open the shared folder browser in the page's source or destination mode.
/** @param {string} mode @param {ImportFolderBrowserOptions} opts */
function openImportFolderBrowser(mode, opts = {}) {
  importFolderBrowser.open(mode === 'destination' ? 'destination' : 'source', opts);
}

// Navigate the open folder browser to a path.
/** @param {string} path */
export function browseImportFolderTo(path) {
  return importFolderBrowser.browse(path);
}
