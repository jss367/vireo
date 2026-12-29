import {bindPhotoExport} from './shared.js';
/* Browse: export modal, offline copies, full-resolution preparation. ES module (see
   browse/README.md). */
import {
  VireoExportCollisions, VireoExportJob, VireoExportPresets, VireoFolderBrowser,
  VireoViewPreferences, closeLightbox, isTauri, pickDirectory, safeEventSource,
  safeFetch, showToast,
} from './shared.js';
import { getActiveSelection } from './selection.js';

/* ---------- Export Modal ---------- */
var exportRequestGeneration = 0;
var exportDismissible = true;
export var _exportPhotoIds = /** @type {number[] | null} */ (null);

function setExportControlsBusy(/** @type {boolean} */ busy) {
  /** @type {NodeListOf<HTMLInputElement | HTMLSelectElement | HTMLButtonElement>} */ (document.querySelectorAll('#exportOverlay input, #exportOverlay select, #exportOverlay button')).forEach(function(control) {
    if (control.id === 'exportSubmitBtn' || control.hasAttribute('data-export-cancel')) return;
    if (busy) {
      control.setAttribute('data-export-was-disabled', control.disabled ? '1' : '0');
      control.disabled = true;
    } else if (control.hasAttribute('data-export-was-disabled')) {
      control.disabled = control.getAttribute('data-export-was-disabled') === '1';
      control.removeAttribute('data-export-was-disabled');
    }
  });
}

function setExportDismissible(/** @type {boolean} */ dismissible) {
  exportDismissible = dismissible;
  /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll('#exportOverlay [data-export-cancel]')).forEach(function(control) {
    control.disabled = !dismissible;
  });
}

/* A history entry pins the chosen version, even when exporting it from Browse. */
/** @type {{id:string, revision:string}|null} */
let exportVersion = null;

/** @param {number[]} [photoIds] @param {import('../export-history/panel.js').ExportRecord} [previous] */
export function openExportModal(photoIds, previous) {
  var activeIds = Array.isArray(photoIds) ? photoIds.slice() : getActiveSelection();
  if (activeIds.length === 0) return;
  if (previous?.version && !previous.version_revision) throw new Error('Refresh the history to check this version.');
  exportRequestGeneration++;
  VireoExportCollisions.reset();
  setExportControlsBusy(false);
  setExportDismissible(true);
  // Snapshot the requested photos for the lifetime of the modal. In
  // particular, the lightbox menu exports the displayed photo even when the
  // Browse grid has a different single- or multi-photo selection behind it.
  _exportPhotoIds = activeIds;
  exportVersion = previous?.version && previous.version_revision ?
    {id:previous.version.id,revision:previous.version_revision} : null;
  const title = /** @type {HTMLElement} */ (document.getElementById('exportTitle'));
  title.textContent = previous ? 'Re-export · ' + (previous.version?.name || 'Current edit') : 'Export Photos';
  /** @type {HTMLButtonElement} */ (document.getElementById('exportSubmitBtn')).textContent = 'Export ' + activeIds.length + ' photo' + (activeIds.length === 1 ? '' : 's');
  /** @type {HTMLButtonElement} */ (document.getElementById('exportSubmitBtn')).disabled = false;
  /** @type {HTMLSelectElement} */ (document.getElementById('exportPreset')).value = 'original-jpg';
  applyExportPreset('original-jpg');
  /** @type {HTMLInputElement} */ (document.getElementById('exportTemplate')).value = '{original}';
  /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('.export-metadata-option input')).forEach(function(input) {
    input.checked = false;
    // The shared markup also runs in Edit, where only the preset persists.
    if (input.dataset.browsePreference) {
      input.dataset.viewPreference = 'vireo.browse.export.metadata.' + input.dataset.browsePreference;
    }
  });
  /** @type {HTMLInputElement} */ (document.getElementById('exportDest')).value = '';
  /** @type {HTMLInputElement} */ (document.getElementById('exportSubfolder')).checked = false;
  /** @type {HTMLInputElement} */ (document.getElementById('exportSubfolderName')).value = 'exported';
  VireoExportPresets.migrateExportCaptureDateTimePreference();
  VireoViewPreferences.restoreAll(/** @type {HTMLElement} */ (document.getElementById('exportOverlay')));
  /** @type {HTMLElement} */ (document.getElementById('exportOverlay')).classList.add('open');
  // Re-applies the last-used preset (saved or built-in) over the defaults
  // and view preferences restored above; async but near-instant locally.
  VireoExportPresets.modalOpened(previous);
  bindPhotoExport(buildExportPreflightRequest, () => {
    closeExportModal();
    showToast('Google Photos upload started. Follow progress in Jobs.', 'info');
  });
  updateExportPreview();
}

// The shared menu uses this hook for photo export. The generic
// openExportModal can mean something else, such as exporting Life List data.
export function openPhotoExportModal(/** @type {number[]} */ photoIds) {
  if (/** @type {HTMLElement} */ (document.getElementById('lightboxOverlay')).classList.contains('active')) {
    closeLightbox();
  }
  openExportModal(photoIds);
}

export function selectedExportMetadataFields() {
  return Array.from(document.querySelectorAll(/** @type {'input'} */ ('#exportOverlay .export-metadata-option input:checked')))
    .map(function(input) { return input.value; });
}

export function closeExportModal() {
  if (!exportDismissible) return;
  exportRequestGeneration++;
  VireoExportCollisions.reset();
  setExportControlsBusy(false);
  /** @type {HTMLElement} */ (document.getElementById('exportOverlay')).classList.remove('open');
  _exportPhotoIds = null;
  exportVersion = null;
}

export const exportFolderBrowser = new VireoFolderBrowser({
  overlayId: 'folderBrowser',
  defaultMode: 'destination',
  modes: {
    panorama: {
      title: 'Choose Output Folder',
      multiple: false,
      showCounts: false,
      startPath: function() { return /** @type {HTMLInputElement} */ (document.getElementById('panoramaDestination')).value.trim(); },
      onSelect: function(/** @type {string} */ path) { /** @type {HTMLInputElement} */ (document.getElementById('panoramaDestination')).value = path; },
    },
    destination: {
      title: 'Select Export Folder',
      multiple: false,
      showCounts: false,
      startPath: function() {
        return /** @type {HTMLInputElement} */ (document.getElementById('exportDest')).value.trim();
      },
      onSelect: function(/** @type {string} */ path) {
        /** @type {HTMLInputElement} */ (document.getElementById('exportDest')).value = path;
        VireoExportPresets.markCustom();
        VireoExportCollisions.schedule();
      },
    },
  },
});

export async function browseForExportDestination() {
  var destination = /** @type {HTMLInputElement} */ (document.getElementById('exportDest'));
  var seqBeforePicker = exportFolderBrowser.sequence;
  var result;
  try {
    result = await pickDirectory('Select export folder', {
      defaultPath: destination.value.trim() || undefined,
    });
  } catch (error) {
    console.error('Could not open native export folder picker:', error);
    exportFolderBrowser.open('destination');
    return;
  }
  if (result) {
    destination.value = Array.isArray(result) ? result[0] : result;
    VireoExportPresets.markCustom();
    VireoExportCollisions.schedule();
    return;
  }
  if (isTauri()) return;
  if (exportFolderBrowser.sequence !== seqBeforePicker) {
    exportFolderBrowser.open('destination', {skipInitialBrowse: true});
    return;
  }
  exportFolderBrowser.open('destination');
}

export function insertTemplateVar(/** @type {string} */ v) {
  var input = /** @type {HTMLInputElement} */ (document.getElementById('exportTemplate'));
  var start = input.selectionStart || 0;
  var end = input.selectionEnd || 0;
  var val = input.value;
  input.value = val.substring(0, start) + v + val.substring(end);
  input.selectionStart = input.selectionEnd = start + v.length;
  input.focus();
  VireoExportPresets.markCustom();
  updateExportPreview();
}

export function updateExportFormatControls() {
  var isJpeg = /** @type {HTMLSelectElement} */ (document.getElementById('exportFormat')).value === 'jpg';
  /** @type {HTMLElement} */ (document.getElementById('exportQualityLabel')).style.display = isJpeg ? 'block' : 'none';
  /** @type {HTMLElement} */ (document.getElementById('exportQualityRow')).style.display = isJpeg ? 'flex' : 'none';
}

export function applyExportPreset(/** @type {string} */ preset) {
  if (preset === 'custom') return;
  VireoExportPresets.applyBuiltin(preset);
  updateExportFormatControls();
  updateExportPreview();
}

export function markExportCustom() {
  /** @type {HTMLSelectElement} */ (document.getElementById('exportPreset')).value = 'custom';
}

// Presets and inserted template variables change controls without input events.
export const updateExportPreview = VireoExportCollisions.schedule;

// The preset dropdown's change handling (built-in and saved presets) lives
// in the shared vireo-export-presets.js module.

/** @type {HTMLSelectElement} */ (document.getElementById('exportFormat')).addEventListener('change', function() {
  markExportCustom();
  updateExportFormatControls();
});

/** @type {HTMLSelectElement} */ (document.getElementById('exportResize')).addEventListener('change', function() {
  markExportCustom();
  /** @type {HTMLInputElement} */ (document.getElementById('exportResizeCustom')).style.display =
    this.value === 'custom' ? 'block' : 'none';
});

/** @type {HTMLInputElement} */ (document.getElementById('exportQuality')).addEventListener('input', function() {
  markExportCustom();
  /** @type {HTMLElement} */ (document.getElementById('exportQualityVal')).textContent = this.value;
});

// The settings that decide where each file lands and what it is called:
// everything the filename-collision preflight needs.
/** @returns {BrowseExportRequest | null} */
export function buildExportPreflightRequest() {
  var activeIds = (_exportPhotoIds || getActiveSelection()).slice();
  if (activeIds.length === 0) return null;
  var resizeSelect = /** @type {HTMLSelectElement} */ (document.getElementById('exportResize')).value;
  var maxSize = null;
  if (resizeSelect === 'custom') {
    maxSize = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('exportResizeCustom')).value) || null;
  } else if (resizeSelect) {
    maxSize = parseInt(resizeSelect);
  }
  return {
    photo_ids: activeIds,
    version_id: exportVersion?.id, version_revision: exportVersion?.revision,
    metadata_fields: selectedExportMetadataFields(),
    destination: /** @type {HTMLInputElement} */ (document.getElementById('exportDest')).value.trim(),
    export_to_subfolder: /** @type {HTMLInputElement} */ (document.getElementById('exportSubfolder')).checked,
    subfolder_name: VireoExportPresets.subfolderName(),
    naming_template: /** @type {HTMLInputElement} */ (document.getElementById('exportTemplate')).value || '{original}',
    max_size: maxSize,
    format: /** @type {HTMLSelectElement} */ (document.getElementById('exportFormat')).value || 'jpg',
  };
}

export async function startExport() {
  var requestGeneration = ++exportRequestGeneration;
  var exportRequest = buildExportPreflightRequest();
  if (!exportRequest) return;
  exportRequest.preset_name = VireoExportPresets.selectedSavedName();
  exportRequest.quality = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('exportQuality')).value) || 92;
  exportRequest.reveal_after_export = /** @type {HTMLInputElement} */ (document.getElementById('exportRevealAfter')).checked;

  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('exportSubmitBtn'));
  var count = exportRequest.photo_ids.length;
  var buttonLabel = 'Export ' + count + ' photo' + (count === 1 ? '' : 's');
  btn.disabled = true;
  btn.textContent = 'Checking filenames…';
  setExportControlsBusy(true);
  VireoExportCollisions.cancelPending();

  var preflight;
  try {
    preflight = await safeFetch('/api/jobs/export/preflight', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(exportRequest),
    }, {toast: false});
  } catch (err) {
    if (requestGeneration !== exportRequestGeneration) return;
    showToast('Export check failed: ' + (err instanceof Error ? err.message : String(err)), 'error');
    setExportControlsBusy(false);
    btn.disabled = false;
    btn.textContent = buttonLabel;
    return;
  }
  if (requestGeneration !== exportRequestGeneration ||
      !/** @type {HTMLElement} */ (document.getElementById('exportOverlay')).classList.contains('open')) return;
  if (preflight.error) {
    showToast('Export check failed: ' + preflight.error, 'error');
    setExportControlsBusy(false);
    btn.disabled = false;
    btn.textContent = buttonLabel;
    return;
  }
  // Numbered names the notice did not already show stop the export here so
  // the user reads them first; clicking Export again accepts them.
  if (!VireoExportCollisions.acknowledged(preflight)) {
    setExportControlsBusy(false);
    btn.disabled = false;
    btn.textContent = buttonLabel;
    return;
  }

  try {
    btn.textContent = 'Starting export…';
    setExportDismissible(false);
    var data = await safeFetch('/api/jobs/export', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(exportRequest),
    });
    if (requestGeneration !== exportRequestGeneration ||
        !/** @type {HTMLElement} */ (document.getElementById('exportOverlay')).classList.contains('open')) return;
    if (data.error) {
      setExportDismissible(true);
      showToast('Export error: ' + data.error, 'error');
      setExportControlsBusy(false);
      btn.disabled = false;
      btn.textContent = buttonLabel;
      return;
    }
    setExportDismissible(true);
    closeExportModal();
    showToast('Export started (' + count + ' photo' + (count === 1 ? '' : 's') + ')', 'info');
    VireoExportJob.watch(data.job_id);
  } catch(err) {
    if (requestGeneration !== exportRequestGeneration) return;
    setExportDismissible(true);
    showToast('Export failed: ' + (err instanceof Error ? err.message : String(err)), 'error');
    setExportControlsBusy(false);
    btn.disabled = false;
    btn.textContent = buttonLabel;
  }
}

export async function makeAvailableOffline(/** @type {number[]} */ activeIds) {
  if (activeIds.length === 0) return;
  try {
    var data = await safeFetch('/api/jobs/offline-cache', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: activeIds}),
    });
    if (data.error) {
      showToast('Offline cache error: ' + data.error, 'error');
      return;
    }
    showToast(
      'Offline caching started (' + activeIds.length + ' photo' +
        (activeIds.length === 1 ? '' : 's') + ')',
      'info'
    );
  } catch(err) {
    showToast('Offline cache failed: ' + (err instanceof Error ? err.message : String(err)), 'error');
  }
}

export var _prepareFullResolutionJobId = /** @type {string | null} */ (null);

function _setPrepareFullResolutionButton(/** @type {boolean} */ running, /** @type {number | undefined} */ current = undefined, /** @type {number | undefined} */ total = undefined) {
  var btn = /** @type {HTMLButtonElement | null} */ (document.getElementById('prepareFullResolutionBtn'));
  if (!btn) return;
  btn.disabled = !!running;
  if (running && current != null && total) {
    btn.textContent = 'Preparing ' + current + '/' + total;
  } else if (running) {
    btn.textContent = 'Preparing…';
  } else {
    btn.textContent = 'Prepare full-resolution files';
  }
}

/** @param {number[]} photoIds @param {string} [preparationToken] */
export async function prepareFullResolutionSelection(photoIds, preparationToken) {
  var activeIds = Array.isArray(photoIds) ? photoIds.slice() : getActiveSelection();
  if (!activeIds.length || _prepareFullResolutionJobId) return;
  _setPrepareFullResolutionButton(true);
  try {
    var data = await safeFetch('/api/jobs/prepare-full-resolution', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: activeIds, preparation_token: preparationToken}),
    }, {toast: false});
    _prepareFullResolutionJobId = data.job_id;
    showToast(
      'Preparing ' + activeIds.length.toLocaleString() +
      ' photo' + (activeIds.length === 1 ? '' : 's') +
      ' for full-resolution inspection…',
      'info'
    );
    safeEventSource('/api/jobs/' + data.job_id + '/stream', {
      onProgress: function(progress) {
        _setPrepareFullResolutionButton(
          true, progress.current || 0, progress.total || activeIds.length
        );
      },
      onComplete: function(done) {
        _prepareFullResolutionJobId = null;
        _setPrepareFullResolutionButton(false);
        var result = done.result || {};
        if (done.status === 'cancelled') {
          showToast('Full-resolution preparation was stopped.', 'error');
          return;
        }
        if (done.status === 'failed' && !done.result) {
          var errors = done.errors || [];
          var failureMessage = errors.length
            ? errors[0]
            : 'The preparation job ended before producing a result.';
          showToast(
            'Full-resolution preparation failed: ' + failureMessage,
            'error'
          );
          return;
        }
        var ready = result.ready || 0;
        var failed = result.failed || 0;
        var copied = result.copied || 0;
        var summary = ready.toLocaleString() + ' ready';
        if (copied) summary += ', ' + copied.toLocaleString() + ' copied locally';
        var skippedDeleted = result.skipped_deleted || 0;
        if (skippedDeleted) {
          summary += ', ' + skippedDeleted.toLocaleString() + ' skipped (deleted during preparation)';
        }
        if (failed) summary += ', ' + failed.toLocaleString() + ' failed';
        showToast(
          'Full-resolution preparation complete: ' + summary,
          failed ? 'error' : 'success'
        );
        window.dispatchEvent(new CustomEvent('vireo-job-done', {
          detail: {job_id: data.job_id}
        }));
      },
      onError: function() {
        _prepareFullResolutionJobId = null;
        _setPrepareFullResolutionButton(false);
      },
    });
  } catch(err) {
    _prepareFullResolutionJobId = null;
    _setPrepareFullResolutionButton(false);
    showToast(
      'Could not start full-resolution preparation: ' + (err instanceof Error ? err.message : String(err)),
      'error'
    );
  }
}

// Close on overlay click
/** @type {HTMLElement} */ (document.getElementById('exportOverlay')).addEventListener('click', function(e) {
  if (e.target === this) closeExportModal();
});
