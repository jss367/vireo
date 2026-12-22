import {sourceRequest} from './source.js';
// The workspace export dialog, its folder picker, and the job.

import { publishFolderBrowser, state } from './state.js';
import { jobLink, hasPickDirectory, isTauriApp, pickDirectory, safeFetch, showToast } from './shared.js';

/** @type {WorkspaceExportPreview | null} */
let workspacePreview = null;
let previewSequence = 0;

export function renderWorkspaceSummary() {
  const data = workspacePreview;
  if (!data) return;
  const destination = /** @type {HTMLInputElement} */ (document.getElementById('siteExportDest')).value.trim();
  const include = /** @type {HTMLInputElement} */ (document.getElementById('siteExportLocations')).checked;
  const mb = data.estimated_jpeg_bytes / 1e6;
  const size = mb >= 1000 ? (mb / 1000).toFixed(1) + ' GB' : Math.ceil(mb) + ' MB';
  const summary = /** @type {HTMLElement} */ (document.getElementById('siteExportSummary'));
  summary.textContent = data.photo_count + (data.photo_count === 1 ? ' photo' : ' photos') + ' · ' +
    data.album_count + (data.album_count === 1 ? ' album' : ' albums') + ' · About ' + size + ' of JPEGs' +
    (data.unknown_dimensions ? ' (assuming 24 MP for ' + data.unknown_dimensions + ' with unknown dimensions)' : '') +
    '. Destination: ' + (destination || 'Choose a folder') + '. ' +
    data.gps_count + ' of ' + data.photo_count + ' with GPS. ' +
    (include ? 'Anyone with the folder can read place keywords and full GPS coordinates.'
      : 'Place keywords and GPS omitted.');
}

async function previewWorkspace() {
  const sequence = ++previewSequence;
  const submit = /** @type {HTMLButtonElement} */ (document.getElementById('siteExportSubmit'));
  const summary = /** @type {HTMLElement} */ (document.getElementById('siteExportSummary'));
  workspacePreview = null;
  submit.disabled = true;
  summary.textContent = 'Counting photos in this view…';
  try {
    /** @type {WorkspaceExportPreview} */
    const result = await safeFetch('/api/jobs/export-site/preflight', {method: 'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(sourceRequest())});
    if (sequence !== previewSequence) return;
    workspacePreview = result;
    renderWorkspaceSummary();
    submit.disabled = !result.photo_count;
  } catch {
    if (sequence === previewSequence) summary.textContent = 'Could not count photos in this view. Reopen this dialog to try again.';
  }
}

export function openSiteExportModal() {
  void previewWorkspace();
  /** @type {HTMLElement} */ (document.getElementById('siteExportStatus')).textContent = '';
  /** @type {HTMLElement} */ (document.getElementById('siteExportModal')).classList.add('open');
  /** @type {HTMLInputElement} */ (document.getElementById('siteExportDest')).focus();
}

export function closeSiteExportModal() {
  if (!state.siteExportStarting) /** @type {HTMLElement} */ (document.getElementById('siteExportModal')).classList.remove('open');
}

export async function browseSiteExportDest() {
  var input = /** @type {HTMLInputElement} */ (document.getElementById('siteExportDest'));
  if (hasPickDirectory()) {
    var sequence = publishFolderBrowser().sequence;
    try {
      var selected = await pickDirectory('Select Site Export Folder', {
        defaultPath: input.value.trim() || undefined,
      });
      if (selected) {
        input.value = Array.isArray(selected) ? selected[0] || '' : selected;
        renderWorkspaceSummary();
        return;
      }
      if (isTauriApp()) return;
      if (publishFolderBrowser().sequence !== sequence) {
        publishFolderBrowser().open('siteExport', {skipInitialBrowse: true});
        return;
      }
    } catch (error) {
      console.error('Could not open site export folder picker:', error);
    }
  }
  publishFolderBrowser().open('siteExport');
}

export async function startSiteExport() {
  if (state.siteExportStarting || !workspacePreview) return;
  var status = /** @type {HTMLElement} */ (document.getElementById('siteExportStatus'));
  var destination = /** @type {HTMLInputElement} */ (document.getElementById('siteExportDest')).value.trim();
  if (!destination) {
    status.textContent = 'Destination folder is required.';
    return;
  }
  var includeLocations = /** @type {HTMLInputElement} */ (document.getElementById('siteExportLocations')).checked;
  state.siteExportStarting = true;
  var controls = document.querySelectorAll(/** @type {'input'} */ ('#siteExportModal input, #siteExportModal button'));
  controls.forEach(function(control) { control.disabled = true; });
  status.textContent = 'Starting site export…';
  const started = Date.now();
  jobLink('siteExportCheckJob', 'export-site');
  try {
    /** @type {{job_id: string}} */ const receipt = await safeFetch('/api/jobs/export-site', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({...sourceRequest(),source_token:workspacePreview.source_token,destination: destination, include_locations: includeLocations}),
    });
    if (!receipt?.job_id) throw new Error('Missing job id.');
    jobLink('siteExportJobLink', 'export-site', receipt.job_id);
    state.siteExportStarting = false;
    closeSiteExportModal();
    if (typeof showToast === 'function') showToast('Site export started. Follow progress in Jobs.', 'info');
  } catch (error) {
    const code = Number(/** @type {{status?: number}} */ (error)?.status);
    if (code >= 400 && code < 500 && code !== 408) {
      status.textContent = 'Could not start site export: ' + (error instanceof Error ? error.message : String(error));
    } else {
      status.textContent = 'Could not confirm the export started. Check Jobs before trying again.';
      jobLink('siteExportCheckJob', 'export-site', null, started);
      jobLink('siteExportJobLink', 'export-site', null, started);
    }
  } finally {
    state.siteExportStarting = false;
    controls.forEach(function(control) { control.disabled = false; });
  }
}

export function bindSiteExportEscape() {
  document.getElementById('siteExportDest')?.addEventListener('input', renderWorkspaceSummary);
  document.getElementById('siteExportLocations')?.addEventListener('change', renderWorkspaceSummary);
  document.addEventListener('keydown', function(event) {
    if (event.key === 'Escape' && !/** @type {HTMLElement} */ (document.getElementById('folderBrowser')).classList.contains('open')) {
      closeSiteExportModal();
    }
  });
}
