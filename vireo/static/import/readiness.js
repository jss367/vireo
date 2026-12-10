// Metadata-tool readiness, installation, and repair.
// ES module.

import { updateStartGate } from './form.js';
import { state } from './state.js';

export async function loadImportReadiness() {
  const status = /** @type {HTMLElement} */ (document.getElementById('importExiftoolStatus'));
  const actions = /** @type {HTMLElement} */ (document.getElementById('importExiftoolActions'));
  const advanced = /** @type {HTMLElement} */ (document.getElementById('missingExiftoolAdvanced'));
  const repairSection = /** @type {HTMLElement} */ (document.getElementById('metadataRepairSection'));
  try {
    const resp = await fetch('/api/import/readiness');
    /** @type {ImportReadiness} */ const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || 'readiness check failed');
    const exiftool = data.exiftool || {};
    state.importExiftoolReady = !!exiftool.available;
    state.importExiftoolRequired = data.requires_exiftool !== false;
    status.className = 'dependency-status ' + (state.importExiftoolReady ? 'ok' : 'bad');
    status.textContent = state.importExiftoolReady
      ? 'ExifTool ' + (exiftool.version || '') + ' is ready. Capture dates, GPS, and camera details will be preserved.'
      : 'ExifTool is unavailable. Repair it before importing so photo metadata is preserved.';
    actions.style.display = state.importExiftoolReady ? 'none' : '';
    advanced.style.display = state.importExiftoolReady ? 'none' : '';

    const repairCount = Number(data.metadata_repair_count || 0);
    repairSection.style.display = repairCount ? '' : 'none';
    if (repairCount) {
      /** @type {HTMLElement} */ (document.getElementById('metadataRepairSummary')).textContent =
        repairCount.toLocaleString() + ' existing photo' + (repairCount === 1 ? '' : 's') +
        ' need metadata repair.';
      const repairBtn = /** @type {HTMLButtonElement} */ (document.getElementById('btnRepairMetadata'));
      repairBtn.disabled = !data.metadata_repair_available;
      repairBtn.title = data.metadata_repair_available
        ? '' : (state.importExiftoolReady ? 'Connect the original photo folder first.' : 'Repair ExifTool first.');
    }
  } catch (e) {
    state.importExiftoolReady = null;
    status.className = 'dependency-status bad';
    status.textContent = 'Could not check ExifTool. Vireo will verify it when import starts.';
    actions.style.display = 'none';
    advanced.style.display = 'none';
    repairSection.style.display = 'none';
  }
  updateStartGate();
}

export async function installImportExiftool() {
  const btn = /** @type {HTMLButtonElement} */ (document.getElementById('btnInstallExiftool'));
  const status = /** @type {HTMLElement} */ (document.getElementById('importExiftoolStatus'));
  btn.disabled = true;
  btn.textContent = 'Repairing…';
  try {
    const resp = await fetch('/api/system/install-exiftool', { method: 'POST' });
    /** @type {ImportReadiness} */ const data = await resp.json();
    if (!resp.ok || !data.success) throw new Error(data.error || 'ExifTool repair failed');
    status.textContent = 'ExifTool repaired. Verifying…';
    await loadImportReadiness();
  } catch (e) {
    status.className = 'dependency-status bad';
    status.textContent = String(e instanceof Error ? e.message : e);
  } finally {
    btn.disabled = false;
    btn.textContent = 'Repair ExifTool';
  }
}

export async function startMetadataRepair() {
  const btn = /** @type {HTMLButtonElement} */ (document.getElementById('btnRepairMetadata'));
  const status = /** @type {HTMLElement} */ (document.getElementById('metadataRepairStatus'));
  btn.disabled = true;
  status.textContent = 'Starting repair…';
  try {
    const resp = await fetch('/api/jobs/repair-metadata', { method: 'POST' });
    /** @type {ImportReadiness} */ const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || 'repair failed to start');
    status.innerHTML = 'Repair started for ' + Number(data.photo_count || 0).toLocaleString() +
      ' photos · <a href="/jobs">Open Jobs</a>';
  } catch (e) {
    status.textContent = String(e instanceof Error ? e.message : e);
    btn.disabled = false;
  }
}
