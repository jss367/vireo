// Initial configuration, form wiring, library defaults, and deep-link dispatch.
// ES module.

import { initAfterImportProcess } from './after-import.js';
import {
  loadImportRemoteTargets, renderRecentDestinations, restoreImportDestination, setFolderTemplate,
  wireDestStructureInvalidation,
} from './destinations.js';
import { browseForSource } from './folder-browser.js';
import { updateImportMode } from './form.js';
import { initNewImagesImport } from './new-images.js';
import { loadImportReadiness } from './readiness.js';
import { wireImportSelectAll } from './selection.js';
import { loadOrphanedStaging } from './staging.js';

export async function initImportPage() {
  // Install destination-structure invalidation before the first await —
  // the form controls it listens on are all static template markup, so
  // they're already in the DOM. Wiring after the /api/volumes,
  // /api/config, and /api/catalog fetches would leave a gap
  // where a user can render a preview and then edit the destination,
  // template, or file-type controls without the rendered structure
  // being invalidated.
  wireDestStructureInvalidation();
  wireImportSelectAll();
  // Remote targets are independent of import readiness.  In a large catalog
  // the metadata-repair count below can take a long time, and starting the
  // target request afterward would leave the destination picker with only
  // its static local-path option for the entire scan.
  const targetsReady = loadImportRemoteTargets();
  // Metadata readiness is advisory startup work: the import endpoint still
  // verifies ExifTool when a job starts, and loadImportReadiness() owns the
  // eventual form-gate update.  Do not hold snapshot deep links (or the rest
  // of the wizard) behind a catalog-wide repair count that can take minutes.
  loadImportReadiness();
  // File > Import Folder copies to the archive. Tools > Add Folders in Place
  // opens the same picker without copying. Set the radio before loading the
  // configuration so the user can still change modes while it loads.
  const menuParams = new URLSearchParams(window.location.search);
  const mode = menuParams.get('mode');
  if (mode === 'copy' || mode === 'in_place') {
    const radio = /** @type {HTMLInputElement} */ (document.getElementById(mode === 'copy' ? 'modeCopy' : 'modeInPlace'));
    if (radio) radio.checked = true;
  }
  // Volume suggestions for the source input.
  try {
    const resp = await fetch('/api/volumes');
    if (resp.ok) {
      /** @type {({path: string} | string)[]} */ const volumes = await resp.json();
      const dl = /** @type {HTMLElement} */ (document.getElementById('volumeDatalist'));
      (volumes || []).forEach((v) => {
        const opt = document.createElement('option');
        opt.value = typeof v === 'string' ? v : v.path;
        dl.appendChild(opt);
      });
    }
  } catch (e) { /* suggestions only */ }
  // Match the catalog overrides used by db.get_effective_config.
  /** @type {ImportConfig} */ let cfg = {};
  /** @type {ImportConfig} */ let overrides = {};
  let cfgOk = false;
  let overridesOk = false;
  try {
    const resp = await fetch('/api/config');
    if (resp.ok) { cfg = await resp.json(); cfgOk = true; }
  } catch (e) { /* defaults below */ }
  try {
    const resp = await fetch('/api/catalog');
    if (resp.ok) {
      /** @type {{name?: string; config_overrides?: ImportConfig | string}} */ const catalog = await resp.json();
      const raw = catalog.config_overrides;
      overrides = typeof raw === 'string' ? JSON.parse(raw) : (raw || {});
      overridesOk = true;
    }
  } catch (e) { /* defaults below */ }
  const ingestCfg = Object.assign(
    {}, cfg.ingest || {}, (overrides || {}).ingest || {},
  );
  const pipelineCfg = Object.assign(
    {}, cfg.pipeline || {}, (overrides || {}).pipeline || {},
  );
  const gpsHint = /** @type {HTMLElement} */ (document.getElementById('locationGpsHint'));
  if (cfgOk && !String(cfg.google_maps_api_key || '').trim()) {
    // Suggestions from the user's own tagged places need no key.
    gpsHint.textContent = 'Without a Google Maps API key (Settings), suggestions come only from'
      + ' places you have tagged before. You review every location before importing.';
  }

  applyImportDestinationDefaults(ingestCfg, targetsReady);

  await initAfterImportProcess(pipelineCfg.default_process_id, cfgOk && overridesOk);
  loadOrphanedStaging();
  updateImportMode();
  const newImagesDeepLink = menuParams.get('new_images');
  if (newImagesDeepLink) {
    await initNewImagesImport(newImagesDeepLink);
  } else if (menuParams.get('pick') === 'source') {
    // One-shot trigger: strip it from the URL so a manual reload doesn't
    // reopen the picker, then open it (native dialog in Tauri, in-page
    // folder browser otherwise).
    menuParams.delete('pick');
    const qs = menuParams.toString();
    history.replaceState(
      null, '', window.location.pathname + (qs ? '?' + qs : ''));
    browseForSource();
  }
}


/** @param {NonNullable<ImportConfig['ingest']>} ingestCfg @param {Promise<void>} targetsReady */
function applyImportDestinationDefaults(ingestCfg, targetsReady) {
  const recents = Array.isArray(ingestCfg.recent_destinations)
    ? ingestCfg.recent_destinations.filter((destination) => typeof destination === 'string')
    : [];
  const dl = /** @type {HTMLElement} */ (document.getElementById('recentDestinationOptions'));
  recents.forEach((d) => {
    const opt = document.createElement('option');
    opt.value = d;
    dl.appendChild(opt);
  });
  renderRecentDestinations(recents);
  if (typeof ingestCfg.folder_template === 'string') {
    setFolderTemplate(ingestCfg.folder_template);
  }
  void restoreImportDestination(ingestCfg.last_import_destination, targetsReady);
}
