// Initial configuration, form wiring, workspace defaults, and deep-link dispatch.
// ES module.

import {
  loadAfterImportProcesses, retireHiddenDefaultOption, updateAdvancedImportOptions, updateAfterMoveUI,
} from './after-import.js';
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
import { state } from './state.js';

export async function initImportPage() {
  // Install destination-structure invalidation before the first await —
  // the form controls it listens on are all static template markup, so
  // they're already in the DOM. Wiring after the /api/volumes,
  // /api/config, and /api/workspaces/active fetches would leave a gap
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
  // Effective config = global config with the active workspace's
  // config_overrides merged over it (templates are Jinja-free by
  // convention, so the merge happens here, matching
  // db.get_effective_config's pipeline/ingest sub-dict behavior).
  /** @type {ImportConfig} */ let cfg = {};
  /** @type {ImportConfig} */ let overrides = {};
  let cfgOk = false;
  let overridesOk = false;
  try {
    const resp = await fetch('/api/config');
    if (resp.ok) { cfg = await resp.json(); cfgOk = true; }
  } catch (e) { /* defaults below */ }
  try {
    const resp = await fetch('/api/workspaces/active');
    if (resp.ok) {
      /** @type {{name?: string; config_overrides?: ImportConfig | string}} */ const ws = await resp.json();
      const activeName = /** @type {HTMLElement} */ (document.getElementById('activeWorkspaceName'));
      if (activeName && ws.name) activeName.textContent = '(' + ws.name + ')';
      const raw = ws.config_overrides;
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

  // Populate the dropdown from the saved-process library before resolving
  // any default id into a selected option.
  await loadAfterImportProcesses();

  // Preselect the workspace's default process (null -> import only).
  const sel = /** @type {HTMLSelectElement} */ (document.getElementById('afterImportSelect'));
  const def = pipelineCfg.default_process_id;
  sel.value = (def != null) ? String(def) : '__none__';
  if (sel.selectedIndex === -1) sel.value = '__none__';
  // Capture the unscoped global default so the "New workspace default"
  // placeholder can name the process the server will actually apply
  // to a freshly-created workspace (which starts with no overrides).
  state.globalDefaultProcessId =
    (cfg && cfg.pipeline && cfg.pipeline.default_process_id != null)
      ? cfg.pipeline.default_process_id : null;
  // Capture the effective (workspace-scoped) default so switching out of
  // "New workspace" mode without touching the dropdown restores this
  // value rather than sticking on the placeholder.
  state.workspaceDefaultProcessId = (def != null) ? def : null;
  // updateAdvancedImportOptions() may flip state.afterImportHidingDefault
  // when the resolved default is an advanced-only strategy the current
  // mode hides. Wire the change listener first so a user-driven change
  // afterwards (advanced toggle keeps it, explicit dropdown pick clears
  // it) is always tracked.
  sel.addEventListener('change', () => {
    state.afterImportHidingDefault = false;
    state.afterImportUserTouched = true;
    // Once the user actively picks a real option, the "Workspace
    // default (hidden)" placeholder is no longer relevant — retire it
    // so it doesn't clutter the dropdown on the next open.
    if (sel.value !== '__hidden_default__') retireHiddenDefaultOption(sel);
    updateAfterMoveUI();
  });
  state.afterImportHidingDefault = false;
  // Only mark the resolved default as trustworthy when BOTH config
  // fetches actually succeeded. Otherwise the select value reflects the
  // HTML placeholder rather than the workspace default, and startImport
  // should omit the key so the server applies pipeline.default_process_id.
  // Set this BEFORE the initial updateAdvancedImportOptions() call so
  // that call can use state.workspaceDefaultProcessId to derive the visible
  // dropdown value.
  state.afterImportConfigLoaded = cfgOk && overridesOk;
  updateAdvancedImportOptions();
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
