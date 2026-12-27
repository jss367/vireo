// Page startup: the module the template loads. Registers the page hook, binds
// the template's data-settings-on controls and the delegated listeners for
// rendered markup, then starts the page's requests and one-time setup.
// ES module.

import { importSettingsFile, loadAllSettings, setSettingsScope } from './all-settings.js';
import { setSettingsBaseline } from './autosave.js';
import { loadCatalogBackups, setupCatalogBackups } from './catalog-backups.js';
import { setupGooglePhotos } from './google-photos.js';
import { setupInatAccount } from './inat-account.js';
import { addToClaudeDesktop, loadClaudeDesktopStatus, removeFromClaudeDesktop } from './claude-desktop.js';
import {
  loadConfig, resetPipelineDefaults, saveConfig, toggleGoogleMapsKeyVisibility, toggleInatTokenVisibility,
  validateInatToken,
} from './config.js';
import {
  browseForWeights,
  setupSettingsNativeFilePickers, setupUpdateChannel,
} from './desktop.js';
import { bindSettingsRenderedMarkup } from './events.js';
import { addExternalEditor } from './external-editors.js';
import {
  fetchLabels, loadLabels, loadObservationFilters, loadTaxonGroups, loadTaxonomy, searchPlacesDebounced,
} from './labels.js';
import {
  cleanKeywords, exportComputationCache, importComputationCache, loadComputationCacheStatus, loadScanRoots,
} from './maintenance.js';
import { addCustomModel, addHfModel, loadModels, verifyAllModels } from './models.js';
import { closeNasWizard, nwBack, nwNext, openNasWizard } from './nas-setup.js';
import { goToSettings, loadThemePicker, openSettingsFind, setupSettingsFind, toggleSection } from './page.js';
import { addFilterShortcut, markShortcutLabelEdited, restoreDefaultFilterShortcuts } from './quick-filters.js';
import { addRemoteTarget } from './remote-targets.js';
import { openExternalLink, registerPageHooks } from './shared.js';
import {
  checkMcpConnection, copyMcpSnippet, loadLocationWriteStatus, loadMcpConnectInfo,
  loadSystemInfo, queueLocationWrites,
} from './system-tools.js';
import { setupUninstall } from './uninstall.js';
import { loadWsOverrides, saveWsConfig, toggleWsOverride } from './workspace.js';

/** A control's data-settings-arg: the one argument its handler takes. @param {HTMLElement} el */
function arg(el) {
  return el.dataset.settingsArg || '';
}

/**
 * Show a slider's value in the label its data-settings-arg names.
 *
 * @param {HTMLElement} el @param {(value: string) => string} format
 */
function showInLabel(el, format) {
  var label = /** @type {HTMLElement} */ (document.getElementById(arg(el)));
  label.textContent = format(/** @type {HTMLInputElement} */ (el).value);
}

/**
 * Hand a file input's chosen file to its importer, then clear the input so
 * choosing the same file again fires `change`.
 *
 * @param {HTMLElement} el @param {(file: File|undefined) => unknown} importFile
 */
function importChosenFile(el, importFile) {
  var input = /** @type {HTMLInputElement} */ (el);
  importFile(input.files?.[0]);
  input.value = '';
}

/**
 * The template's controls name their handlers in `data-settings-on="event:name"`
 * instead of inline on*= attributes; an unknown name throws so a typo fails
 * loudly. A control with several entries runs them in the order listed. A
 * handler that takes an argument reads it from the control's data-settings-arg.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
var SETTINGS_HANDLERS = {
  // The curated forms autosave: the global one, and the library overrides.
  saveConfig: function() { saveConfig(); },
  saveWsConfig: function() { saveWsConfig(); },
  // A slider's readout: data-settings-arg is the id of the label beside it.
  showPercent: function(_event, el) { showInLabel(el, function(value) { return value + '%'; }); },
  showHundredths: function(_event, el) {
    showInLabel(el, function(value) { return (Number(value) / 100).toFixed(2); });
  },
  showThousandths: function(_event, el) {
    showInLabel(el, function(value) { return (Number(value) / 1000).toFixed(3); });
  },
  showPixels: function(_event, el) { showInLabel(el, function(value) { return value + 'px'; }); },
  showSeconds: function(_event, el) { showInLabel(el, function(value) { return value + 's'; }); },
  showValue: function(_event, el) { showInLabel(el, function(value) { return value; }); },
  // A collapsible section's header expands or collapses the body after it.
  toggleSection: function(_event, el) { toggleSection(el); },
  markShortcutLabelEdited: function() { markShortcutLabelEdited(); },
  addFilterShortcut: function() { addFilterShortcut(); },
  restoreDefaultFilterShortcuts: function() { restoreDefaultFilterShortcuts(); },
  verifyAllModels: function() { return verifyAllModels(); },
  addHfModel: function() { return addHfModel(); },
  browseForWeights: function() { return browseForWeights(); },
  addCustomModel: function() { return addCustomModel(); },
  // data-settings-arg is the setting key of the override row.
  toggleWsOverride: function(_event, el) { toggleWsOverride(arg(el)); },
  searchPlacesDebounced: function() { searchPlacesDebounced(); },
  fetchLabels: function() { return fetchLabels(); },
  resetPipelineDefaults: function() { resetPipelineDefaults(); },
  // A link out of the app opens in the system browser.
  openExternalLink: function(event, el) { openExternalLink(event, /** @type {HTMLAnchorElement} */ (el).href); },
  toggleInatTokenVisibility: function() { toggleInatTokenVisibility(); },
  validateInatToken: function() { return validateInatToken(); },
  toggleGoogleMapsKeyVisibility: function() { toggleGoogleMapsKeyVisibility(); },
  queueLocationWrites: function() { return queueLocationWrites(); },
  // data-settings-arg is the id of the snippet to copy.
  copyMcpSnippet: function(_event, el) { copyMcpSnippet(arg(el)); },
  checkMcpConnection: function() { return checkMcpConnection(); },
  addToClaudeDesktop: function() { return addToClaudeDesktop(); },
  removeFromClaudeDesktop: function() { return removeFromClaudeDesktop(); },
  addExternalEditor: function() { addExternalEditor(); },
  openNasWizard: function() { openNasWizard(); },
  addRemoteTarget: function() { addRemoteTarget(); },
  exportComputationCache: function() { exportComputationCache(); },
  // data-settings-arg is the id of the hidden file input the button opens.
  openFilePicker: function(_event, el) {
    /** @type {HTMLElement} */ (document.getElementById(arg(el))).click();
  },
  importComputationCache: function(_event, el) { importChosenFile(el, importComputationCache); },
  importSettingsFile: function(_event, el) { importChosenFile(el, importSettingsFile); },
  cleanKeywords: function() { return cleanKeywords(); },
  // The two scope values are 'global' for app settings and 'workspace' for library overrides.
  setSettingsScope: function(_event, el) { setSettingsScope(arg(el)); },
  closeNasWizard: function() { closeNasWizard(); },
  nwBack: function() { nwBack(); },
  nwNext: function() { nwNext(); },
};

function bindSettingsMarkup() {
  document.querySelectorAll('[data-settings-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.settingsOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = SETTINGS_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Settings handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

// The native menu's Verify Models command, and the search that Find opens on
// this page in place of the find panel (vireo-page-hooks.js).
registerPageHooks({
  verifyAllModels: () => {
    goToSettings('identification', 'manage-models');
    return verifyAllModels();
  },
  openSettingsFind: openSettingsFind,
});

bindSettingsMarkup();
bindSettingsRenderedMarkup();

setSettingsBaseline('config',null);
setSettingsBaseline('workspace',null);
loadModels();
loadTaxonomy();
loadSystemInfo();
loadMcpConnectInfo();
loadClaudeDesktopStatus();
setupGooglePhotos();
Promise.all([loadConfig(), setupInatAccount()]).then(([loaded]) => {
  const manual = document.getElementById('inatManual');
  const token = /** @type {HTMLInputElement} */ (document.getElementById('cfgInatToken'));
  if (loaded && manual && !manual.hidden && token.value) validateInatToken();
});
loadWsOverrides();
loadScanRoots();
loadThemePicker();
loadAllSettings();
loadComputationCacheStatus();
setupCatalogBackups();
loadCatalogBackups();
loadLocationWriteStatus();

setupSettingsFind();

if (location.hash === '#nas-setup') {
  // Deep link from the Import page's "Move to NAS unavailable" hint.
  setTimeout(openNasWizard, 0);
}

loadLabels();
loadTaxonGroups();
loadObservationFilters();

setupSettingsNativeFilePickers();
setupUpdateChannel();

setupUninstall();
