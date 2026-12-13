// Native file pickers.
// ES module.

import { saveConfig } from './config.js';
import { isTauri, pickDirectory, pickFile } from './shared.js';
import { loadDarktableStatus } from './system-tools.js';

/* ---------- Native file picker ---------- */
export function setupSettingsNativeFilePickers() {
  if (isTauri()) {
    document.querySelectorAll(/** @type {'div'} */ ('.tauri-only')).forEach(function(el) {
      el.style.display = '';
    });
  }
}

export async function browseForDarktable() {
  var path = await pickFile({ title: 'Select darktable-cli binary' });
  if (path) {
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableBin')).value = String(path);
    saveConfig();
  }
}

export async function browseForDngConverter() {
  var path = await pickFile({ title: 'Select Adobe DNG Converter binary' });
  if (path) {
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDngConverterBin')).value = String(path);
    saveConfig();
    loadDarktableStatus();
  }
}

export async function browseForOutputDir() {
  var path = await pickDirectory('Select output directory');
  if (path) {
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableOutputDir')).value = String(path);
    saveConfig();
  }
}

export async function browseForWeights() {
  var path = await pickFile({ title: 'Select model weights file' });
  if (path) {
    /** @type {HTMLInputElement} */ (document.getElementById('customModelPath')).value = String(path);
  }
}
