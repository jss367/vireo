// Desktop preferences and native file pickers.
// ES module.

import { saveConfig } from './config.js';
import { isTauri, pickDirectory, pickFile, readUpdateChannel, saveUpdateChannel } from './shared.js';
import { settingsElement } from './page.js';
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

// The native updater owns this preference across workspaces.
export async function setupUpdateChannel() {
  if (!isTauri()) return;
  const select = /** @type {HTMLSelectElement} */ (settingsElement('updateChannel'));
  const status = settingsElement('updateChannelStatus');
  settingsElement('updateChannelRow').style.display = '';
  let saved = select.value;
  try {
    saved = await readUpdateChannel();
    select.value = saved;
    select.disabled = false;
  } catch (error) {
    status.textContent = 'Could not load the update channel. ' + String(error);
    return;
  }
  select.addEventListener('change', async () => {
    select.disabled = true;
    status.textContent = 'Saving…';
    try {
      await saveUpdateChannel(select.value);
      saved = select.value;
      status.textContent = 'Saved. You’ll get updates when this channel has a newer version.';
    } catch (error) {
      select.value = saved;
      status.textContent = 'Could not change channels. ' + String(error);
    } finally {
      select.disabled = false;
    }
  });
}
