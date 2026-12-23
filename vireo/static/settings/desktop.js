// Desktop preferences and native file pickers.
// ES module.

import { isTauri, pickDirectory, readUpdateChannel, saveUpdateChannel } from './shared.js';
import { settingsElement } from './page.js';

/* ---------- Native file picker ---------- */
export function setupSettingsNativeFilePickers() {
  if (isTauri()) {
    document.querySelectorAll(/** @type {'div'} */ ('.tauri-only')).forEach(function(el) {
      el.style.display = '';
    });
  }
}

export async function browseForWeights() {
  var path = await pickDirectory('Select an ONNX model folder');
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
