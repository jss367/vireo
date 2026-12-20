// The tab strip and the source-folder selects (/api/folders).

import { state } from './state.js';
import { onQuickFolderChange } from './quick-move-form.js';
import { safeFetch } from './shared.js';

/* ---------- Tab Switching ---------- */
/** @param {string} name */
export function switchTab(name) {
  document.querySelectorAll('.move-tab').forEach(function(t) { t.classList.remove('active'); });
  document.querySelectorAll('.tab-panel').forEach(function(p) { p.classList.remove('active'); });
  /** @type {HTMLElement} */ (document.getElementById('tab-' + name)).classList.add('active');
  const visibility = document.getElementById('moveVisibilityPanel');
  if (visibility) visibility.hidden = name === 'archive';
  if (name === 'archive') document.dispatchEvent(new Event('archive-open'));
  // Highlight the correct tab button
  document.querySelectorAll('.move-tab').forEach(function(t) {
    if (t.textContent.toLowerCase().replace(/\s/g, '').indexOf(name) === 0 ||
        (name === 'quick' && t.textContent.indexOf('Quick') >= 0) ||
        (name === 'photo' && t.textContent.indexOf('Photo') >= 0) ||
        (name === 'rules' && t.textContent.indexOf('Rules') >= 0)) {
      t.classList.add('active');
    }
  });
}

/* ---------- Load Folders ---------- */
export async function loadFolders() {
  try {
    var data = await safeFetch('/api/folders');
    state.allFolders = data || [];
    populateFolderSelects();
    document.dispatchEvent(new Event('move-folders-loaded'));
  } catch (e) {
    console.error('Failed to load folders:', e);
  }
}

export function populateFolderSelects() {
  var selects = ['quickFolderSelect', 'photoFolderSelect'];
  selects.forEach(function(id) {
    var sel = /** @type {HTMLSelectElement} */ (document.getElementById(id));
    // Preserve the first default option
    var defaultOpt = sel.options[0];
    sel.innerHTML = '';
    if (defaultOpt) sel.appendChild(defaultOpt);

    state.allFolders.forEach(function(f) {
      var opt = document.createElement('option');
      opt.value = String(f.id);
      var count = f.photo_count || 0;
      opt.textContent = f.path + ' (' + count + ' photos)';
      sel.appendChild(opt);
    });
  });

  var requestedFolderId = new URLSearchParams(window.location.search).get('folder_id');
  if (requestedFolderId) {
    var quickSelect = /** @type {HTMLSelectElement} */ (document.getElementById('quickFolderSelect'));
    quickSelect.value = requestedFolderId;
    if (quickSelect.value === requestedFolderId) onQuickFolderChange();
  }
}
