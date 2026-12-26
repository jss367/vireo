// The Manage modal for the thumbnail, preview and embedding caches: listing
// files, selecting, and deleting some or all of them.

import { state } from './state.js';
import { loadEmbeddingCache, loadPreviewCacheStatus } from './caches.js';
import { storageEscapeHtml, storageFormatBytes } from './format.js';
import { loadStoragePanel } from './panel.js';
import { runOperation, confirmInPage, safeFetch, showToast } from './shared.js';

export const STORAGE_MODAL_FILE_LIMIT = 500;
/** @type {Record<string, {title: string, desc: string}>} */
export const STORAGE_INFO = {
  thumbnails: {
    title: 'Thumbnails',
    desc: 'Small preview images generated for fast browsing. Rebuilding thumbnails may require reconnecting your photo drive.',
  },
  previews: {
    title: 'Previews',
    desc: 'Larger preview images used for detail views. You may lose offline access until you reconnect your photo drive.',
  },
  embeddings: {
    title: 'Label Embeddings',
    desc: 'Cached text embeddings for species labels used during classification.',
  },
};

/** @param {string} type */
function deletionWarning(type) {
  return type === 'embeddings'
    ? 'Classification will need to recompute these label embeddings.'
    : 'This bypasses source checks. Offline photos may lose their only available preview.';
}

/** @param {string} type */
export async function openStorageModal(type) {
  state.modalType = type;
  state.modalFiles = [];
  var info = STORAGE_INFO[type] || {title: type, desc: ''};
  /** @type {HTMLElement} */ (document.getElementById('modalTitle')).textContent = 'Manage ' + info.title;
  /** @type {HTMLElement} */ (document.getElementById('modalDesc')).textContent = info.desc;
  /** @type {HTMLElement} */ (document.getElementById('modalLoading')).style.display = 'block';
  /** @type {HTMLElement} */ (document.getElementById('modalLoading')).textContent = 'Loading files...';
  /** @type {HTMLElement} */ (document.getElementById('modalFileList')).style.display = 'none';
  /** @type {HTMLButtonElement} */ (document.getElementById('modalDeleteSelected')).disabled = true;
  /** @type {HTMLElement} */ (document.getElementById('storageModal')).classList.add('open');

  try {
    var url = '/api/storage/files?type=' + encodeURIComponent(type);
    if (type === 'previews' || type === 'thumbnails') {
      url += '&limit=' + STORAGE_MODAL_FILE_LIMIT;
      /** @type {HTMLElement} */ (document.getElementById('modalLoading')).textContent =
        'Loading first ' + STORAGE_MODAL_FILE_LIMIT.toLocaleString() + ' files...';
    }
    var data = /** @type {{files?: StorageFile[], truncated?: boolean}} */ (await safeFetch(url, {}, { toast: false }));
    state.modalFiles = data.files || [];
    /** @type {HTMLElement} */ (document.getElementById('modalLoading')).style.display = 'none';
    /** @type {HTMLElement} */ (document.getElementById('modalFileList')).style.display = 'block';

    if (state.modalFiles.length === 0) {
      /** @type {HTMLElement} */ (document.getElementById('modalFiles')).innerHTML = '<li style="color:var(--text-ghost);font-size:13px;padding:12px 0;">Cache is empty.</li>';
      /** @type {HTMLButtonElement} */ (document.getElementById('modalDeleteAll')).disabled = true;
      updateSelectedInfo();
      return;
    }
    /** @type {HTMLButtonElement} */ (document.getElementById('modalDeleteAll')).disabled = false;

    var html = '';
    if (data.truncated) {
      var summary = state.storageSummary[type] || {count: 0, size: 0};
      var totalCount = summary.count || 0;
      html += '<li style="color:var(--text-ghost);font-size:12px;padding:8px 0;">Showing the first ' +
        state.modalFiles.length.toLocaleString() +
        (totalCount ? ' of ' + totalCount.toLocaleString() : '') +
        ' files. Select all shown and Delete Selected affect only this visible list; Delete Entire Cache removes all ' +
        info.title.toLowerCase() + '.</li>';
    }
    state.modalFiles.forEach(function(f, /** @type {number} */ i) {
      var displayName = storageEscapeHtml(f.name);
      if (f.meta) {
        displayName = storageEscapeHtml(f.meta.model || 'Unknown model') +
          ' <span style="color:var(--text-faint);">- ' + (f.meta.label_count || '?') + ' labels</span>';
        if (f.meta.created) {
          displayName += ' <span style="color:var(--text-ghost);">- ' + storageEscapeHtml(f.meta.created.split('T')[0]) + '</span>';
        }
      }
      html += '<li class="file-item">' +
        '<input type="checkbox" id="fc' + i + '">' +
        '<label for="fc' + i + '">' + displayName + '</label>' +
        '<span class="file-size">' + storageFormatBytes(f.size) + '</span>' +
      '</li>';
    });
    /** @type {HTMLElement} */ (document.getElementById('modalFiles')).innerHTML = html;
    updateSelectedInfo();
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('modalLoading')).innerHTML = '<span style="color:var(--danger);">Failed to load files.</span>';
  }
}

export function closeStorageModal() {
  /** @type {HTMLElement} */ (document.getElementById('storageModal')).classList.remove('open');
}

/** @param {boolean} checked */
export function selectAllFiles(checked) {
  var boxes = modalFileBoxes();
  boxes.forEach(function(cb) { cb.checked = checked; });
  updateSelectedInfo();
}

/** The file list's checkboxes, in state.modalFiles order. */
export function modalFileBoxes() {
  return /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('#modalFiles input[type=checkbox]'));
}

export function updateSelectedInfo() {
  var boxes = modalFileBoxes();
  var count = 0, size = 0;
  boxes.forEach(function(cb, i) {
    var file = state.modalFiles[i];
    if (cb.checked && file) { count++; size += file.size; }
  });
  /** @type {HTMLElement} */ (document.getElementById('modalSelectedInfo')).textContent = count > 0
    ? count + ' selected (' + storageFormatBytes(size) + ')'
    : '';
  /** @type {HTMLButtonElement} */ (document.getElementById('modalDeleteSelected')).disabled = count === 0;
}

export async function deleteSelectedFiles() {
  var boxes = modalFileBoxes();
  /** @type {string[]} */
  var names = [];
  boxes.forEach(function(cb, i) {
    var file = state.modalFiles[i];
    if (cb.checked && file) names.push(file.name);
  });
  if (names.length === 0) return;
  // The type the question names; the modal's own state is read once.
  var type = state.modalType;
  if (!(await confirmInPage({
    message: deletionWarning(type),
    title: 'Delete ' + names.length + ' file(s)?', confirmLabel: 'Delete files', danger: true,
  }))) return;
  try {
    await runOperation('/api/storage/delete-files', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({type: type, files: names}),
    });
  } catch(e) { showToast(e instanceof Error ? e.message : 'Cache cleanup failed', 'error'); }
  loadStoragePanel();
  loadPreviewCacheStatus();
  loadEmbeddingCache();
  openStorageModal(state.modalType);
}

export async function deleteAllFiles() {
  var type = state.modalType;
  var info = STORAGE_INFO[type] || {title: type};
  var summary = state.storageSummary[type] || {count: 0, size: 0};
  var count = summary.count || state.modalFiles.length;
  if (!(await confirmInPage({
    title: 'Delete all ' + count.toLocaleString() + ' ' + info.title.toLowerCase() + '?',
    message: deletionWarning(type),
    confirmLabel: 'Delete all',
    danger: true,
  }))) return;
  try {
    await runOperation('/api/storage/clear', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({type: type}),
    });
  } catch(e) { showToast(e instanceof Error ? e.message : 'Cache cleanup failed', 'error'); }
  loadStoragePanel();
  loadPreviewCacheStatus();
  loadEmbeddingCache();
  openStorageModal(state.modalType);
}
