// The storage overview: totals, free space, locations, the working-copy
// status, the category cards, Refresh and Open folder.

import { state } from './state.js';
import {
  loadDetectionCacheStats, loadEmbeddingCache, loadEmbeddingMatrix, loadPreviewCacheStatus,
} from './caches.js';
import { readWorkingCopyQuotaMb, updateWorkingCopyLimitState } from './config.js';
import { renderDrives } from './drives.js';
import { storageEscapeAttr, storageEscapeHtml, storageFormatBytes } from './format.js';
import { hfCacheCardNote } from './hf-cache.js';
import { loadMasksCard } from './masks.js';
import { renderStorageCards, showStorageLoadError } from './overview.js';
import { loadRetainedStorage } from './retained.js';
import { runOperation, previewRequest, confirmInPage, formatTime, revealLabel, safeFetch, storageVisitOptions, showToast } from './shared.js';

/** @param {string} id */
export function storageEl(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** Free space on the tightest volume, and a warning for every low one. @param {StorageReport} s */
export function renderStorageVolumes(s) {
  var volumes = s.volumes || [];
  var measuredVolumes = volumes.filter(function(v) { return v.free != null; });
  measuredVolumes.sort(function(a, b) { return /** @type {number} */ (a.free) - /** @type {number} */ (b.free); });
  /** @type {Partial<StorageVolume>} */
  var tightest = measuredVolumes[0] || {};
  storageEl('storageFreeSize').textContent = tightest.free == null ? 'Unknown' : storageFormatBytes(tightest.free);
  storageEl('storageVolumeName').textContent = tightest.name
    ? (volumes.length > 1 ? volumes.length + ' volumes · tightest is ' : '') + tightest.name +
      (tightest.capacity != null ? ' · ' + storageFormatBytes(tightest.capacity) + ' capacity' : '')
    : 'Volume information unavailable';
  var lowVolumes = measuredVolumes.filter(function(v) {
    var free = /** @type {number} */ (v.free);
    return v.capacity != null &&
      (free < 10 * 1024 * 1024 * 1024 || free / v.capacity < 0.10);
  });
  var lowSpaceEl = storageEl('storageLowSpaceWarning');
  if (lowVolumes.length) {
    lowSpaceEl.textContent = 'Storage is running low on ' + lowVolumes.map(function(v) {
      return (v.name || 'a storage volume') + ' (' + storageFormatBytes(v.free) + ' free)';
    }).join(', ') + '.';
    lowSpaceEl.style.display = '';
  } else {
    lowSpaceEl.style.display = 'none';
  }
}

/** The storage locations, each with an Open folder button (data-storage-location). @param {StorageReport} s */
export function renderStorageLocations(s) {
  var locationsHtml = '';
  (s.locations || []).forEach(function(location) {
    var locationVolume = location.volume || {};
    locationsHtml += '<div class="storage-location">' +
      '<span style="font-size:11px;color:var(--text-dim);">' +
        storageEscapeHtml((location.labels || []).join(' · ')) + '</span>' +
      '<code>' + storageEscapeHtml(location.path || '') + '</code>' +
      '<span style="font-size:10px;color:var(--text-ghost);">' +
        storageEscapeHtml(locationVolume.name || '') + ' · ' + (locationVolume.free == null ? 'Unknown' : storageFormatBytes(locationVolume.free)) + ' free</span>' +
      '<button class="btn-secondary" data-storage-location="' + storageEscapeAttr(location.id) + '" style="margin-left:auto;">Open folder</button>' +
      '</div>';
  });
  storageEl('storageLocations').innerHTML = locationsHtml;
}

/** @param {StorageWorkingCopies} working */
export function syncWorkingCopyStatus(working) {
  state.workingCopySizeBytes = working.size || 0;
  // Sync the cached "committed" quota from the server's authoritative
  // value so a concurrent change (another tab, All Settings) is
  // reflected in the Apply button state. Without this, an outside
  // reduction leaves the input showing the old higher value and Apply
  // disabled — the user can't restore that displayed limit without
  // perturbing the field or reloading. Only overwrite the input value
  // if it still matches the previously-known committed quota (the
  // user hasn't edited it) and no confirmation modal is open, so
  // in-progress edits and the pending-reduction dialog aren't
  // clobbered by a background refresh.
  if (working.quota_bytes != null) {
    var newCommittedMb = Math.round(working.quota_bytes / (1024 * 1024));
    if (newCommittedMb !== state.committedWorkingCopyQuotaMb) {
      var input = /** @type {HTMLInputElement} */ (storageEl('cfgWorkingCopyCacheMaxGb'));
      var currentInputMb = readWorkingCopyQuotaMb();
      var modal = /** @type {HTMLDialogElement | null} */ (document.getElementById('workingCopyLimitModal'));
      var modalOpen = modal && (modal.open || modal.classList.contains('open'));
      if (!modalOpen && currentInputMb === state.committedWorkingCopyQuotaMb) {
        input.value = String(newCommittedMb / 1024);
      }
      state.committedWorkingCopyQuotaMb = newCommittedMb;
    }
  }
  updateWorkingCopyLimitState();
  var workingFileWord = working.count === 1 ? 'file' : 'files';
  storageEl('workingCopyCacheStatus').textContent =
    'Current: ' + storageFormatBytes(working.size) + ' / ' +
    storageFormatBytes(working.quota_bytes) + ' (' +
    working.count.toLocaleString() + ' ' + workingFileWord + ')';
}

/** The category cards, the main caches first, then the auxiliary files. @param {StorageReport} s */
export function storageCategories(s) {
  /** @type {StorageOverviewCategory[]} */
  var categories = [
    {name: 'Database', size: s.database.size, type: null, kind: 'keep', kindLabel: 'Keep'},
    {name: 'Thumbnails', size: s.thumbnails.size, count: s.thumbnails.count, type: 'thumbnails', kind: 'safe', kindLabel: 'Requires source'},
    {name: 'Previews', size: s.previews.size, count: s.previews.count, type: 'previews', kind: 'safe', kindLabel: 'Requires source'},
    {name: 'Working Copies', size: s.working_copies.size, count: s.working_copies.count, workingCopyLimit: true, type: null, kind: 'managed', kindLabel: 'Quota managed'},
    {name: 'Label Embeddings', size: s.embeddings.size, count: s.embeddings.count, type: 'embeddings', kind: 'safe', kindLabel: 'Recompute'},
    {name: 'Models', size: s.models.size, type: null, kind: 'download', kindLabel: 'Keep custom weights', settings: true},
    {name: 'Hugging Face Cache', size: s.hf_cache.size, type: null, kind: 'download', kindLabel: 'Download again', hfCache: true, note: hfCacheCardNote(s.hf_cache)},
    {name: 'Offline Originals', size: s.offline_originals.size, count: s.offline_originals.count, release: true, type: null, kind: 'keep', kindLabel: 'Release when done'},
  ];
  (s.other.categories || []).forEach(function(c) {
    var species = c.entries.some(entry => entry.cleanup?.kind === 'species');
    var logs = c.entries.some(entry => entry.cleanup?.kind === 'logs');
    var review = species ? 'Review files' : logs ? 'Review logs' :
      c.action === 'keep' || c.action === 'inspect' ? 'View files' : 'Review before removing';
    categories.push({name: c.name, size: c.size, review: review, kind: species ? 'download' : 'keep',
      kindLabel: species ? 'Download again' : c.action === 'keep' ? 'Keep' : ''});
  });
  return categories;
}

/** @param {StorageAuxiliaryEntry} entry @param {StorageAuxiliaryCategory} category */
function storageActions(entry, category) {
  if (category.action === 'keep') return '';
  var location = storageEscapeAttr(entry.location);
  var html = '<button type="button" class="btn-secondary" data-storage-location="' + location + '">' +
    storageEscapeHtml(revealLabel()) + '</button>';
  if (category.action === 'labels') html += '<a href="/settings?category=identification#labelsContent">Manage species lists</a>';
  if (category.action === 'masks') html += '<a href="#masksCard">Go to Masks</a>';
  var cleanup = entry.cleanup;
  if (cleanup) {
    var label = cleanup.kind === 'catalog' ? 'Move to Trash' : cleanup.kind === 'logs' ? 'Clear old logs' : 'Remove';
    html += '<button type="button" class="btn-secondary" data-storage-cleanup="' + storageEscapeAttr(cleanup.kind) +
      '" data-location="' + location + '" data-token="' + storageEscapeAttr(cleanup.token) + '">' +
      label + ' · ' + storageFormatBytes(cleanup.size) + '</button>';
  }
  return '<div class="storage-actions">' + html + '</div>';
}

/** @param {HTMLButtonElement} button */
export async function cleanupStorage(button) {
  var kind = button.dataset.storageCleanup;
  var title = button.textContent || 'Remove files';
  var message = kind === 'catalog'
    ? 'This old catalog may be the only copy of earlier edits. Verify your backup first. Space is freed when you empty the Trash.'
    : kind === 'logs'
      ? 'Older diagnostic logs will be permanently deleted. The current log stays available.'
      : 'Vireo will verify both BioCLIP 2.5 files before permanently deleting them. Downloading them again requires an internet connection.';
  var path = button.closest('.storage-breakdown-row')?.querySelector('code')?.textContent;
  if (!(await confirmInPage({
    title: title + '?', message: message + (path ? '\n\n' + path : ''), confirmLabel: title, danger: true,
  }))) return;
  button.disabled = true;
  button.textContent = kind === 'species' ? 'Verifying and removing…' : 'Removing…';
  try {
    await runOperation('/api/storage/cleanup', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({location: button.dataset.location, token: button.dataset.token, confirm: true}),
    });
    showToast(kind === 'catalog' ? 'Old catalog moved to the Trash' : 'Files removed', 'success');
  } catch(e) {
    showToast((e instanceof Error && e.message) || 'Could not remove files', 'error');
  }
  await loadStoragePanel();
}

/** The auxiliary files and folders, largest first in each category. @param {StorageAuxiliaryCategory[]} auxiliaryCategories */
export function renderStorageBreakdown(auxiliaryCategories) {
  var breakdownHtml = auxiliaryCategories.length
    ? '<p class="storage-legend">Files and folders below are sorted by size within each category. Sizes exclude data already counted in the main cache categories.</p>'
    : '';
  auxiliaryCategories.forEach(function(c) {
    var root = c.entries.length === 1 ? c.entries[0]?.path : '';
    breakdownHtml += '<details id="storage-breakdown-' + storageEscapeHtml(encodeURIComponent(c.name)) +
      '" data-category-root="' + storageEscapeAttr(root) + '" data-category-bytes="' + c.size + '"><summary>' + storageEscapeHtml(c.name) +
      ' · ' + storageFormatBytes(c.size) + ' · View files and folders</summary>';
    var sharedDescription = c.action === 'keep' || c.action === 'inspect';
    if (sharedDescription) breakdownHtml += '<p class="storage-legend">' + storageEscapeHtml(c.entries[0]?.description) + '</p>';
    c.entries.forEach(function(entry) {
      breakdownHtml += '<div class="storage-breakdown-row"><strong>' +
        storageFormatBytes(entry.size) + '</strong>' +
        (sharedDescription ? '' : '<p>' + storageEscapeHtml(entry.description) + '</p>') +
        '<code>' + storageEscapeHtml(entry.path) + '</code>' + storageActions(entry, c) + '</div>';
    });
    breakdownHtml += '</details>';
  });
  storageEl('storageBreakdown').innerHTML = breakdownHtml;
}

const measurement = previewRequest('storage');

export async function loadStoragePanel(allowRecent = false) {
  const options = measurement(storageVisitOptions(allowRecent));
  storageEl('storageUpdatedAt').textContent = 'Measuring storage…';
  /** @type {StorageReport | undefined} */
  var s;
  try {
    s = /** @type {StorageReport} */ (await safeFetch('/api/storage', options, { toast: false }));
    if (options.signal.aborted) return;
    storageEl('storageTotalSize').textContent = storageFormatBytes(s.total);
    storageEl('storageReclaimableSize').textContent = storageFormatBytes(s.reclaimable);
    renderStorageVolumes(s);
    renderStorageLocations(s);
    var clearSafeBtn = /** @type {HTMLButtonElement} */ (storageEl('clearSafeCachesBtn'));
    clearSafeBtn.disabled = state.reviewRunning || !s.reclaimable;
    clearSafeBtn.textContent = s.reclaimable
      ? 'Review cleanup' : 'Caches are empty';
    renderDrives(s.volumes || []);
    const cache = s.photo_cache;
    if (cache) {
      const used = s.working_copies.size + s.previews.size + cache.raw_bytes;
      storageEl('sharedPhotoCacheStatus').textContent =
        'Shared photo cache uses ' + storageFormatBytes(used) + ' of ' + storageFormatBytes(cache.quota_bytes) +
        '. Temporary RAW copies use ' + storageFormatBytes(cache.raw_bytes) + ' of the ' +
        storageFormatBytes(cache.raw_limit_bytes) + ' set aside within this limit.';
    }
    syncWorkingCopyStatus(s.working_copies || {count: 0, size: 0, quota_bytes: 0});
    var categories = storageCategories(s);
    renderStorageBreakdown(s.other.categories || []);
    renderStorageCards(categories);
    var measuredAt = s.measured_at ? new Date(s.measured_at * 1000) : new Date();
    storageEl('storageUpdatedAt').textContent =
      'Updated ' + formatTime(measuredAt, {hour: 'numeric', minute: '2-digit', second: '2-digit'});
  } catch(e) {
    if (options.signal.aborted) return;
    // Usage is unknown until the next successful scan; keep Apply disabled
    // so a stale zero can't skip the eviction confirmation.
    state.workingCopySizeBytes = null;
    updateWorkingCopyLimitState();
    storageEl('storageUpdatedAt').textContent = 'Update failed';
    showStorageLoadError();
    storageEl('driveUsage').replaceChildren();
    /** @type {HTMLButtonElement} */ (storageEl('clearSafeCachesBtn')).disabled = true;
  }
  await loadMasksCard(s && s.masks);
}

export async function refreshStoragePage(allowRecent = false) {
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('refreshStorageBtn'));
  if (btn) btn.disabled = true;
  await Promise.all([
    loadStoragePanel(allowRecent), loadPreviewCacheStatus(), loadDetectionCacheStats(),
    loadEmbeddingMatrix(), loadEmbeddingCache(), loadRetainedStorage(allowRecent),
  ]);
  if (btn) btn.disabled = false;
}

/** @param {string} locationId */
export async function openStorageFolder(locationId) {
  try {
    var result = /** @type {{ok?: boolean, reason?: string}} */ (await safeFetch('/api/storage/open-folder', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({location: locationId}),
    }));
    if (!result.ok) throw new Error(result.reason || 'Could not open storage folder');
  } catch(e) {
    showToast((e instanceof Error && e.message) || 'Could not open storage folder', 'error');
  }
}
