// Cache management, scan roots, and keyword cleanup.
// ES module.

import { settingsErrorMessage } from './page.js';
import {
  runOperation, reportUrl,
  confirmInPage, escapeAttr, escapeHtml, formatBytes, safeEventSource, safeFetch, showToast,
} from './shared.js';

/* ---------- Dashboard ---------- */

/* ---------- Embedding Matrix ---------- */
export async function loadEmbeddingMatrix() {
  var matrixEl = /** @type {HTMLElement} */ (document.getElementById('matrixContent'));
  if (!matrixEl) return;
  try {
    /** @type {{models?:SettingsModel[];matrix?:{labels_name:string;labels_file:string;species_count:number;unusable?:boolean;skipped?:number;models:Record<string,{cached?:boolean}>}[]}} */ var data = await safeFetch('/api/embedding-matrix', {}, { toast: false });
    var models = data.models || [];
    var matrix = data.matrix || [];

    if (models.length === 0 || matrix.length === 0) {
      matrixEl.innerHTML =
        '<span style="color:var(--text-faint);font-size:13px;">Download a model and a species list to see the embedding matrix.</span>';
      return;
    }

    var html = '<table style="width:100%;border-collapse:collapse;font-size:12px;margin-top:8px;">';
    html += '<thead><tr><th style="text-align:left;padding:6px 10px;color:var(--text-faint);font-weight:500;border-bottom:1px solid var(--border-primary);">Labels</th>';
    models.forEach(function(m) {
      html += '<th style="text-align:center;padding:6px 10px;color:var(--text-faint);font-weight:500;border-bottom:1px solid var(--border-primary);">' + escapeHtml(m.name) + '</th>';
    });
    html += '</tr></thead><tbody>';

    matrix.forEach(function(row) {
      html += '<tr>';
      html += '<td style="padding:6px 10px;border-bottom:1px solid var(--border-subtle);color:var(--text-secondary);">';
      html += escapeHtml(row.labels_name) + ' <span style="color:var(--text-ghost);">(' + row.species_count + ')</span>';
      if (row.unusable) {
        html += '<div style="font-size:11px;color:var(--warning,#d08700);">no usable species' +
                (row.skipped ? ' — all ' + row.skipped + ' names are shared by several species' : '') +
                '; download the list again above</div>';
      }
      html += '</td>';
      models.forEach(function(m) {
        var cell = row.models[m.id];
        html += '<td style="text-align:center;padding:6px 10px;border-bottom:1px solid var(--border-subtle);">';
        if (row.unusable) {
          html += '<span style="color:var(--text-faint);">—</span>';
        } else if (cell && cell.cached) {
          html += '<span style="color:var(--accent);">cached</span>';
        } else {
          html += '<button data-model-id="' + escapeAttr(m.id) + '" data-label-path="' + escapeAttr(row.labels_file) + '" data-embedding-action="compute" ' +
            'style="background:var(--bg-tertiary);color:var(--text-secondary);border:none;border-radius:3px;padding:3px 10px;font-size:11px;cursor:pointer;">Compute</button>';
        }
        html += '</td>';
      });
      html += '</tr>';
    });
    html += '</tbody></table>';
    matrixEl.innerHTML = html;
    matrixEl.querySelectorAll(/** @type {'button'} */ ('[data-embedding-action="compute"]')).forEach(function(button) {
      button.addEventListener('click', function() {
        precomputeEmbeddings(button.dataset.modelId || '', button.dataset.labelPath || '');
      });
    });
  } catch(e) {
    matrixEl.innerHTML = '<span style="color:var(--danger);font-size:13px;">Failed to load</span>';
  }
}

/** @param {string} modelId @param {string} labelsFile */ async function precomputeEmbeddings(modelId, labelsFile) {
  try {
    var data = await safeFetch('/api/jobs/precompute-embeddings', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({model_id: modelId, labels_file: labelsFile}),
    });
    // Watch for completion and refresh matrix
    safeEventSource('/api/jobs/' + data.job_id + '/stream', {
      onComplete: function() {
        loadEmbeddingMatrix();
      }
    });
  } catch(e) { /* safeFetch shows the error. */ }
}

/* ---------- Preview Cache ---------- */
export async function loadPreviewCacheStatus() {
  var statusEl = /** @type {HTMLElement} */ (document.getElementById('previewCacheStatus'));
  var warnEl = /** @type {HTMLElement} */ (document.getElementById('previewCacheWarning'));
  if (!statusEl) return;
  try {
    var d = await safeFetch('/api/preview-cache', {}, { toast: false });
    var usedMb = (d.total_size / 1024 / 1024).toFixed(1);
    var quotaMb = Math.round(d.quota_bytes / 1024 / 1024);
    var fileWord = d.count === 1 ? 'file' : 'files';
    statusEl.textContent = String('Current: ' + usedMb + ' / ' + quotaMb + ' MB (' + d.count + ' ' + fileWord + ')');
    if (warnEl) {
      var rec = d.recommended_mb || 0;
      // Quota=0 means "disabled" — that's a deliberate user choice, not a warning case.
      if (rec > 0 && quotaMb > 0 && quotaMb < rec) {
        warnEl.textContent = String('Cache is smaller than your library — previews will regenerate from RAW each time you process photos. Recommended: ' + rec.toLocaleString() + ' MB.');
        warnEl.style.display = 'block';
      } else {
        warnEl.style.display = 'none';
      }
    }
  } catch(e) {
    statusEl.textContent = String('Failed to load');
    if (warnEl) warnEl.style.display = 'none';
  }
}

export async function clearPreviewCache() {
  if (!(await confirmInPage({
    title: 'Clear all cached preview images?',
    message: 'They will regenerate on demand from the originals.',
    confirmLabel: 'Clear previews',
    danger: true,
  }))) return;
  var btn = /** @type {HTMLElement} */ (document.getElementById('clearPreviewCacheBtn'));
  if (btn) if (btn instanceof HTMLButtonElement) btn.disabled = true;
  try {
    await safeFetch('/api/preview-cache/clear', { method: 'POST' });
  } catch(e) { /* safeFetch shows the error. */ }
  if (btn) if (btn instanceof HTMLButtonElement) btn.disabled = false;
  loadPreviewCacheStatus();
}

/* ---------- Detection Cache ---------- */
export async function loadDetectionCacheStats() {
  var el = /** @type {HTMLElement} */ (document.getElementById('detectionCacheStats'));
  if (!el) return;
  try {
    var d = await safeFetch('/api/detection-cache/stats', {}, { toast: false });
    var pc = d.photo_count || 0;
    var mc = d.model_count || 0;
    var photoWord = pc === 1 ? 'photo' : 'photos';
    var modelWord = mc === 1 ? 'model' : 'models';
    el.textContent = String(pc + ' ' + photoWord + ' \u00D7 ' + mc + ' ' + modelWord + ' cached');
  } catch(e) {
    el.textContent = String('Failed to load');
  }
}

/* ---------- Portable Computation Cache ---------- */
export async function loadComputationCacheStatus() {
  var el = /** @type {HTMLElement} */ (document.getElementById('computationCacheStatus'));
  if (!el) return;
  try {
    var data = await safeFetch('/api/computation-cache', {}, { toast: false });
    var exportable = data.exportable || {};
    var runs = (exportable.detector_runs || 0) + (exportable.classifier_runs || 0);
    var stored = data.object_count || 0;
    el.textContent = String(runs.toLocaleString() + ' exportable runs; ' +
      stored.toLocaleString() + ' imported/local objects (' + formatBytes(data.total_bytes || 0) + ')');
  } catch (e) {
    el.textContent = String('Status unavailable');
  }
}

function selectedComputationCacheTypes() {
  var types = [];
  if (/** @type {HTMLInputElement} */ (document.getElementById('cacheExportDetections')).checked) types.push('detection');
  if (/** @type {HTMLInputElement} */ (document.getElementById('cacheExportClassifications')).checked) types.push('classification');
  return types;
}

export async function exportComputationCache() {
  var types = selectedComputationCacheTypes();
  if (!types.length) {
    showToast('Select at least one result type to export.', 'warning');
    return;
  }
  var action = /** @type {HTMLElement} */ (document.getElementById('computationCacheAction'));
  action.textContent = String('Preparing download…');
  try {
    const data = await runOperation('/api/jobs/cache-export', {method:'POST',
      headers:{'Content-Type':'application/json'},body:JSON.stringify({types:types.join(',')})});
    window.location.href = reportUrl(data.job_id,'bundle');
    action.textContent = 'Download requested. You can download the results again from Jobs.';
  } catch (error) {
    action.textContent = error instanceof Error ? error.message : 'Export failed.';
  }
}

/** @param {File|undefined} file */ export async function importComputationCache(file) {
  if (!file) return;
  var button = /** @type {HTMLButtonElement} */ (document.getElementById('computationCacheImportBtn'));
  var action = /** @type {HTMLElement} */ (document.getElementById('computationCacheAction'));
  button.disabled = true;
  action.style.color = 'var(--text-dim)';
  action.textContent = String('Validating and applying ' + file.name + '…');
  var form = new FormData();
  form.append('file', file, file.name);
  try {
    const data = await runOperation('/api/computation-cache/import', {method:'POST', body:form});
    action.style.color = 'var(--accent)';
    action.textContent = String('Imported ' + (data.added || 0).toLocaleString() +
      ' new objects; applied ' + (data.detector_runs_applied || 0).toLocaleString() +
      ' detector and ' + (data.classifier_runs_applied || 0).toLocaleString() +
      ' classifier runs to ' + (data.matched_photos || 0).toLocaleString() + ' matching photos.');
    if (data.pinned_older_runtime) {
      action.textContent += ' ' + data.pinned_older_runtime.toLocaleString() +
        ' reviewed older results were preserved.';
    }
    if (data.unknown_runtime) {
      action.textContent += ' ' + data.unknown_runtime.toLocaleString() +
        ' detection object(s) came from a runtime this install does not' +
        ' recognize and were kept in the local store until matching' +
        ' weights are installed.';
    }
    if (data.classifier_deferred_pending_detection) {
      action.textContent += ' ' +
        data.classifier_deferred_pending_detection.toLocaleString() +
        ' classification object(s) are waiting for a matching detector run' +
        ' — re-run classification after detection to apply them.';
    }
    await loadComputationCacheStatus();
  } catch (error) {
    action.style.color = 'var(--danger)';
    action.textContent = String(error && settingsErrorMessage(error) ? settingsErrorMessage(error) : 'Import failed');
  } finally {
    button.disabled = false;
  }
}

/* ---------- Embedding Cache ---------- */
export async function loadEmbeddingCache() {
  try {
    /** @type {{total_size:number;entries?:{label_count?:number}[]}} */ var d = await safeFetch('/api/embedding-cache', {}, { toast: false });
    /** @type {HTMLElement} */ (document.getElementById('embeddingCacheSize')).textContent = String(formatBytes(d.total_size));
    var entries = d.entries || [];
    var count = entries.filter(entry => !entry.label_count).length;
    var labels = entries.reduce((sum, entry) => sum + (entry.label_count || 0), 0);
    var parts = [];
    if (count) parts.push(count + ' cached label ' + (count === 1 ? 'set' : 'sets'));
    if (labels) parts.push(labels.toLocaleString() + ' reusable species labels');
    /** @type {HTMLElement} */ (document.getElementById('embeddingCacheCount')).textContent = String(parts.join(' · ') || 'empty');
    /** @type {HTMLElement} */ (document.getElementById('clearCacheBtn')).style.display = entries.length > 0 ? '' : 'none';
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('embeddingCacheCount')).textContent = 'could not be read';
  }
}

export async function clearEmbeddingCache() {
  if (!(await confirmInPage({
    title: 'Clear all cached label embeddings?',
    message: 'The next classification run will recompute them (slow on CPU).',
    confirmLabel: 'Clear embeddings',
    danger: true,
  }))) return;
  try {
    await safeFetch('/api/embedding-cache', { method: 'DELETE' });
  } catch(e) { /* safeFetch shows the error. */ }
  loadEmbeddingCache();
}

/* ---------- Scan Roots ---------- */
export async function loadScanRoots() {
  try {
    /** @type {SettingsConfig} */ var cfg = await safeFetch('/api/config', {}, { toast: false });
    var roots = cfg.scan_roots || [];
    if (roots.length === 0) {
      /** @type {HTMLElement} */ (document.getElementById('scanRootsContent')).innerHTML = '<span style="color:var(--text-faint);font-size:13px;">No directories scanned yet. Scan a folder on the Import page to save it here.</span>';
      return;
    }
    var html = '';
    roots.forEach(function(r, i) {
      html += '<div style="display:flex;align-items:center;gap:8px;padding:6px 0;border-bottom:1px solid var(--border-subtle);">';
      html += '<span style="font-size:13px;color:var(--text-secondary);flex:1;font-family:monospace;">' + escapeHtml(r) + '</span>';
      html += '<button data-scan-root-index="' + i + '" style="background:none;border:none;color:var(--text-faint);font-size:14px;cursor:pointer;padding:2px 6px;" title="Remove">&times;</button>';
      html += '</div>';
    });
    /** @type {HTMLElement} */ (document.getElementById('scanRootsContent')).innerHTML = html;
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('scanRootsContent')).innerHTML = '<span style="color:var(--danger);font-size:13px;">Failed to load</span>';
  }
}

/** @param {number} index */ export async function removeScanRoot(index) {
  try {
    /** @type {SettingsConfig} */ var cfg = await safeFetch('/api/config');
    var roots = cfg.scan_roots || [];
    roots.splice(index, 1);
    await safeFetch('/api/config', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ scan_roots: roots }),
    });
  } catch(e) { /* safeFetch shows the error. */ }
  loadScanRoots();
}

export async function cleanKeywords() {
  var status = /** @type {HTMLElement} */ (document.getElementById('cleanKeywordsStatus'));
  status.textContent = String('Checking...');
  status.style.color = '';
  try {
    /** @type {{variants:{name:string;photo_count:number}[];keep:string}[]} */ var dupes = await safeFetch('/api/keywords/duplicates', {}, { toast: false });
    if (dupes.length === 0) {
      status.textContent = String('No duplicates found');
      status.style.color = 'var(--text-dim)';
      return;
    }

    // One row per group: its spellings and the one that is kept.
    var groups = dupes.map(function(d) {
      var variants = d.variants.map(function(v) {
        return '"' + v.name + '" (' + v.photo_count + ' photos)';
      });
      return variants.join(' + ') + '  \u2192  keep "' + d.keep + '"';
    });
    if (!(await confirmInPage({
      title: 'Merge all duplicate keywords?',
      message: dupes.length + ' duplicate group(s) found:',
      details: groups,
      confirmLabel: 'Merge duplicates',
      danger: true,
    }))) {
      status.textContent = String('Cancelled');
      status.style.color = 'var(--text-dim)';
      return;
    }

    var data = await safeFetch('/api/keywords/clean', {method: 'POST'}, { toast: false });
    status.textContent = String('Merged ' + data.merged + ' duplicate(s)');
    status.style.color = 'var(--accent)';
  } catch(e) {
    status.textContent = String('Error: ' + settingsErrorMessage(e));
    status.style.color = 'var(--danger)';
  }
}
