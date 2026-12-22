// Source folders, streamed scan counts, and stalled-scan progress.
// ES module.

import { hideDestStructure } from './destinations.js';
import { selectedFileTypes, selectedImportMode, updateStartGate } from './form.js';
import { configureNewImagesFolderRow } from './new-images.js';
import { clearImportPreviewGrid, retireHideDuplicatesOptIn } from './preview-grid.js';
import { scheduleImportPreview } from './preview.js';
import { state } from './state.js';

/** @param {string} path */
function folderSettings(path) {
  const link = document.createElement('a');
  link.className = 'library-folder-setup';
  link.textContent = 'Keep checking this folder…';
  link.href = '/library?folders=add';
  link.addEventListener('click', () => {
    const recursive = /** @type {HTMLInputElement} */ (document.getElementById('chkRecursive')).checked;
    sessionStorage.setItem('vireo.folder.draft',JSON.stringify({path,recursive}));
  });
  return link;
}

export function renderSources() {
  const list = /** @type {HTMLElement} */ (document.getElementById('sourceList'));
  list.innerHTML = '';
  state.sources.forEach((s, i) => {
    const div = document.createElement('div');
    div.className = 'source-item';
    const span = document.createElement('span');
    span.textContent = s;
    span.style.flex = '1';
    const meta = document.createElement('span');
    meta.className = 'source-meta';
    meta.textContent = sourceCountRowText(state.sourceCounts[s]);
    const btn = document.createElement('button');
    btn.textContent = '×';
    btn.title = 'Remove';
    const removeSource = () => {
      state.sources.splice(i, 1);
      delete state.sourceCounts[s];
      hideDestStructure();
      if (!state.sources.length) {
        clearImportPreviewGrid();
        // Emptying the source list ends this card's session, so the
        // filter retires with it — the row is already hidden here, and
        // carrying the choice into whatever card is added next would
        // filter that one on arrival without the user opting in. Note
        // this is deliberately NOT in clearImportPreviewGrid(): ordinary
        // re-previews clear the grid too and must keep the opt-in.
        retireHideDuplicatesOptIn();
        /** @type {HTMLElement} */ (document.getElementById('previewSummary')).textContent = '';
      }
      renderSources();
      scheduleImportPreview();
    };
    // A captured new-images list keeps its folders: the button leaves one out
    // of this import or puts it back instead of removing the row.
    if (state.newImagesSnapshotId !== null) configureNewImagesFolderRow(div, btn, s);
    else btn.addEventListener('click', removeSource);
    div.appendChild(span);
    div.appendChild(meta);
    if (state.newImagesSnapshotId === null) div.appendChild(folderSettings(s));
    div.appendChild(btn);
    list.appendChild(div);
  });
  renderSourceCountProgress();
  updateStartGate();
}

/** @param {ImportSourceCount} scan */
function sourceScanLooksStalled(scan) {
  return scan.status === 'loading' &&
    scan.storage !== 'local' &&
    Number.isFinite(scan.lastEventAt) &&
    Date.now() - Number(scan.lastEventAt) > state.sourceScanStallMs;
}

/** @param {ImportSourceCount | undefined} scan */
function sourceCountRowText(scan) {
  if (!scan) return 'Waiting to scan';
  if (scan.status === 'queued') {
    return 'Waiting · ' + scan.position + ' of ' + scan.total;
  }
  if (scan.status === 'loading') {
    const elapsed = Math.max(0, Math.floor((Date.now() - Number(scan.startedAt)) / 1000));
    let text = 'Scanning…' + (elapsed ? ' ' + elapsed + 's' : '');
    if (['metadata', 'capture_dates'].includes(scan.stage || '') && scan.found) {
      text = (scan.stage === 'capture_dates' ? 'Reading capture dates…' : 'Reading file info…') +
        (elapsed ? ' ' + elapsed + 's' : '') +
        ' · ' + Number(scan.checked).toLocaleString() + ' of ' +
        Number(scan.found).toLocaleString();
    } else if (Number.isFinite(scan.checked) && Number(scan.checked) > 0) {
      text += ' · ' + Number(scan.checked).toLocaleString() + ' checked' +
        (scan.found
          ? ' (' + Number(scan.found).toLocaleString() + ' photos)'
          : '');
    }
    if (sourceScanLooksStalled(scan)) text += ' · no response';
    return text;
  }
  return scan.text || 'Count unavailable';
}

function renderSourceCountProgress() {
  const el = /** @type {HTMLElement} */ (document.getElementById('sourceCountProgress'));
  if (!el) return;
  // Snapshot mode never runs folder-count scans — the per-source rows show
  // "Captured source folder" text with no `count`, so summing them would
  // render a bogus "N folders counted · 0 photos found" underneath the
  // snapshot's own photo-count message.
  if (state.newImagesSnapshotId !== null) {
    el.textContent = '';
    el.classList.remove('visible');
    return;
  }
  const states = state.sources.map(path => state.sourceCounts[path]).filter((scan) => scan !== undefined);
  const active = states.filter(scan => scan.status === 'loading');
  const queued = states.filter(scan => scan.status === 'queued').length;
  const loaded = states.filter(scan => scan.status === 'loaded');
  const errors = states.filter(scan => scan.status === 'error').length;
  const photos = loaded.reduce((sum, scan) => sum + Number(scan.count || 0), 0);

  if (active.length) {
    const oldestStart = Math.min(...active.map(scan => Number(scan.startedAt)));
    const elapsed = Math.max(0, Math.floor((Date.now() - oldestStart) / 1000));
    const counted = loaded.length + errors;
    const countedText = counted
      ? counted.toLocaleString() + ' folder' + (counted === 1 ? '' : 's') +
        ' counted (' + formatPhotoCount(photos) + ')'
      : 'no folders finished yet';
    const positions = active.map(scan => scan.position).join(' and ');
    const storageKinds = new Set(active.map(scan => scan.storage).filter(Boolean));
    /** @type {Record<string, string>} */ const storageLabels = {
      local: ' on local storage',
      network: ' on network storage',
      removable: ' on removable storage',
    };
    const storageLabel = storageKinds.size === 1
      ? (storageLabels[[...storageKinds][0] || ''] || '')
      : '';
    const stalled = active.some(sourceScanLooksStalled);
    el.textContent = 'Scanning folder' + (active.length === 1 ? ' ' : 's ') +
      positions + ' of ' + active[0]?.total + storageLabel +
      ' · ' + countedText + (queued ? ' · ' + queued + ' waiting' : '') +
      (elapsed ? ' · ' + elapsed + 's elapsed' : '') +
      (stalled
        ? ' · not responding — the storage may be disconnected or slow'
        : '');
    el.classList.add('visible');
    return;
  }
  if (queued) {
    el.textContent = 'Preparing to scan ' + queued + ' folder' +
      (queued === 1 ? '' : 's') + '…';
    el.classList.add('visible');
    return;
  }
  if (states.length && loaded.length + errors === states.length) {
    el.textContent = loaded.length.toLocaleString() + ' folder' +
      (loaded.length === 1 ? '' : 's') + ' counted · ' +
      formatPhotoCount(photos) + ' found' +
      (errors ? ' · ' + errors + ' unavailable' : '');
    el.classList.add('visible');
    return;
  }
  el.textContent = '';
  el.classList.remove('visible');
}

export function selectedSourceCountOptions() {
  const copyMode = state.newImagesSnapshotId === null && selectedImportMode() === 'copy';
  return {
    file_types: copyMode ? selectedFileTypes() : 'both',
    recursive: /** @type {HTMLInputElement} */ (document.getElementById('chkRecursive')).checked,
  };
}

/** @param {number | undefined} n */
function formatPhotoCount(n) {
  const count = Number(n || 0);
  return count.toLocaleString() + ' photo' + (count === 1 ? '' : 's');
}

export function refreshSourceCounts() {
  // Counts ride the shared preview traversal — one walk feeds the
  // per-folder rows and the grid. A named handler because every option
  // control's data-import-on binding calls it.
  scheduleImportPreview();
}

export function ensureSourceCountClock() {
  if (!state.sourceCountTickTimer) {
    state.sourceCountTickTimer = setInterval(updateSourceCountClock, 1000);
  }
}

function stopSourceCountClock() {
  if (state.sourceCountTickTimer) {
    clearInterval(state.sourceCountTickTimer);
    state.sourceCountTickTimer = null;
  }
}

function updateSourceCountClock() {
  const metas = /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#sourceList .source-meta'));
  state.sources.forEach((sourcePath, index) => {
    if (metas[index]) metas[index].textContent =
      sourceCountRowText(state.sourceCounts[sourcePath]);
  });
  renderSourceCountProgress();
  // Self-stopping: an aborted stream with no successor leaves no active
  // states, so the next tick retires the timer instead of leaking it.
  const anyActive = state.sources.some(path => {
    const scan = state.sourceCounts[path];
    return scan && (scan.status === 'loading' || scan.status === 'queued');
  });
  if (!anyActive) stopSourceCountClock();
}

// -- Shared preview traversal --------------------------------------------
// The stream endpoint walks every source folder once, with storage-aware
// concurrency decided server-side, and narrates the walk as frames. These
// appliers translate frames into the per-folder row states.

/** @param {ImportScanFrame} frame */
function applyFolderPreviewStreamFrame(frame) {
  if (frame.type === 'policy') {
    (frame.sources || []).forEach(src => {
      if (!state.sources.includes(src.path)) return;
      state.sourceCounts[src.path] = {
        status: 'queued',
        position: Number(src.position),
        total: Number(src.total),
        storage: src.storage,
      };
    });
    ensureSourceCountClock();
    renderSources();
    return;
  }
  const scan = state.sourceCounts[frame.path];
  if (frame.type === 'folder_started') {
    if (!scan) return;
    scan.status = 'loading';
    scan.startedAt = Date.now();
    scan.lastEventAt = Date.now();
    if (frame.storage) scan.storage = frame.storage;
    renderSources();
    return;
  }
  if (frame.type === 'folder_progress') {
    if (!scan || scan.status !== 'loading') return;
    scan.checked = Number(frame.checked);
    scan.found = Number(frame.found);
    scan.stage = frame.stage;
    scan.lastEventAt = Date.now();
    updateSourceCountClock();
    return;
  }
  if (frame.type === 'folder_done') {
    if (!scan) return;
    state.sourceCounts[frame.path] = {
      status: frame.error ? 'error' : 'loaded',
      count: Number(frame.count || 0),
      text: frame.error ? 'Count unavailable' : formatPhotoCount(frame.count),
    };
    renderSources();
  }
}

function totalDiscoveredSoFar() {
  return state.sources.reduce((sum, path) => {
    const scan = state.sourceCounts[path];
    if (!scan) return sum;
    if (scan.status === 'loaded') return sum + Number(scan.count || 0);
    if (scan.status === 'loading' && Number.isFinite(scan.found)) {
      return sum + Number(scan.found);
    }
    return sum;
  }, 0);
}

// Reads the folder-preview stream, applying scan-progress frames as they
// arrive, and returns the final done payload (the old synchronous
// folder-preview response shape) — or null if the stream ended without one.
/** @param {Response} resp @param {number} requestSeq */
export async function readFolderPreviewStream(resp, requestSeq) {
  const reader = /** @type {ReadableStream<Uint8Array>} */ (resp.body).getReader();
  const decoder = new TextDecoder();
  const summary = /** @type {HTMLElement} */ (document.getElementById('previewSummary'));
  let buffer = '';
  /** @type {ImportPreviewPayload | null} */ let done = null;
  for (;;) {
    const r = await reader.read();
    if (r.done) break;
    buffer += decoder.decode(r.value, { stream: true });
    const parts = buffer.split('\n\n');
    buffer = parts.pop() || '';
    for (const part of parts) {
      const m = part.match(/^data: (.+)$/m);
      if (!m) continue;
      /** @type {ImportPreviewPayload} */ let frame;
      try {
        frame = JSON.parse(m[1] || '');
      } catch (e) {
        continue; // partial frame
      }
      if (frame.type === 'done') {
        done = frame;
        continue;
      }
      // A newer preview owns the rows now; keep draining so the final
      // done frame (needed for nothing, but cheap) doesn't wedge parsing.
      if (requestSeq !== state.importPreviewSeq) continue;
      applyFolderPreviewStreamFrame(frame);
      if (frame.type === 'folder_progress' || frame.type === 'folder_done') {
        const found = totalDiscoveredSoFar();
        summary.textContent = 'Discovering files…' +
          (found ? ' ' + found.toLocaleString() + ' found so far' : '');
      }
    }
  }
  if (requestSeq === state.importPreviewSeq) stopSourceCountClock();
  return done;
}

// A preview run that failed outright would otherwise strand rows on
// "Scanning…" with no walker behind them.
export function failActiveSourceScans() {
  let changed = false;
  state.sources.forEach(path => {
    const scan = state.sourceCounts[path];
    if (scan && (scan.status === 'loading' || scan.status === 'queued')) {
      state.sourceCounts[path] = { status: 'error', count: 0, text: 'Count unavailable' };
      changed = true;
    }
  });
  stopSourceCountClock();
  if (changed) renderSources();
}

// A validation failure can supersede and abort a real traversal before the
// replacement run reaches discovery. Those old loading/queued states no
// longer have a walker behind them, but they are not scan failures either.
// Return every row to the neutral pre-scan state until the options are valid.
// Completed/error rows describe the old filter just as much as active rows
// do, so retaining them would show stale counts after validation aborts.
export function resetActiveSourceScans() {
  let changed = false;
  state.sources.forEach(path => {
    const scan = state.sourceCounts[path];
    if (scan) {
      delete state.sourceCounts[path];
      changed = true;
    }
  });
  stopSourceCountClock();
  if (changed) renderSources();
}

// Belt-and-suspenders against a stream whose per-folder frames were missed
// (e.g. a stub or proxy that only delivers the final frame): the done
// payload's per-source totals settle any row still waiting or scanning.
/** @param {Record<string, number> | undefined} counts */
export function applyDoneFrameSourceCounts(counts) {
  if (!counts || typeof counts !== 'object' || Array.isArray(counts)) return;
  let changed = false;
  state.sources.forEach(path => {
    if (!Object.prototype.hasOwnProperty.call(counts, path)) return;
    const scan = state.sourceCounts[path];
    if (scan && (scan.status === 'loaded' || scan.status === 'error')) return;
    state.sourceCounts[path] = {
      status: 'loaded',
      count: Number(counts[path] || 0),
      text: formatPhotoCount(counts[path]),
    };
    changed = true;
  });
  stopSourceCountClock();
  if (changed) renderSources();
}

/** @param {string} path */
export function addSourcePath(path) {
  const v = (path || '').trim();
  if (!v) return false;
  if (!state.sources.includes(v)) {
    state.sources.push(v);
    hideDestStructure();
    renderSources();
    scheduleImportPreview();
    return true;
  }
  return false;
}

export function addSource() {
  const input = /** @type {HTMLInputElement} */ (document.getElementById('sourceInput'));
  const v = (input.value || '').trim();
  if (!v) return;
  addSourcePath(v);
  input.value = '';
}
