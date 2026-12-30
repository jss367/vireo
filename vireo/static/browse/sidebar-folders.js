/* Browse: folder tree sidebar and folder local/archive status. ES module (see
   browse/README.md). */
import { state } from './state.js';
import {
  VireoFilter, VireoViewPreferences, speciesNavigation, escapeAttr, escapeHtml, localFolderData, pendingArchives, safeFetch,
} from './shared.js';
import { loadCalendarData } from './calendar.js';
import { refreshEmptyGridState } from './grid.js';
import { loadSummary } from './detail.js';
import { selection } from './selection-state.js';
import { clearOfflineCollectionState, syncSidebarHighlights } from './sidebar-collections.js';
import { reloadBrowseResults } from './view-controls.js';
import { bindBrowseMarkup } from './markup.js';

/* ---------- Folder Tree ---------- */
function reconcileFolderLoadRenders() {
  // Do not render an older successful response while any newer request is
  // still pending. Once every newer request has failed, fall back to the
  // newest success instead of leaving the pre-transition tree in the DOM.
  // This handles both completion orders: success-before-failure and
  // failure-before-success.
  var gen = state.folderLoadGen;
  while (gen > state.folderRenderDecisionGen) {
    var loadState = state.folderLoadStates[gen];
    if (!loadState || loadState.status === 'pending') return;
    if (loadState.status === 'success') {
      var shouldRender = !loadState.shouldRender || loadState.shouldRender();
      state.folderRenderDecisionGen = gen;
      if (shouldRender) {
        applyFolderSnapshot(loadState);
      }
      Object.keys(state.folderLoadStates).forEach(function(key) {
        if (Number(key) <= state.folderLoadGen) delete state.folderLoadStates[key];
      });
      return;
    }
    gen--;
  }
}

// Resolve against the rows still on screen when the winning request lands.
// A click made during the request takes precedence over the old selection.
function applyFolderSnapshot(/** @type {BrowseLoadState<BrowseFolder[]>} */ snapshot) {
  const rows = snapshot.data || [];
  const sameWorkspace = snapshot.workspaceId === state.browseWorkspaceId;
  const changed = sameWorkspace && (snapshot.archiveVersion || 0) > state.archiveVersion;
  const moved = /** @type {Map<number, number>} */ (new Map());
  const expanded = /** @type {Set<number>} */ (new Set());
  let reload = false;
  if (changed) {
    const sources = new Map(state.browseFolderRows.map(row => [row.path, row.id]));
    const previous = new Map(state.browseFolderRows.map(row => [row.id, row]));
    const parents = new Map(rows.map(row => [row.id, row.parent_id]));
    const affected = /** @type {Set<number>} */ (new Set());
    for (const row of rows) {
      if (!row.archived_from) continue;
      let received = previous.get(row.id)?.photo_count !== row.photo_count;
      for (const path of row.archived_from) {
        const oldId = sources.get(path);
        if (oldId != null) {
          moved.set(oldId, row.id);
          received = true;
        }
      }
      // A root merge also covers old archive siblings with no staged counterpart.
      if (!received) continue;
      let id = /** @type {number | null | undefined} */ (row.id);
      while (id && !affected.has(id)) {
        affected.add(id);
        id = parents.get(id);
      }
    }
    followArchivedFolder(moved);
    if (state.activeFolderId && affected.has(state.activeFolderId)) {
      reload = true;
      let parent = parents.get(state.activeFolderId);
      while (parent) {
        expanded.add(parent);
        parent = parents.get(parent);
      }
    }
  }

  // Keep Remove pinned to the library that supplied the rendered rows.
  if (snapshot.workspaceId != null) state.browseWorkspaceId = snapshot.workspaceId;
  state.archiveVersion = snapshot.archiveVersion || 0;
  state.offlinePhotoCount = snapshot.offlinePhotoCount || 0;
  if (sameWorkspace) {
    document.querySelectorAll('#folderTree .tree-children.open').forEach(branch => {
      const id = Number(branch.previousElementSibling?.getAttribute('data-folder-id'));
      expanded.add(moved.get(id) || id);
    });
  }
  folderCounts = null;
  countRequest = '';
  countGeneration++;
  renderFolderTree(rows, expanded);
  refreshEmptyGridState();
  speciesNavigation.refresh(true);
  if (reload) {
    reloadBrowseResults({
      preserveCollection: true, preserveAnchor: true, focusAnchor: true, preserveViewport: true,
      preserveScroll: selection.batchIds.size > 0
    });
    loadSummary();
    if (state.timelineMode) loadCalendarData();
  }
}

function followArchivedFolder(/** @type {Map<number, number>} */ moved) {
  if (state.activeFolderId) {
    state.activeFolderId = moved.get(state.activeFolderId) || state.activeFolderId;
  }
  const url = new URL(window.location.href);
  const original = Number(url.searchParams.get('folder_id'));
  const destination = moved.get(original);
  if (destination && destination !== original) {
    url.searchParams.set('folder_id', String(destination));
    window.history.replaceState(window.history.state, '', url);
  }
}

export async function loadFolders(/** @type {{shouldRender?: () => boolean, workspaceId?: number}} */ opts = {}) {
  var myGen = ++state.folderLoadGen;
  state.folderLoadStates[myGen] = {
    status: 'pending',
    shouldRender: opts && opts.shouldRender
  };
  try {
    // One request returns both the tree and the library it was scoped
    // to, so ``browseWorkspaceId`` moves in lockstep with
    // ``browseFolderRows`` no matter what another tab does in between.
    // A parallel ``/api/catalog`` call would leave a window
    // where /api/folders and /api/catalog can disagree; it would
    // also drag the expensive per-root workspace_photo_count query into
    // every sidebar refresh.
    var payload = await safeFetch(
      '/api/folders?with_workspace=1&archive_since=' + state.archiveVersion, {}, { toast: false }
    );
    var data = (payload && payload.folders) || [];
    var loadState = state.folderLoadStates[myGen];
    if (!loadState) return data;
    if (opts.workspaceId != null && Number(payload.active_workspace_id) !== opts.workspaceId) {
      loadState.status = 'failure';
      reconcileFolderLoadRenders();
      return null;
    }
    loadState.archiveVersion = payload.archive_version;
    loadState.offlinePhotoCount = Number(payload.offline_photo_count) || 0;
    loadState.status = 'success';
    loadState.data = data;
    loadState.workspaceId = (payload && payload.active_workspace_id != null)
      ? Number(payload.active_workspace_id) : null;
    reconcileFolderLoadRenders();
    return data;
  } catch(e) {
    var failedState = state.folderLoadStates[myGen];
    if (failedState) {
      failedState.status = 'failure';
      reconcileFolderLoadRenders();
    }
    // Signal failure to callers that gate destructive decisions (e.g. the
    // health refresh clearing ``activeFolderId``) on a successful fetch.
    // A DOM/cache-based check after a swallowed failure sees the stale
    // tree and preserves a folder that just went missing, then reloads
    // its now-unavailable scope into an empty grid — the advanced navbar
    // snapshot means later polls see no transition to repair it.
    return null;
  }
}

// A visible parent or a staging badge already distinguishes many names.
// Only compare siblings that would still read alike, growing their parent
// paths one segment at a time until each label is unique.
function folderParentLabels(/** @type {BrowseFolder[]} */ siblings) {
  const groups = /** @type {Map<string, BrowseFolder[]>} */ (new Map());
  const labels = /** @type {Map<number, string>} */ (new Map());
  for (const folder of siblings) {
    const key = (folder.is_staged ? 'staged:' : 'folder:') + folder.name;
    const group = groups.get(key);
    if (group) group.push(folder);
    else groups.set(key, [folder]);
  }
  for (const group of groups.values()) {
    if (group.length < 2) continue;
    let remaining = group.map(folder => ({
      id: folder.id,
      parts: (folder.path || '').split(/[\\/]+/).filter(Boolean).slice(0, -1)
    }));
    for (let depth = 1; remaining.length; depth++) {
      const counts = /** @type {Map<string, number>} */ (new Map());
      for (const {id, parts} of remaining) {
        const label = parts.slice(-depth).join('/') || '/';
        labels.set(id, label);
        counts.set(label, (counts.get(label) || 0) + 1);
      }
      remaining = remaining.filter(({id, parts}) =>
        parts.length > depth && counts.get(labels.get(id) || '') !== 1);
    }
  }
  return labels;
}

/** @typedef {{id: number, total: number, latest: string | null}} FolderCount */
const folderMode = /** @type {HTMLSelectElement} */ (document.getElementById('folderMode'));
const subtree = /** @type {HTMLInputElement} */ (document.getElementById('folderSubtree'));
/** @type {Map<number, FolderCount> | null} */
let folderCounts = null;
let countRequest = '';
let countGeneration = 0;
const countNotice = /** @type {HTMLElement} */ (document.getElementById('folderCountNotice'));
/** @typedef {{body: string; filtered: boolean; force: boolean}} FolderScope */
/** @type {FolderScope | null} */
let folderScope = null;
const openFolders = new Set(/** @type {number[]} */ ([]));

function redrawFolders() {
  const focused = document.activeElement?.closest('#folderTree [data-folder-id]')?.getAttribute('data-folder-id');
  renderFolderTree(state.browseFolderRows.filter(f => !f.__synthetic_missing_local), openFolders);
  const target = focused && document.querySelector('#folderTree [data-folder-id="' + focused + '"]');
  if (target instanceof HTMLElement) target.focus({preventScroll: true});
}

/** @param {FolderScope} detail */
async function loadFolderCounts({body, filtered, force}) {
  // The initial tree already has direct library counts. Only List needs
  // last-capture dates, so skip the catalog scan for an unfiltered tree.
  if (!filtered && folderMode.value !== 'list') {
    if (countRequest || !countNotice.hidden) {
      countNotice.hidden = true;
      countGeneration++;
      countRequest = '';
      folderCounts = null;
      redrawFolders();
    }
    return;
  }
  if (!force && countRequest === body) return;
  const seq = ++countGeneration;
  countRequest = body;
  try {
    /** @type {{workspace_id: number; folders: FolderCount[]}} */
    const result = await safeFetch('/api/browse/navigation/folders', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body,
    }, {toast: false});
    if (seq !== countGeneration) return;
    if (result.workspace_id !== state.browseWorkspaceId) throw new Error('Library changed');
    countNotice.hidden = true;
    folderCounts = new Map(result.folders.map(row => [row.id, row]));
    redrawFolders();
  } catch {
    if (seq !== countGeneration) return;
    countNotice.hidden = false;
    countRequest = '';
    folderCounts = null;
    redrawFolders();
  }
}

export function bindFolderPresentation() {
  document.getElementById('retryFolderCounts')?.addEventListener('click', () => {
    if (folderScope) loadFolderCounts({...folderScope, force: true});
  });
  folderMode.value = VireoViewPreferences.read('vireo.folders.mode') || 'compact';
  if (!folderMode.value) folderMode.value = 'compact';
  subtree.checked = !speciesNavigation.selection()?.direct;
  document.getElementById('clearFolder')?.addEventListener('click', () => {
    if (state.activeFolderId) filterByFolder(state.activeFolderId);
  });
  folderMode.addEventListener('change', () => {
    VireoViewPreferences.write('vireo.folders.mode', folderMode.value);
    if (folderScope) loadFolderCounts({...folderScope, force: false});
    redrawFolders();
  });
  subtree.addEventListener('change', () => {
    if (state.activeFolderId) {
      speciesNavigation.folderChanged(!subtree.checked);
      reloadBrowseResults({preserveAnchor: true, focusAnchor: true});
      loadSummary();
      if (state.timelineMode) loadCalendarData();
    }
    redrawFolders();
  });
  document.addEventListener('vireo:folder-scope', event => {
    const detail = /** @type {CustomEvent} */ (event).detail;
    folderScope = detail;
    loadFolderCounts(detail);
  });
  document.getElementById('folderTree')?.addEventListener('keydown', event => {
    if (!(event.target instanceof HTMLElement) || !event.target.matches('.tree-item')) return;
    const row = event.target;
    if (event.key === 'Enter' || event.key === ' ') row.click();
    else if (event.key === 'ArrowUp' || event.key === 'ArrowDown') {
      const visible = Array.from(document.querySelectorAll('#folderTree .tree-item')).filter(el => el.getClientRects().length);
      const next = visible[visible.indexOf(row) + (event.key === 'ArrowUp' ? -1 : 1)];
      if (next instanceof HTMLElement) next.focus();
    } else if (event.key === 'ArrowRight' || event.key === 'ArrowLeft') {
      if (row.nextElementSibling?.classList.contains('open') === (event.key === 'ArrowLeft')) {
        const toggle = row.querySelector('.tree-toggle');
        if (toggle instanceof HTMLElement) toggle.click();
      }
    } else return;
    event.stopPropagation();
    event.preventDefault();
  });
}

/** @param {BrowseFolder[]} rows @param {Record<string, BrowseFolder[]>} byParent
 * @param {Record<string, unknown>} archived @param {Set<number>} expanded */
function folderLayout(rows, byParent, archived, expanded) {
  const mode = folderMode.value;
  const list = mode === 'list';
  for (const id of expanded) openFolders.add(id);
  const direct = (/** @type {BrowseFolder} */ f) => folderCounts
    ? folderCounts.get(f.id)?.total || 0 : f.photo_count || 0;
  const boundary = (/** @type {BrowseFolder} */ f) => f.is_staged || archived[f.id] ||
    f.__synthetic_missing_local || displayedLocalStatuses[f.id] || (f.status && f.status !== 'ok');
  const root = list ? rows.filter(f => f.photo_count || boundary(f) || f.id === state.activeFolderId)
    .sort((a, b) => (folderCounts?.get(b.id)?.latest || '').localeCompare(folderCounts?.get(a.id)?.latest || '') ||
      a.path.localeCompare(b.path)) : byParent.root || [];
  /** @param {BrowseFolder} f */
  function visibleChild(f) {
    // Never elide a library root, a storage boundary, a fork, or a folder
    // with its own files, even when those files fail the current filters.
    while (mode === 'compact' && f.parent_id && !f.is_workspace_root && !boundary(f) &&
        !f.photo_count && f.id !== state.activeFolderId && byParent[f.id]?.length === 1) {
      const child = byParent[f.id]?.[0];
      if (!child) break;
      f = child;
    }
    return f;
  }
  /** @param {number | string} parent */
  function children(parent) {
    return parent === 'root' ? root : list ? [] : (byParent[parent] || []).map(visibleChild);
  }
  /** @param {BrowseFolder} f @param {number | string} parent */
  function pathLabel(f, parent) {
    if (mode === 'full' || list || (parent !== 'root' && parent !== f.parent_id)) return f.path;
    return '';
  }
  return {children, direct, pathLabel, open: openFolders, includeChildren: subtree.checked};
}

export function renderFolderTree(
  /** @type {BrowseFolder[]} */ folders,
  /** @type {Set<number>} */ expanded = new Set()
) {
  var rows = folders.slice();
  var byParent = /** @type {Record<string, BrowseFolder[]>} */ ({});
  rows.forEach(function(f) {
    var pid = f.parent_id || 'root';
    if (!byParent[pid]) byParent[pid] = [];
    byParent[pid]?.push(f);
  });

  // Ask folderLocalStatuses for any phantom top-level rows it had to
  // synthesize because a missing local root has no visible ancestor. These
  // rows carry the LOCAL ISSUE / SYNCING badge for a folder /api/folders no
  // longer returns; without injecting them the badge has nowhere to
  // render.
  var statusResult = folderLocalStatuses(rows, byParent, {wantsSynthetic: true});
  (statusResult.synthetic || []).forEach(function(row) {
    if (rows.some(function(f) { return Number(f.id) === Number(row.id); })) return;
    rows.push(row);
    if (!byParent['root']) byParent['root'] = [];
    byParent['root'].push(row);
  });
  state.browseFolderRows = rows;
  displayedLocalStatuses = statusResult.statuses;
  var archiveStatuses = pendingArchiveFolderStatuses();
  const layout = folderLayout(rows, byParent, archiveStatuses, expanded);

  // Single post-order pass: each subtree's rollup is computed once and cached.
  // (Per-node recomputation during render would be O(n^2) on deep trees.)
  var rolledUp = /** @type {Record<string, number>} */ ({});
  function computeRollup(/** @type {BrowseFolder} */ f) {
    var total = layout.direct(f);
    (byParent[f.id] || []).forEach(function(c) { total += computeRollup(c); });
    rolledUp[f.id] = total;
    return total;
  }
  (byParent['root'] || []).forEach(computeRollup);

  function buildTree(/** @type {number | string} */ parentId, /** @type {number} */ depth) {
    var children = layout.children(parentId);
    const parentLabels = folderParentLabels(children);
    var html = '';
    children.forEach(function(f) {
      var hasChildren = layout.children(f.id).length > 0;
      var indent = '';
      for (var i = 0; i < depth; i++) indent += '<span class="tree-indent"></span>';
      const open = layout.open.has(f.id);
      var toggle = hasChildren ? '<span class="tree-toggle" role="button" aria-expanded="' + open +
        '" aria-label="' + (open ? 'Collapse ' : 'Expand ') + escapeAttr(f.name || f.path) + '" data-browse-on="click:toggleTree">' +
        (open ? '&#9660;' : '&#9654;') + '</span>' : '<span class="tree-indent"></span>';
      const parentLabel = layout.pathLabel(f, parentId) || parentLabels.get(f.id);
      const count = countNotice.hidden ? (layout.includeChildren ? rolledUp[f.id] : layout.direct(f)) : '—';
      const meaning = layout.includeChildren ? 'Including subfolders' : 'In this folder only';
      var activeClass = state.activeFolderId === f.id ? ' active' : '';
      var partialBadge = f.status === 'partial'
        ? '<button type="button" class="folder-status-partial" aria-haspopup="dialog" ' +
          'aria-label="Partial scan of ' + escapeAttr(f.name || f.path) + '" ' +
          'title="View scan details and rescan this folder" data-browse-arg="' + f.id + '" ' +
          'data-browse-on="click:showPartialScan keydown:partialScanKey">partial</button>'
        : '';
      html += '<div class="tree-item' + activeClass + '" tabindex="0" data-browse-on="click:filterByFolder" data-folder-id="' + f.id + '" data-workspace-root="' + (f.is_workspace_root ? '1' : '0') + '">' +
        indent + toggle +
        '<span class="folder-label">' +
          '<span class="folder-name"' + (f.path ? ' title="' + escapeAttr(f.path) + '"' : '') + '>' +
            escapeHtml(f.name || f.path.split('/').pop() || f.path) + '</span>' +
          (parentLabel ? '<span class="folder-parent" title="' + escapeAttr(f.path) + '">' +
            escapeHtml(parentLabel) + '</span>' : '') +
        '</span>' +
        '<span class="folder-local-status-slot">' + folderLocalStatusMarkup(displayedLocalStatuses[f.id]) + '</span>' +
        '<span class="folder-archive-status-slot">' + folderArchiveStatusMarkup(archiveStatuses[f.id], f.id, f.is_staged) + '</span>' +
        partialBadge +
        (f.status === 'missing' ? '<span class="folder-offline">Offline</span>' : '') +
        '<span class="count" title="' + meaning + '">' + count + '</span>' +
      '</div>';
      if (hasChildren) {
        html += '<div class="tree-children' + (open ? ' open' : '') + '">' + buildTree(f.id, depth + 1) + '</div>';
      }
    });
    return html;
  }

  var folderTree = /** @type {HTMLElement} */ (document.getElementById('folderTree'));
  folderTree.innerHTML = buildTree('root', 0);
  bindBrowseMarkup(folderTree);
}

/** @overload @param {BrowseFolder[]} folders @param {Record<string, BrowseFolder[]>} byParent @param {{wantsSynthetic: true}} options @returns {BrowseFolderStatusResult} */
/** @overload @param {BrowseFolder[]} folders @param {Record<string, BrowseFolder[]>} byParent @param {{wantsSynthetic?: false}} [options] @returns {Record<string, BrowseFolderStatus>} */
function folderLocalStatuses(/** @type {BrowseFolder[]} */ folders, /** @type {Record<string, BrowseFolder[]>} */ byParent, /** @type {{wantsSynthetic?: boolean} | undefined} */ options) {
  var wantsSynthetic = !!(options && options.wantsSynthetic);
  var localData = localFolderData();
  if (!localData || localData.legacy_workspace_session) {
    return wantsSynthetic ? {statuses: {}, synthetic: []} : {};
  }

  /** @type {BrowseLocalStatusScan} */
  var scan = {rowsById: {}, direct: {}, visibleIdsByRoot: {}, syntheticRoots: [], syntheticIds: {}};
  folders.forEach(function(/** @type {BrowseFolder} */ folder) { scan.rowsById[Number(folder.id)] = folder; });
  (localData.folders || []).forEach(function(item) {
    if (item) recordLocalFolder(scan, item);
  });
  (localData.jobs || []).forEach(function(job) { recordLocalJob(scan, job); });
  var result = spreadFolderStatuses(scan, byParent);
  if (wantsSynthetic) {
    return {statuses: result, synthetic: scan.syntheticRoots};
  }
  return result;
}

// Job payloads report their target as the local root_folder_id, but a
// visible library folder may be covered by a shared ancestor whose
// root_folder_id isn't itself in the library's tree. Map each covering
// root back to the visible requested_folder_id(s) so sync/discard badges
// update instead of freezing on LOCAL. Each entry carries ``fallback``
// so job status can inherit whether the visible id is the covering root
// itself (direct — spread through the subtree) or a fallback anchor
// standing in for a hidden session (do not spread).
function recordFolderMapping(
  /** @type {Record<string, {visibleId: number, fallback: boolean}[]>} */ visibleIdsByRoot,
  /** @type {number} */ rootId, /** @type {number} */ visibleId, /** @type {boolean} */ isFallback
) {
  if (!rootId) return;
  if (!visibleIdsByRoot[rootId]) visibleIdsByRoot[rootId] = [];
  for (var i = 0; i < visibleIdsByRoot[rootId].length; i++) {
    if (visibleIdsByRoot[rootId][i]?.visibleId === visibleId) {
      // A direct match on this visible id trumps a fallback mapping: a
      // job on the covering root then propagates to the folder's own
      // subtree instead of stopping at the fallback anchor.
      if (!isFallback) Object.assign(visibleIdsByRoot[rootId][i] || {}, {fallback: false});
      return;
    }
  }
  visibleIdsByRoot[rootId].push({visibleId: visibleId, fallback: isFallback});
}

function recordLocalFolder(/** @type {BrowseLocalStatusScan} */ scan, /** @type {BrowseLocalFolder} */ item) {
  var requestedId = Number(item.requested_folder_id || item.root_folder_id);
  var visibleId = requestedId;
  var isFallback = false;
  if (!scan.rowsById[visibleId]) {
    // The requested folder isn't in the tree — commonly because
    // check_folder_health flipped its rebased folders.path to 'missing'
    // when the managed local directory was unmounted or deleted, so
    // /api/folders now excludes it. Dropping the item here loses the
    // LOCAL ISSUE / SYNCING badge exactly when the local copy needs
    // attention. Fall back to the nearest visible ancestor so the
    // status surfaces on the enclosing folder instead.
    var ancestorId = Number(item.visible_ancestor_folder_id || 0);
    if (ancestorId && scan.rowsById[ancestorId]) {
      visibleId = ancestorId;
      isFallback = true;
    } else if (item.state === 'remote') {
      // A purely remote library root that /api/folders doesn't
      // return (unmounted, never staged) has nothing local to badge.
      // Synthesizing a phantom here would restore every such root as
      // a clickable zero-count folder with no local-status badge,
      // effectively resurrecting missing remote folders in Browse.
      // Skip it entirely.
      return;
    } else {
      // A top-level library root that has gone missing has no
      // visible ancestor to attach the badge to. Without a synthesized
      // entry the recovery state disappears entirely — the user loses
      // the only signal that their local copy needs attention. Emit a
      // phantom top-level row so renderFolderTree can inject a
      // ``.tree-item`` that carries the LOCAL ISSUE / SYNCING badge.
      if (!scan.syntheticIds[requestedId]) {
        scan.syntheticIds[requestedId] = true;
        var syntheticName = String(item.folder_name || '').trim() ||
          'Missing local folder';
        // Seed the synthesized row with the root's real library photo
        // count from workspace_status(). Hard-coding 0 would make the only
        // visible entry for a top-level missing local root read as an
        // empty folder even when the recovery session covers hundreds of
        // photos, which mis-cues users toward discarding it.
        var syntheticCount = Number(item.workspace_photo_count || 0);
        var syntheticRow = {path: '',
          id: requestedId,
          parent_id: null,
          name: syntheticName,
          photo_count: syntheticCount,
          status: 'missing',
          __synthetic_missing_local: true
        };
        scan.syntheticRoots.push(syntheticRow);
        scan.rowsById[requestedId] = syntheticRow;
      }
      visibleId = requestedId;
    }
  }
  var rootId = Number(item.root_folder_id || requestedId);
  recordFolderMapping(scan.visibleIdsByRoot, rootId, visibleId, isFallback);
  if (item.state === 'remote') return;
  scan.direct[visibleId] = localFolderStatus(item, isFallback);
}

function localFolderStatus(/** @type {BrowseLocalFolder} */ item, /** @type {boolean} */ isFallback) {
  var changes = item.changes || {};
  var changeCount = Number(changes.created || 0) +
    Number(changes.modified || 0) + Number(changes.deleted || 0);
  if (item.state === 'recovery' || item.changes_error) {
    return {
      kind: 'recovery',
      label: 'LOCAL ISSUE',
      description: item.recovery_kind === 'sync'
        ? 'Local sync needs attention'
        : 'Local copy needs attention',
      fallback: isFallback
    };
  }
  return {
    kind: item.state === 'staging' ? 'updating' : 'local',
    label: item.state === 'staging' ? 'COPYING' : 'LOCAL',
    description: changeCount
      ? 'Working locally · ' + changeCount + ' unsynced change' + (changeCount === 1 ? '' : 's')
      : 'Working locally',
    fallback: isFallback
  };
}

function recordLocalJob(/** @type {BrowseLocalStatusScan} */ scan, /** @type {BrowseFolderJob} */ job) {
  const jobStatus = /** @type {Record<string, [string, string]>} */ ({
    'work-locally-folder-stage': ['COPYING', 'Copying locally'],
    'work-locally-folder-sync': ['SYNCING', 'Syncing local changes to source storage'],
    'work-locally-folder-discard': ['REMOVING', 'Removing the local copy']
  })[job.type];
  if (!jobStatus) return;
  (job.folder_ids || []).forEach(function(rawId) {
    var id = Number(rawId);
    var targets = /** @type {{visibleId: number, fallback: boolean}[]} */ ([]);
    if (scan.rowsById[id]) targets.push({visibleId: id, fallback: false});
    (scan.visibleIdsByRoot[id] || []).forEach(function(mapping) {
      for (var ti = 0; ti < targets.length; ti++) {
        if (targets[ti]?.visibleId === mapping.visibleId) {
          if (!mapping.fallback) Object.assign(targets[ti] || {}, {fallback: false});
          return;
        }
      }
      targets.push({visibleId: mapping.visibleId, fallback: mapping.fallback});
    });
    targets.forEach(function(target) {
      scan.direct[target.visibleId] = {
        kind: 'updating',
        jobId: job.id,
        label: jobStatus[0],
        description: jobStatus[1],
        fallback: target.fallback
      };
    });
  });
}

function spreadFolderStatuses(/** @type {BrowseLocalStatusScan} */ scan, /** @type {Record<string, BrowseFolder[]>} */ byParent) {
  var result = /** @type {Record<string, BrowseFolderStatus>} */ ({});
  function markDescendants(/** @type {number} */ folderId, /** @type {BrowseFolderStatus | undefined} */ status) {
    if (!status) return; result[folderId] = status;
    // Fallback anchors represent a hidden subtree that could not be
    // shown. Propagating the anchor's status through unrelated visible
    // siblings would mislabel healthy remote folders as LOCAL ISSUE /
    // SYNCING / REMOVING.
    if (status && status.fallback) return;
    (byParent[folderId] || []).forEach(function(child) {
      markDescendants(Number(child.id), status);
    });
  }
  Object.keys(scan.direct).forEach(function(rawId) {
    markDescendants(Number(rawId), scan.direct[rawId]);
  });

  Object.keys(scan.direct).forEach(function(rawId) {
    var current = scan.rowsById[Number(rawId)];
    var parentId = current ? current.parent_id : null;
    var seen = /** @type {Record<string, boolean>} */ ({});
    while (parentId != null && !seen[parentId]) {
      seen[parentId] = true;
      if (!scan.direct[parentId]) {
        result[parentId] = {
          kind: 'mixed',
          label: 'SOME LOCAL',
          description: 'Contains folders that are working locally'
        };
      }
      current = scan.rowsById[Number(parentId)];
      parentId = current ? current.parent_id : null;
    }
  });
  return result;
}

// Include inherited copies and shared roots when choosing the row action.
/** @type {Record<string, BrowseFolderStatus>} */
let displayedLocalStatuses = {};

/** @param {number} id */
export function displayedLocalStatus(id) {
  return displayedLocalStatuses[id];
}

function pendingArchiveFolderStatuses() {
  // "Kept locally" photos are an import that was processed in Vireo's
  // staging directory and has not been copied to its destination yet. The
  // staging tree is in the catalog like any other folder, so without this
  // badge the sidebar row is indistinguishable from a folder that already
  // lives on the destination storage.
  var items = pendingArchives();
  if (!Array.isArray(items)) return {};
  var statuses = /** @type {Record<string, BrowseFolderStatus>} */ ({});
  items.forEach(function(item) {
    if (!item || !Array.isArray(item.folder_ids)) return;
    var sending = item.state === 'sending';
    var destination = item.destination
      ? ' to ' + item.destination
      : ' to its destination';
    var description = sending
      ? 'Kept locally — being copied' + destination + ' now'
      : 'Kept locally — still in Vireo’s staging folder, not copied' +
        destination + ' yet. Open this badge for NAS transfer options.';
    item.folder_ids.forEach(function(rawId) {
      statuses[Number(rawId)] = {
        kind: sending ? 'pending-archive updating' : 'pending-archive',
        label: sending ? 'SENDING' : 'KEPT LOCALLY',
        description: description
      };
    });
  });
  return statuses;
}

/** @param {BrowseFolderStatus | undefined} status @param {number} id @param {boolean} [staged] */
function folderArchiveStatusMarkup(status, id, staged) {
  if (status) return folderLocalStatusMarkup(status, id);
  if (!staged) return '';
  return folderLocalStatusMarkup({
    kind: 'staged', label: 'STAGED',
    description: 'Originals are in Vireo’s local staging folder.'
  });
}

function refreshPendingArchiveStatusIndicators() {
  var statuses = pendingArchiveFolderStatuses();
  const staged = new Set(state.browseFolderRows.filter(f => f.is_staged).map(f => f.id));
  let transferEnded = false;
  /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#folderTree .tree-item[data-folder-id]')).forEach(function(row) {
    var slot = /** @type {HTMLElement | null} */ (row.querySelector('.folder-archive-status-slot'));
    if (slot) {
      const id = Number(row.dataset.folderId);
      if (!statuses[id] && slot.querySelector('.pending-archive-action')) transferEnded = true;
      slot.innerHTML = folderArchiveStatusMarkup(statuses[id], id, staged.has(id));
      bindBrowseMarkup(slot);
    }
  });
  // A completed transfer can move a staged row or merge it into an existing folder.
  if (transferEnded && !archiveRefreshPending && state.browseWorkspaceId != null) {
    loadFolders({workspaceId: state.browseWorkspaceId});
  }
}

let archiveRefreshPending = false;
window.addEventListener('vireo:archive-version', async function(event) {
  const {workspaceId, version} = /** @type {CustomEvent<{workspaceId: number, version: number}>} */ (event).detail;
  if (archiveRefreshPending || workspaceId !== state.browseWorkspaceId || version <= state.archiveVersion) return;
  archiveRefreshPending = true;
  try {
    await loadFolders({workspaceId});
  } finally {
    archiveRefreshPending = false;
  }
});

window.addEventListener('vireo:pending-archives-changed', function() {
  refreshPendingArchiveStatusIndicators();
});

/** @param {BrowseFolderStatus | undefined} status @param {number} [archiveFolderId] */
function folderLocalStatusMarkup(status, archiveFolderId) {
  if (!status) return '';
  if (archiveFolderId != null) {
    return '<button type="button" class="folder-local-status pending-archive-action ' + status.kind + '"' +
      ' data-browse-on="click:openPendingArchiveMenu" data-folder-id="' + archiveFolderId + '"' +
      ' aria-haspopup="menu" aria-expanded="false" aria-label="NAS transfer options: ' + escapeAttr(status.description) + '"' +
      ' title="' + escapeAttr(status.description) + '">' + escapeHtml(status.label) +
      ' <span aria-hidden="true">▾</span></button>';
  }
  return '<span class="folder-local-status ' + status.kind + '" role="img"' +
    ' aria-label="' + escapeAttr(status.description) + '"' +
    ' title="' + escapeAttr(status.description) + '">' +
    escapeHtml(status.label) + '</span>';
}

function refreshFolderLocalStatusIndicators() {
  // Compute statuses from real rows only. If the previously injected
  // phantoms remain in the input, folderLocalStatuses treats them as
  // existing rows and never re-emits them in ``synthetic``, so a still-
  // needed phantom would look identical to a stale one left behind after
  // a recovery discard. Rebuild the input so ``synthetic`` reliably
  // enumerates exactly the phantoms the current local-folder state
  // requires.
  var realFolders = state.browseFolderRows.filter(function(f) {
    return !f.__synthetic_missing_local;
  });
  var byParent = /** @type {Record<string, BrowseFolder[]>} */ ({});
  realFolders.forEach(function(folder) {
    var parentId = folder.parent_id || 'root';
    if (!byParent[parentId]) byParent[parentId] = [];
    byParent[parentId]?.push(folder);
  });
  var statusResult = folderLocalStatuses(
    realFolders, byParent, {wantsSynthetic: true}
  );
  var neededPhantomIds = /** @type {Record<string, boolean>} */ ({});
  (statusResult.synthetic || []).forEach(function(row) {
    neededPhantomIds[Number(row.id)] = true;
  });
  var existingPhantomIds = /** @type {Record<string, boolean>} */ ({});
  state.browseFolderRows.forEach(function(f) {
    if (f.__synthetic_missing_local) existingPhantomIds[Number(f.id)] = true;
  });
  var newPhantomNeeded = Object.keys(neededPhantomIds).some(function(id) {
    return !existingPhantomIds[id];
  });
  var stalePhantomPresent = Object.keys(existingPhantomIds).some(function(id) {
    return !neededPhantomIds[id];
  });
  // A stale phantom's underlying folder is no longer flagged as a
  // missing local session — a discard-recovery, for example, ends the
  // session and the real folder returns to ``/api/folders``. Re-fetch
  // so the restored row and photo count replace the zero-count
  // ``status: 'missing'`` shell instead of leaving Browse with an
  // orphaned clickable phantom.
  if (stalePhantomPresent && typeof loadFolders === 'function') {
    loadFolders();
    return;
  }
  // A newly needed phantom means the DOM has no ``.tree-item`` slot to
  // update — a slot-only refresh would silently drop the LOCAL ISSUE
  // badge. Rebuild from real rows and let renderFolderTree re-inject
  // the phantom.
  if (newPhantomNeeded) {
    renderFolderTree(realFolders);
    return;
  }
  displayedLocalStatuses = statusResult.statuses;
  /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#folderTree .tree-item[data-folder-id]')).forEach(function(row) {
    var slot = /** @type {HTMLElement | null} */ (row.querySelector('.folder-local-status-slot'));
    if (slot) slot.innerHTML = folderLocalStatusMarkup(displayedLocalStatuses[Number(row.dataset.folderId)]);
  });
}

window.addEventListener('vireo:local-folder-status-changed', function() {
  refreshFolderLocalStatusIndicators();
});

export function toggleTree(/** @type {Event} */ e, /** @type {HTMLElement} */ el) {
  e.stopPropagation();
  var next = /** @type {HTMLElement | null} */ (el.closest('.tree-item'))?.nextElementSibling;
  if (next && next.classList.contains('tree-children')) {
    next.classList.toggle('open');
    const id = Number(el.closest('.tree-item')?.getAttribute('data-folder-id'));
    if (next.classList.contains('open')) openFolders.add(id);
    else openFolders.delete(id);
    const open = next.classList.contains('open');
    el.setAttribute('aria-expanded', String(open));
    el.setAttribute('aria-label', (open ? 'Collapse ' : 'Expand ') +
      (el.closest('.tree-item')?.querySelector('.folder-name')?.textContent || 'folder'));
    el.innerHTML = open ? '&#9660;' : '&#9654;';
  }
}

export function filterByFolder(/** @type {number} */ folderId) {
  state.browseScopeGen++;
  if (state.activeFolderId === folderId) {
    state.activeFolderId = null;
  } else {
    state.activeFolderId = folderId;
  }
  // If the current keyword highlight came from a sidebar click,
  // filterByKeyword also installed a VireoFilter 'keyword' rule — that
  // rule is now the sidebar's stored state, not activeKeyword. Clearing
  // just activeKeyword drops the highlight but leaves the rule in place,
  // so the folder reload silently applies folder ∩ keyword. Drop the
  // rule before the reload; VireoFilter.removeField fires onChange,
  // which runs the reload path (including timelineMode + summary), so
  // skip the plain reloadBrowseResults() branch only when removeField
  // actually removed something. If the user already dropped the rule
  // via the filter chip, activeKeyword lingers but there's no keyword
  // rule left to remove — removeField returns false and we still need
  // to run our own reload for the folder change.
  var hadSidebarKeyword = state.activeKeyword !== null;
  state.activeKeyword = null;
  state.activeCollectionId = null;
  // Sidebar scope changes leave the "reopened collection" association
  // stale: without this, tagging a keyword next fires
  // refreshActiveCollectionAfterMembershipChange, which sees
  // openedCollectionId still set and calls filterByCollection() —
  // filterByCollection clears activeFolderId, unexpectedly replacing
  // the user's folder-scoped view with the original collection.
  // filterByKeyword goes through
  // VireoFilter.addRule → onChange → the openedCollectionId clear at
  // browse init, but filterByFolder's reloadBrowseResults() path
  // bypasses VireoFilter, so clear it explicitly here.
  state.openedCollectionId = null;
  speciesNavigation.folderChanged(!!state.activeFolderId && !subtree.checked);
  clearOfflineCollectionState();
  syncSidebarHighlights();
  if (hadSidebarKeyword && VireoFilter && VireoFilter.isReady()) {
    if (VireoFilter.removeField('keyword', { reason: 'scopeChanged' })) return;
  }
  if (state.timelineMode) loadCalendarData();
  reloadBrowseResults();
}
