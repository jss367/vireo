// The Folders section: the library's folders with their Work Locally
// state and actions, removing a folder from the library, and the live
// progress of a running local-folder job.
// ES module.

import { byId, fetchCatalog, state } from './state.js';
import { confirmInPage, escapeAttr, escapeHtml, localFolders, safeFetch } from './shared.js';

const SMALL_BUTTON = 'padding:4px 9px;font-size:11px;';

/**
 * A Work Locally action button for one folder; `vireo-work-locally.js` runs
 * the action (bindFolderList routes the click by `data-local-action`).
 *
 * @param {string} action @param {number} folderId @param {string} label
 * @param {string} blockedMessage Why the action is unavailable, or ''
 * @param {string=} extraStyle
 */
function localActionButton(action, folderId, label, blockedMessage, extraStyle) {
  return '<button type="button" data-local-action="' + action + '" data-folder-id="' + folderId + '" class="btn btn-secondary"' +
    (blockedMessage ? ' disabled title="' + escapeAttr(blockedMessage) + '"' : '') +
    ' style="' + SMALL_BUTTON + (extraStyle || '') + (blockedMessage ? 'opacity:.5;' : '') + '">' + label + '</button>';
}

/** @param {WorkLocalJob} localJob @param {WorkLocalFolder} local */
function localJobStatusHtml(localJob, local) {
  var jobProgress = localJob.progress || {};
  var jobPhase = jobProgress.phase || (
    localJob.type === 'work-locally-folder-sync' ? 'Preparing to sync to source…' :
    localJob.type === 'work-locally-folder-discard' ? 'Removing local copy…' :
    'Updating local folder…'
  );
  return '<div class="workspace-folder-job" role="status" aria-live="polite" data-local-folder-job-id="' +
      escapeAttr(localJob.id) + '" data-local-folder-root-id="' +
      escapeAttr(local.root_folder_id) + '">' +
    '<span class="btn-spinner" aria-hidden="true"></span>' +
    '<span class="workspace-folder-job-phase">' + escapeHtml(jobPhase) + '</span>' +
    '<span class="workspace-folder-job-progress">' + escapeHtml(fileCountText(jobProgress)) + '</span>' +
    '<a href="/jobs">View Jobs</a>' +
    '</div>';
}

/** "12 / 40 files" for a job's progress, or '' before it has a total. @param {WorkLocalProgress} progress */
function fileCountText(progress) {
  return progress.total
    ? Number(progress.current || 0).toLocaleString() + ' / ' +
      Number(progress.total).toLocaleString() + ' files'
    : '';
}

/**
 * The second line of a folder that has a local copy: its Local badge, then
 * the running job's progress or the Sync Back / Discard buttons.
 *
 * @param {LibraryFolder} f @param {WorkLocalFolder} local
 * @param {WorkLocalJob | null} localJob @param {string} blockedMessage
 */
function localActionsHtml(f, local, localJob, blockedMessage) {
  var html = '<div class="workspace-folder-actions">';
  html += '<span style="font-size:10px;color:var(--accent);background:rgba(36,229,202,0.1);padding:2px 7px;border-radius:3px;" title="Using managed local storage">Local</span>';
  if (localJob) {
    html += localJobStatusHtml(localJob, local);
  } else {
    html += localActionButton('sync', f.id, 'Sync Back', blockedMessage);
    html += localActionButton('discard', f.id, 'Discard', blockedMessage, 'color:var(--danger);');
  }
  return html + '</div>';
}

/** The Work Locally control on a folder's first line, by local state. @param {LibraryFolder} f @param {WorkLocalFolder | null} local @param {string} blockedMessage */
function localStateHtml(f, local, blockedMessage) {
  if (!local) return '';
  if (local.state === 'remote') return localActionButton('stage', f.id, 'Work Locally', blockedMessage);
  if (local.state === 'staging') return '<span style="font-size:11px;color:var(--warning);">Copying...</span>';
  if (local.state === 'recovery' && local.recovery_kind !== 'sync') {
    return '<span style="font-size:11px;color:var(--warning);">Local copy needs cleanup</span>' +
      localActionButton('discard', f.id, 'Clean Up', blockedMessage, 'color:var(--danger);');
  }
  return '';
}

/** @param {LibraryFolder} f */
function folderRowHtml(f) {
  var controller = localFolders();
  var local = controller ? controller.statusFor(f.id) : null;
  var localBlocked = controller && controller.blockingJobFor(f.id);
  var blockedMessage = localBlocked && controller ? controller.blockingMessage(localBlocked) : '';
  var localJob = controller ? controller.jobFor(f.id) : null;
  var displayPath = local && local.display_path ? local.display_path : f.path;
  var hasLocalActions = !!local && local.state !== 'remote' && local.state !== 'staging' &&
    !(local.state === 'recovery' && local.recovery_kind !== 'sync');
  var n = f.workspace_photo_count || 0;
  var html = '<div class="setting-row workspace-folder-row' + (hasLocalActions ? ' workspace-folder-row-stacked' : '') + '">';
  html += '<div class="workspace-folder-main">';
  html += '<label style="display:flex;align-items:center;gap:8px;flex:1;min-width:0;">';
  html += '<span class="workspace-folder-path" style="font-family:monospace;font-size:13px;" title="' + escapeAttr(displayPath) + '">' + escapeHtml(displayPath) + '</span>';
  html += '<span style="flex-shrink:0;color:var(--text-faint);font-size:12px;">' + n.toLocaleString() + ' photo' + (n === 1 ? '' : 's') + '</span>';
  html += '</label>';
  html += localStateHtml(f, local, blockedMessage);
  html += '<button type="button" data-remove-folder="' + f.id + '" style="background:none;border:none;color:var(--danger);cursor:pointer;font-size:16px;" title="Remove from library">&times;</button>';
  html += '</div>';
  if (hasLocalActions && local) html += localActionsHtml(f, local, localJob, blockedMessage);
  return html + '</div>';
}

// Work Locally also refreshes these rows after loading its own status.
let folderRequest = 0;
export async function loadWsFolders() {
  const seq = ++folderRequest;
  const container = byId('wsFoldersContent');
  try {
    const ws = await fetchCatalog();
    if (seq !== folderRequest) return;
    state.foldersById = {};
    if (!Array.isArray(ws?.folders)) throw new Error('Missing folder list');
    if (!ws.folders.length) {
      container.innerHTML = '<span style="color:var(--text-ghost);font-size:13px;">No folders linked for scanning or local copies. Photos imported separately can still appear in Browse.</span>';
      return;
    }
    var html = '';
    ws.folders.forEach(function(f) {
      state.foldersById[f.id] = f;
      html += folderRowHtml(f);
    });
    container.innerHTML = html;
  } catch {
    if (seq !== folderRequest) return;
    state.foldersById = {};
    const retry = document.createElement('button');
    retry.type = 'button';
    retry.className = 'btn btn-secondary';
    retry.textContent = 'Retry';
    retry.addEventListener('click', loadWsFolders);
    container.replaceChildren('Could not load linked folders. ', retry);
  }
}

/** @param {number} folderId */
async function removeFolderFromWs(folderId) {
  const f = state.foldersById[folderId];
  if (!f) return;
  const path = f.path;
  const n = f.workspace_photo_count || 0;
  if (!(await confirmInPage({
    title: 'Remove this folder from the library?',
    message: n.toLocaleString() + (n === 1 ? ' photo is' : ' photos are') + ' linked through this folder. ' +
      'Removing the link hides photos that depend on it and their pending changes. ' +
      'Photos kept separately in the Library stay visible in Browse.\n\n' +
      'The files stay on disk. You can add the folder again later.',
    details: [path],
    confirmLabel: 'Remove folder',
    danger: true,
  }))) return;
  if (state.foldersById[folderId]?.path !== path) return;
  try { await safeFetch('/api/catalog/folders/' + folderId, { method: 'DELETE' }); } catch(e) { /* safeFetch shows the error. */ }
  loadWsFolders();
}

/** @param {HTMLElement} button */
function runLocalAction(button) {
  var controller = localFolders();
  var folderId = Number(button.dataset.folderId);
  if (!controller) return;
  if (button.dataset.localAction === 'stage') controller.stage(folderId);
  else if (button.dataset.localAction === 'sync') controller.sync(folderId);
  else if (button.dataset.localAction === 'discard') controller.discard(folderId);
}

/**
 * Delegate the Work Locally and remove buttons across folder list reloads.
 */
export function bindFolderList() {
  var container = byId('wsFoldersContent');
  container.addEventListener('click', function(event) {
    var button = event.target instanceof Element ? event.target.closest('button') : null;
    if (!(button instanceof HTMLButtonElement) || button.disabled) return;
    if (button.dataset.localAction) runLocalAction(button);
    else if (button.dataset.removeFolder) removeFolderFromWs(Number(button.dataset.removeFolder));
  });
}

/** Update a running local-folder job's phase and count in place as it streams. */
export function bindLocalFolderJobProgress() {
  window.addEventListener('vireo:local-folder-job-progress', function(event) {
    var detail = /** @type {CustomEvent<{jobId?: string, progress?: WorkLocalProgress}>} */ (event).detail || {};
    var jobId = String(detail.jobId || '');
    var progress = detail.progress || {};
    var progressRootId = progress.root_folder_id == null
      ? null
      : String(Number(progress.root_folder_id));
    Array.from(document.querySelectorAll('[data-local-folder-job-id]')).forEach(function(node) {
      var status = /** @type {HTMLElement} */ (node);
      if (status.dataset.localFolderJobId !== jobId) return;
      if (progressRootId !== null && status.dataset.localFolderRootId !== progressRootId) return;
      var phase = status.querySelector('.workspace-folder-job-phase');
      var count = status.querySelector('.workspace-folder-job-progress');
      if (phase && progress.phase) phase.textContent = progress.phase;
      if (count) count.textContent = fileCountText(progress);
    });
  });
}
