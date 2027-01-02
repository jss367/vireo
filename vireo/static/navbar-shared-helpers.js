import { RUN_PROCESS_KEY, photoKey } from './shortcuts/labels.js';
import { formatShortcut } from './lightbox/keyboard.js';
import { vireoNumberedNavigationPages } from './navbar-command-palette-open.js';
import { navbarState } from './navbar-state.js';
import { lbState } from './lightbox/shared-state.js';
import { navigateToPage } from './navbar-tabs.js';
import { _lbPhotoDataByPhoto, vireoLightboxSession } from './lightbox/state.js';
import { _lbRenderLifeListPanel } from './lightbox/curation.js';
import { applyLightboxRating, recordLightboxRating } from './lightbox/ratings.js';
import { _lbApplyFlag, _lbRecordFlag } from './lightbox/flags.js';
import { _lbRefreshEditRecipeCache, lightboxNav } from './lightbox/navigation.js';
import { _lbRenderKeywords } from './lightbox/open-image.js';
import { closeLightbox } from './lightbox/controls.js';
import { lightboxDelete } from './lightbox/delete.js';
import { copyPaths, openDialog } from './navbar-photo-menu.js';
import { findSimilar } from './navbar-similar-photos.js';
import { openRescanModal } from './navbar-folder-banners.js';

/* ---------- Persisted navbar controls ---------- */
// vireo-utils.js is loaded before the navbar markup, so its load-time
// restoreAll() found none of the navbar's [data-view-preference] controls
// (the Missing Photos thumbnail size). This script is the first after that
// markup: restore everything parsed so far. test_shared_frontend_helpers.py
// pins the order.
VireoViewPreferences.restoreAll(document);

import { showToast } from './navbar-notifications.js';
export { showToast };

/* ---------- External links ---------- */
// Click handler for external (http/https) links. Inside the desktop webview a
// plain `target="_blank"` anchor does nothing, so route the open through the
// OS browser via openExternal (tauri-bridge.js) and prevent the dead in-app
// navigation. Use on <a> tags as: onclick="return openExternalLink(event, this.href)".
/** @param {Event} event @param {string} url */
export function openExternalLink(event, url) {
  if (event) event.preventDefault();
  if (typeof openExternalWithRecovery !== 'function') {
    showToast('Could not open link: ' + url, 'error');
    return false;
  }
  openExternalWithRecovery(url);
  return false;
}

/**
 * Route every `a[data-external-link]` under root through openExternalLink.
 * Markup the navbar builds marks its external links this way instead of
 * carrying an inline onclick.
 * @param {ParentNode} root
 */
export function bindExternalLinks(root) {
  root.querySelectorAll('a[data-external-link]').forEach(function(link) {
    link.addEventListener('click', function(event) {
      openExternalLink(event, /** @type {HTMLAnchorElement} */ (link).href);
    });
  });
}

/* ---------- Safe Fetch ---------- */
/** @template [T=unknown] @param {RequestInfo | URL} url @param {RequestInit} [opts]
 * @param {{toast?: boolean}} [options] @returns {Promise<T>} */
export async function safeFetch(url, opts, options) {
  var api = window.Vireo && window.Vireo.api;
  if (!api) throw new Error('Browser transport is unavailable');
  return api.json(url, opts, options);
}

/** @param {RequestInfo | URL} url @param {RequestInit} [opts] @returns {Promise<Response>} */
export function fetchResponse(url, opts) {
  const api = window.Vireo && window.Vireo.api;
  if (!api) throw new Error('Browser transport is unavailable');
  return api.fetch(url, opts);
}

/* ---------- Native Menu Commands ----------
 * The Tauri menu bar dispatches command IDs here. Keep this layer thin:
 * call the same page helpers, modals, and API endpoints used by visible UI.
 */
/** @param {string} msg */
function nativeMenuInfo(msg) {
  if (typeof showToast === 'function') showToast(msg, 'info');
  else console.info(msg);
}

/** @param {string} msg */
function nativeMenuError(msg) {
  if (typeof showToast === 'function') showToast(msg, 'error');
  else console.error(msg);
}

/** @param {NavRevealResult | null | undefined} data */
function revealFeedbackMessage(data) {
  if (data && data.ok === false) {
    return 'Reveal failed: ' + (data.reason || 'unknown error');
  }
  return 'Revealed in ' + (window.VIREO_FILE_MANAGER_NAME || 'file manager');
}

/** @param {NavRevealResult | null | undefined} data */
export function showRevealFeedback(data) {
  var isError = data && data.ok === false;
  var msg = revealFeedbackMessage(data);
  if (typeof showToast === 'function') showToast(msg, isError ? 'error' : 'success');
  else if (isError) console.error(msg);
  else console.info(msg);
}

export function nativeMenuLightboxOpen() {
  var overlay = /** @type {HTMLElement} */ (document.getElementById('lightboxOverlay'));
  return !!(overlay && overlay.classList.contains('active'));
}

function syncReviewOpen() {
  return !!document.getElementById('syncPreviewOverlay')?.getClientRects().length;
}

// Compare has no focused pane. Its pane menus carry explicit IDs, while
// the grid selection behind it can contain additional, invisible frames.
function photoCommandBlocked(allowViewer = false) {
  const dialogs = allowViewer ? 'dialog[open]:not(#viewDialog[data-photo-id])' : 'dialog[open]';
  if (window.VireoDialog?.hasActive() || document.querySelector(
    dialogs + ', .help-overlay.active, .report-overlay.active, .shortcuts-overlay.open, ' +
    '#commandPalette:not([hidden]), .folder-browser-overlay.open, #queuePrompt:not([hidden]), ' +
    '.browse-compare-overlay.active, .similar-overlay.active, .modal-overlay.open, .inspect-overlay.open, .pipeline-overlay.active'
  )) return true;
  // A photo can be opened above the pending changes list.
  return !nativeMenuLightboxOpen() && syncReviewOpen();
}

export function nativeMenuActivePhotoIds() {
  if (photoCommandBlocked()) return [];
  if (nativeMenuLightboxOpen()) {
    // Navigation advances the internal id before the incoming bitmap is
    // visible. Do not let native Photo menu commands target that hidden photo.
    if (typeof lbState.visualTransitionPending !== 'undefined' && lbState.visualTransitionPending) {
      return [];
    }
    if (typeof vireoLightboxSession === 'undefined' || vireoLightboxSession.requestedPhotoId() == null) {
      return [];
    }
    return [Number(vireoLightboxSession.requestedPhotoId())];
  }
  var groupModalSelection = Vireo.pageHook('getGroupModalSelection');
  var groupOverlay = document.getElementById('grmOverlay');
  if (groupModalSelection && groupOverlay && groupOverlay.classList.contains('open')) {
    return groupModalSelection();
  }
  var getActiveSelection = Vireo.pageHook('getActiveSelection');
  if (getActiveSelection) {
    var ids = getActiveSelection();
    if (ids && ids.length) return ids;
  }
  return [];
}

/** @param {string | undefined} commandName @returns {[number, ...number[]] | null} */
function nativeMenuRequirePhotos(commandName) {
  const ids = nativeMenuActivePhotoIds();
  if (!ids.length) {
    nativeMenuError(commandName + ' needs a selected photo.');
    return null;
  }
  return /** @type {[number, ...number[]]} */ (ids);
}

/** @param {string} endpoint @param {Record<string,unknown>} payload @param {string} [success] */
async function nativeMenuBatch(endpoint, payload, success) {
  await safeFetch(endpoint, {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(payload || {}),
  });
  if (success) nativeMenuInfo(success);
}

export function nativeMenuOpenLightbox() {
  var openBrowseShortcutPhoto = Vireo.pageHook('openBrowseShortcutPhoto');
  if (openBrowseShortcutPhoto && openBrowseShortcutPhoto(false)) return;
  const ids = nativeMenuRequirePhotos('Open in Lightbox');
  if (!ids) return;
  var openPipelineLightbox = Vireo.pageHook('openPipelineLightbox');
  if (openPipelineLightbox) {
    openPipelineLightbox(ids[0]);
    return;
  }
  nativeMenuError('Open in Lightbox is available from photo grids.');
}

export function nativeMenuOpenBrowse() {
  var ids = nativeMenuRequirePhotos('Open in Browse');
  if (!ids) return;
  if (ids.length !== 1) {
    nativeMenuError('Open in Browse needs one selected photo.');
    return;
  }
  var browseDisabledHint = Vireo.pageHook('getLightboxBrowseDisabledHint');
  var disabledHint = browseDisabledHint ? browseDisabledHint(ids[0], true) : null;
  if (disabledHint) {
    nativeMenuError(disabledHint);
    return false;
  }
  navigateToPage('/library?photo_id=' + encodeURIComponent(ids[0]));
  return true;
}

function nativeMenuPhotoIdsForWrite() {
  const ids = nativeMenuActivePhotoIds();
  if (ids.length) return /** @type {[number, ...number[]]} */ (ids);
  nativeMenuError('Select one or more photos first.');
  return null;
}

/** @param {number[]} ids */
export function nativeMenuSetPhotoIdsOverride(ids) {
  navbarState.nativeMenuPhotoIdsOverride = ids ? ids.slice() : null;
}

function nativeMenuCloseLightboxForModal() {
  if (nativeMenuLightboxOpen() && typeof closeLightbox === 'function') {
    closeLightbox();
  }
}

/** @param {number} rating */
export async function nativeMenuSetRating(rating) {
  var ids = nativeMenuPhotoIdsForWrite();
  if (!ids) return;
  if (ids.length === 1 && nativeMenuLightboxOpen()) {
    await applyLightboxRating(rating);
    return;
  }
  var setReviewRating = Vireo.pageHook('setReviewRating');
  var batchSetRating = Vireo.pageHook('batchSetRating');
  if (batchSetRating) {
    await batchSetRating(rating);
    return;
  }
  if (ids.length === 1 && setReviewRating) {
    await setReviewRating(ids[0], rating);
    return;
  }
  await nativeMenuBatch('/api/batch/rating', {photo_ids: ids, rating: rating}, 'Rating updated');
}

/** @param {VireoHookFlag} flag */
export async function nativeMenuSetFlag(flag) {
  var ids = nativeMenuPhotoIdsForWrite();
  if (!ids) return;
  var setReviewFlag = Vireo.pageHook('setReviewFlag');
  var batchSetFlag = Vireo.pageHook('batchSetFlag');
  if (ids.length === 1 && nativeMenuLightboxOpen()) {
    if (typeof _lbApplyFlag === 'function' && ids[0] === vireoLightboxSession.requestedPhotoId()) {
      _lbApplyFlag(ids[0], flag);
      return;
    }
    if (setReviewFlag) {
      await setReviewFlag(ids[0], flag);
      return;
    }
  }
  if (batchSetFlag) {
    await batchSetFlag(flag);
    return;
  }
  if (ids.length === 1 && setReviewFlag) {
    await setReviewFlag(ids[0], flag);
    return;
  }
  await nativeMenuBatch('/api/batch/flag', {photo_ids: ids, flag: flag}, 'Flag updated');
}

/** @param {boolean} excluded */
export async function nativeMenuSetWildlifeExcluded(excluded) {
  var ids = nativeMenuPhotoIdsForWrite();
  if (!ids) return;
  var setWildlifeExcludedFor = Vireo.pageHook('setWildlifeExcludedFor');
  var results = await Promise.all(ids.map(function(id) {
    if (setWildlifeExcludedFor) {
      return setWildlifeExcludedFor(id, excluded);
    }
    return safeFetch('/api/photos/' + id + '/wildlife_excluded', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({excluded: excluded}),
    }, {toast: false});
  }));
  if (setWildlifeExcludedFor && results.some(function(result) { return result === false; })) {
    return false;
  }
  if (typeof vireoLightboxSession !== 'undefined' && ids.indexOf(vireoLightboxSession.requestedPhotoId() ?? -1) !== -1) {
    lbState.currentWildlifeExcluded = excluded;
  }
  nativeMenuInfo(excluded ? 'Excluded from wildlife classification' : 'Marked as wildlife');
}

function nativeMenuPendingPredictions() {
  var getPredictions = Vireo.pageHook('getPredictions');
  if (!getPredictions) return [];
  return getPredictions().filter(function(p) { return p.status === 'pending'; });
}

/** @param {string} endpoint @param {Record<string,unknown>} body @param {string} [label] */
async function nativeMenuJob(endpoint, body, label) {
  /** @type {{job_id?: string}} */ var data = await safeFetch(endpoint, {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body || {}),
  });
  var suffix = data && data.job_id ? ' (' + data.job_id + ')' : '';
  nativeMenuInfo(label + suffix);
}

/** @param {NavJob} job */
function isLiveJob(job) {
  return !!job && (
    job.status === 'running' ||
    job.status === 'pausing' ||
    job.status === 'paused' ||
    job.status === 'queued' ||
    job.status === 'pending'
  );
}

/** @param {NavJob} job */
function countsForBadge(job) {
  return !job || job.counts_for_badge !== false;
}

/** @param {NavJob} job */
function isAttentionJob(job) {
  return isLiveJob(job) && countsForBadge(job);
}

/** @param {NavJob} job */
function isWaitingJob(job) {
  return !!job && (job.status === 'queued' || job.status === 'pending' ||
    (job.status === 'running' && !!job.waiting_on?.length));
}

async function nativeMenuCancelCurrentJob() {
  const selection = Vireo.pageHook('getSelectedJobId');
  const selected = selection?.();
  /** @type {NavJob[] | NavJobsPayload} */ const jobs = await safeFetch('/api/jobs', {}, {toast: false});
  const list = Array.isArray(jobs) ? jobs : (jobs.active || jobs.jobs || []);
  const ws = Array.isArray(jobs) ? null : jobs.active_workspace_id;
  const eligible = list.filter(job => isLiveJob(job) && job.cancellable !== false &&
    (ws == null || job.workspace_id == null || job.workspace_id === ws) &&
    (selected ? job.id === selected : countsForBadge(job)));
  if (!eligible.length) {
    nativeMenuInfo(selected ? 'The selected job cannot be canceled.' : 'No job can be canceled in this library.');
    return;
  }

  const names = Array.isArray(jobs) ? {} : jobs.workspace_names;
  const labels = eligible.map(job => {
    const workspace = job.workspace_name || (job.workspace_id == null
      ? 'Library' : names?.[job.workspace_id] || 'Library');
    const source = job.config?.source_path || job.progress?.current_file;
    return [formatJobType(job.type), workspace, source, job.started_at, job.id].filter(Boolean).join(' · ');
  });
  let index = 0;
  if (eligible.length > 1) {
    const choice = await Vireo.prompt({
      title: 'Which job do you want to cancel?', label: 'Running or queued jobs',
      choices: labels, confirmLabel: 'Choose job',
    });
    if (!choice) return;
    index = labels.indexOf(choice);
  }
  const target = eligible[index];
  if (!target || !(await Vireo.confirm({
    title: 'Cancel ' + formatJobType(target.type) + '?', message: labels[index],
    confirmLabel: 'Cancel job', cancelLabel: 'Keep running', danger: true,
  }))) return;
  if (selection?.() !== selected) {
    nativeMenuInfo('The selected job changed. Check the selection and try again.');
    return;
  }
  await safeFetch('/api/jobs/' + encodeURIComponent(target.id) + '/cancel', {method: 'POST'});
  nativeMenuInfo('Cancel requested: ' + formatJobType(target.type));
}

// A part that cannot be read is in the report with the reason.
/** @param {string} name @param {string} url @returns {Promise<Record<string, unknown>>} */
async function diagnosticPart(name, url) {
  try {
    return {[name]: await safeFetch(url, {}, {toast: false})};
  } catch (e) {
    return {[name]: {could_not_read: e instanceof Error ? e.message : String(e)}};
  }
}

async function nativeMenuCopyDiagnostics() {
  var parts = [
    await diagnosticPart('version', '/api/version'),
    await diagnosticPart('system', '/api/system/info'),
    await diagnosticPart('jobs', '/api/jobs'),
    await diagnosticPart('logs', '/api/logs/recent?count=50'),
  ];
  var text = JSON.stringify({generated_at: new Date().toISOString(), diagnostics: parts}, null, 2);
  if (!navigator.clipboard) {
    nativeMenuError('Clipboard access is unavailable.');
    return;
  }
  await navigator.clipboard.writeText(text);
  nativeMenuInfo('Diagnostics copied');
}

/** The Photo menu's open/reveal/organize/delete commands. Rating and flag
 * commands stay in handleNativeMenuCommand.
 * @param {string} command @returns {Promise<boolean>} whether it was one */
async function nativeMenuPhotoCommand(command) {
  switch (command) {
    case 'photo_open_lightbox':
      nativeMenuOpenLightbox();
      break;
    case 'photo_open_browse':
      nativeMenuOpenBrowse();
      break;
    case 'photo_reveal': {
      var revealIds = nativeMenuRequirePhotos(window.VIREO_REVEAL_LABEL);
      if (!revealIds) break;
      var revealPhoto = Vireo.pageHook('revealPhoto');
      var revealReviewPhoto = Vireo.pageHook('revealReviewPhoto');
      if (revealPhoto) revealPhoto(revealIds[0]);
      else if (revealReviewPhoto) revealReviewPhoto(revealIds[0]);
      else await nativeMenuBatch('/api/files/reveal', {photo_id: revealIds[0]});
      break;
    }
    case 'photo_open_editor': {
      var editorIds = nativeMenuRequirePhotos('Open in External Editor');
      if (!editorIds) break;
      if (typeof openInEditor === 'function') await openInEditor(editorIds);
      else nativeMenuError('No external editor command is available here.');
      break;
    }
    case 'photo_copy_paths': {
      var copyIds = nativeMenuRequirePhotos('Copy Path');
      if (!copyIds) break;
      await copyPaths(copyIds);
      break;
    }
    case 'photo_find_similar': {
      var similarIds = nativeMenuRequirePhotos('Find Similar');
      if (!similarIds) break;
      if (similarIds.length !== 1) nativeMenuError('Find Similar needs one selected photo.');
      else if (typeof findSimilar === 'function') findSimilar(similarIds[0]);
      else nativeMenuError('Find Similar is available from Browse and Lightbox.');
      break;
    }
    case 'photo_compare':
      var openBrowseCompare = !nativeMenuLightboxOpen() && Vireo.pageHook('openBrowseCompare');
      if (openBrowseCompare) openBrowseCompare();
      else nativeMenuError('Compare Selected is available from Browse after selecting photos.');
      break;
    case 'photo_add_keyword':
    case 'photo_add_collection': {
      const keyword = command === 'photo_add_keyword';
      const ids = nativeMenuRequirePhotos(keyword ? 'Add Keyword' : 'Add to Collection');
      if (ids) await openDialog(ids, keyword ? 'keyword' : 'collection');
      break;
    }
    case 'photo_adjust_capture_time':
      var openCaptureTimeModal = Vireo.pageHook('openCaptureTimeModal');
      if (openCaptureTimeModal) {
        var captureTimeIds = nativeMenuRequirePhotos('Adjust Capture Time');
        if (!captureTimeIds) break;
        nativeMenuSetPhotoIdsOverride(captureTimeIds);
        nativeMenuCloseLightboxForModal();
        openCaptureTimeModal();
      } else {
        nativeMenuError('Adjust Capture Time is available from Browse after selecting photos.');
      }
      break;
    case 'photo_delete':
      if (!nativeMenuRequirePhotos('Delete')) break;
      var batchDelete = Vireo.pageHook('batchDelete');
      if (nativeMenuLightboxOpen() && typeof lightboxDelete === 'function') {
        lightboxDelete();
      } else if (batchDelete) {
        batchDelete();
      } else {
        nativeMenuError('Delete is available from Browse or an open Lightbox.');
      }
      break;
    default:
      return false;
  }
  return true;
}

/** The Review, Tools and Help menu commands.
 * @param {string} command @returns {Promise<boolean>} whether it was one */
async function nativeMenuReviewOrToolCommand(command) {
  switch (command) {
    case 'review_accept': {
      var acceptPending = nativeMenuPendingPredictions()[0];
      var acceptPrediction = Vireo.pageHook('acceptPrediction');
      if (acceptPending && acceptPrediction) await acceptPrediction(acceptPending.id);
      else nativeMenuError('No pending prediction to accept.');
      break;
    }
    case 'review_reject': {
      var rejectPending = nativeMenuPendingPredictions()[0];
      var rejectPrediction = Vireo.pageHook('rejectPrediction');
      if (rejectPending && rejectPrediction) await rejectPrediction(rejectPending.id);
      else nativeMenuError('No pending prediction to reject.');
      break;
    }
    case 'review_accept_all':
      var acceptAllPending = Vireo.pageHook('acceptAllPending');
      if (acceptAllPending) await acceptAllPending();
      else navigateToPage('/review');
      break;
    case 'review_previous':
    case 'review_next':
      var step = command === 'review_previous' ? -1 : 1;
      var moveBrowseSelection = Vireo.pageHook('moveBrowseSelection');
      if (photoCommandBlocked(true)) {
        nativeMenuError('Close the current dialog before switching photos.');
      } else if (nativeMenuLightboxOpen()) {
        lightboxNav(step);
      } else if (!moveBrowseSelection) {
        nativeMenuError('Open a photo or a photo grid to switch photos.');
      } else if (await moveBrowseSelection(step) === false) {
        nativeMenuInfo(step < 0 ? 'No previous photo.' : 'No next photo.');
      }
      break;
    case 'review_mark_wildlife':
      await nativeMenuSetWildlifeExcluded(false);
      break;
    case 'review_exclude_wildlife':
      await nativeMenuSetWildlifeExcluded(true);
      break;
    case 'tools_run_pipeline':
      var startPipeline = Vireo.pageHook('startPipeline');
      if (startPipeline) await startPipeline();
      else navigateToPage('/pipeline');
      break;
    case 'tools_scan_library':
      navigateToPage('/import?mode=in_place&pick=source');
      break;
    case 'tools_rescan':
      if (typeof openRescanModal === 'function') openRescanModal();
      else navigateToPage('/library-tools');
      break;
    case 'tools_find_duplicates':
      var startScan = Vireo.pageHook('startScan');
      if (startScan) await startScan();
      else navigateToPage('/duplicates');
      break;
    case 'tools_build_previews':
      await nativeMenuJob('/api/jobs/previews', {}, 'Preview job started');
      break;
    case 'tools_sync_metadata':
      var runSync = Vireo.pageHook('runSync');
      if (syncReviewOpen()) {
        if (runSync) await runSync();
        else nativeMenuError('Use the checked changes in Review Changes.');
        break;
      }
      if (!await Vireo.confirm({
        title: 'Write all pending metadata in this library?',
        message: 'This sync includes every pending change. Open Review Changes to choose a subset.',
        confirmLabel: 'Sync all to XMP',
      })) break;
      if (runSync) await runSync();
      else await nativeMenuJob('/api/jobs/sync', {}, 'Metadata sync started');
      break;
    case 'tools_verify_models':
      var verifyAllModels = Vireo.pageHook('verifyAllModels');
      if (verifyAllModels) await verifyAllModels();
      else await nativeMenuJob('/api/jobs/verify-all-models', {}, 'Model verification started');
      break;
    case 'tools_cancel_job':
      await nativeMenuCancelCurrentJob();
      break;
    case 'help_open_help':
      if (typeof openHelpModal === 'function') openHelpModal();
      break;
    case 'help_copy_diagnostics':
      await nativeMenuCopyDiagnostics();
      break;
    default:
      return false;
  }
  return true;
}

// Native menus may consume the accelerator without a webview keydown. Send
// it to the same recorder as a browser event, before executing any command.
/** @param {string} command @param {string} [route] */
function recordNativeCommand(command, route) {
  if (!window.Keymap?.isDispatchPaused?.()) return false;
  /** @type {Record<string,string>} */
  const keys = {import_photos:'ctrl+i', import_folder:'ctrl+shift+i', export_selected:'ctrl+e',
    photo_open_editor:'ctrl+shift+e', photo_copy_paths:'ctrl+alt+c', help_open_help:'f1',
    tools_run_pipeline:RUN_PROCESS_KEY, find:'ctrl+f'};
  let key = keys[command];
  if (command === 'navigate' && route) {
    const index = vireoNumberedNavigationPages().findIndex(page => page?.href === route);
    /** @type {Record<string,string>} */
    const aliases = {'/settings':'ctrl+,','/jobs':'ctrl+shift+j','/dashboard':'ctrl+shift+d',
      '/library-tools':'ctrl+shift+w','/logs':'ctrl+shift+l'};
    key = route === '/settings' || index < 0 ? aliases[route] : 'ctrl+' + (index + 1);
  }
  if (key) window.Keymap.captureNativeShortcut(key);
  return true;
}

/** @type {NavbarApi['handleNativeMenuCommand']} */ export async function handleNativeMenuCommand(command, route) {
  try {
    if (recordNativeCommand(command, route)) return;
    if (document.querySelector('.shortcuts-overlay.open, #commandPalette:not([hidden])')) return;
    const decision = command.startsWith('review_accept') || command === 'review_reject';
    const photo = command.startsWith('photo_') || command === 'export_selected' ||
      command === 'review_mark_wildlife' || command === 'review_exclude_wildlife';
    if ((photo || decision) && photoCommandBlocked()) {
      nativeMenuError('Close the current dialog or use its photo controls first.');
      return;
    }
    if (nativeMenuLightboxOpen() && lbState.readOnly &&
        (command === 'photo_add_keyword' || command === 'photo_add_collection' || command === 'export_selected')) {
      nativeMenuError(lbState.readOnlyMessage || 'This photo is read-only');
      return;
    }
    if (decision && (nativeMenuLightboxOpen() || document.querySelector('.grm-overlay.open'))) {
      nativeMenuError('Return to the prediction grid to decide a prediction.');
      return;
    }
    switch (command) {
      case 'navigate':
        if (route) await navigateToPage(route);
        break;
      case 'find':
        window.VireoPageFind?.open();
        break;
      case 'import_photos':
        navigateToPage('/import');
        break;
      case 'import_folder':
        // Unlike import_photos (which lands on the Import page default),
        // Import Folder... deep-links into Copy-to-archive with the source
        // folder picker open — the two File-menu commands must stay
        // distinct actions.
        navigateToPage('/import?mode=copy&pick=source');
        break;
      case 'export_selected': {
        if (!nativeMenuLightboxOpen() && (location.pathname === '/library' || /^\/edit(?:\/|$)/.test(location.pathname))) {
          // The library owns its target preview. The editor owns its recipe and virtual copy.
          await Vireo.pageHook('openExportModal')?.();
        } else {
          const ids = nativeMenuRequirePhotos('Export');
          if (ids) await openDialog(ids, 'export');
        }
        break;
      }
      case 'photo_rate_0': await nativeMenuSetRating(0); break;
      case 'photo_rate_1': await nativeMenuSetRating(1); break;
      case 'photo_rate_2': await nativeMenuSetRating(2); break;
      case 'photo_rate_3': await nativeMenuSetRating(3); break;
      case 'photo_rate_4': await nativeMenuSetRating(4); break;
      case 'photo_rate_5': await nativeMenuSetRating(5); break;
      case 'photo_flag_pick': await nativeMenuSetFlag('flagged'); break;
      case 'photo_flag_reject': await nativeMenuSetFlag('rejected'); break;
      case 'photo_flag_clear': await nativeMenuSetFlag('none'); break;
      default:
        if (await nativeMenuPhotoCommand(command)) break;
        if (await nativeMenuReviewOrToolCommand(command)) break;
        console.warn('Unknown native menu command:', command);
    }
  } catch (e) {
    nativeMenuError(e instanceof Error ? e.message : 'Menu command failed');
  }
}

/* ---------- Open in External Editor ----------
 * Two entry points for opening photos in an external editor:
 *   - openInEditor(ids, editorIndex)         — direct call, posts to backend
 *   - getExternalEditorsSync()               — for context-menu builders that
 *                                              need to inline editor entries
 *                                              synchronously; reads the cache.
 *
 * Editors are cached on first read of /api/config; settings.html invalidates
 * via window.invalidateEditorsCache() after saving so the next action picks
 * up changes.
 */
/** @type {NavExternalEditor[] | null} */ var _externalEditorsCache = null;
/** @type {Promise<NavExternalEditor[]> | null} */ var _externalEditorsLoading = null;

async function getExternalEditors() {
  if (_externalEditorsCache !== null) return _externalEditorsCache;
  if (_externalEditorsLoading) return _externalEditorsLoading;
  _externalEditorsLoading = (async function() {
    /** @type {unknown[]} */ var arr;
    try {
      /** @type {{external_editors?: unknown; external_editor?: string}} */ var cfg = await safeFetch('/api/config', {}, { toast: false });
      arr = Array.isArray(cfg.external_editors) ? cfg.external_editors : [];
      if (arr.length === 0 && (cfg.external_editor || '').trim()) {
        arr = [{ name: 'Editor', path: (cfg.external_editor || '').trim() }];
      }
    } catch(_) {
      arr = [];
    }
    // Mirror cfg.get_editors() shape-filtering on the server: hand-edited
    // config.json (or any client posting to /api/config, which doesn't
    // shape-validate this key) can yield {"path": 123} or similar. Without
    // the typeof guard, path.replace() would throw TypeError inside this
    // async IIFE, leaving _externalEditorsLoading as a rejected promise
    // that every later "Open in Editor" action resolves against.
    _externalEditorsCache = [];
    arr.forEach(function(e) {
      if (!e || typeof e !== 'object') return;
      const rawPath = 'path' in e ? e.path : undefined;
      if (typeof rawPath !== 'string') return;
      const path = rawPath.trim();
      if (!path) return;
      const rawName = 'name' in e ? e.name : undefined;
      let name;
      if (typeof rawName !== 'string' || !rawName.trim()) {
        var parts = path.replace(/\/+$/, '').split('/');
        name = parts[parts.length - 1] || 'Editor';
      } else {
        name = rawName.trim();
      }
      _externalEditorsCache?.push({ name: name, path: path });
    });
    _externalEditorsLoading = null;
    return _externalEditorsCache;
  })();
  return _externalEditorsLoading;
}

// Synchronous accessor for context-menu builders. Returns the cached list,
// or an empty array if the cache hasn't been warmed yet. Pages that build
// menus call getExternalEditors() at init so this is normally populated by
// the time the user opens a menu.
function getExternalEditorsSync() {
  return _externalEditorsCache || [];
}

export function invalidateEditorsCache() {
  _externalEditorsCache = null;
  _externalEditorsLoading = null;
}

function photoExternalEditDisabledHint() {
  if (lbState.readOnly && typeof nativeMenuLightboxOpen === 'function' &&
      nativeMenuLightboxOpen()) {
    return lbState.readOnlyMessage;
  }
  var pageHint = Vireo.pageHook('getPhotoExternalEditDisabledHint');
  return pageHint ? pageHint() : null;
}

/** @param {number[]} photoIds @param {number} [editorIndex] */
export async function openInEditor(photoIds, editorIndex) {
  if (!photoIds || !photoIds.length) return;
  var disabledHint = photoExternalEditDisabledHint();
  if (disabledHint) {
    showToast(disabledHint, 'warning');
    return false;
  }
  /** @type {{photo_ids: number[]; editor_index?: number}} */ var body = { photo_ids: photoIds };
  if (typeof editorIndex === 'number') body.editor_index = editorIndex;
  try {
    /** @type {{opened: number}} */ var data = await safeFetch('/api/photos/open-external', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    });
    showToast('Opened ' + data.opened + ' photo(s) in editor', 'success');
  } catch(e) {
    showToast(e instanceof Error ? e.message : 'Failed to open in editor', 'error');
  }
}

// Name the configured editor when known. Otherwise the system chooses one.
/** @type {NavbarApi['buildOpenInEditorMenuItems']} */
export function buildOpenInEditorMenuItems(photoIds) {
  var editors = getExternalEditorsSync();
  var disabledHint = photoExternalEditDisabledHint();
  if (editors.length > 1) {
    return editors.map(function(ed, idx) {
      return {
        label: 'Open in ' + ed.name,
        disabled: !!disabledHint,
        disabledHint: disabledHint || undefined,
        onClick: function() { openInEditor(photoIds, idx); },
      };
    });
  }
  return [{
    label: editors[0]?.name && editors[0].name !== 'Editor' ? 'Open in ' + editors[0].name : 'Open in external editor',
    disabled: !!disabledHint,
    disabledHint: disabledHint || undefined,
    onClick: function() { openInEditor(photoIds); },
  }];
}

// Warm the cache so context-menu builders can render editor entries
// synchronously the first time the user opens a menu.
// Module scripts run before DOMContentLoaded, so this still waits for it.
document.addEventListener('DOMContentLoaded', function() { getExternalEditors().catch(function() { /* The menu asks again when it opens. */ }); }, { once: true });

/* ---------- Reduced motion ---------- */
// The CSS `scroll-behavior: auto` override in vireo-base.css does not reach
// an explicit `behavior: 'smooth'` passed to scrollIntoView/scrollTo, so
// scripted scrolls ask here instead.
export function preferredScrollBehavior() {
  return window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches
    ? 'auto'
    : 'smooth';
}

/* ---------- Safe EventSource ---------- */
// A dropped stream toasts "Connection lost" unless the caller passes
// quietError: true because its onError shows a more specific message.
/** @template [Progress=unknown] @template [Complete=unknown] @param {string} url @param {SafeEventSourceCallbacks<Progress, Complete>} [callbacks] */
export function safeEventSource(url, callbacks) {
  callbacks = callbacks || {};
  var source = new EventSource(url);
  source.addEventListener('progress', function(e) {
    try {
      if (callbacks.onProgress) callbacks.onProgress(JSON.parse(e.data));
    } catch(ex) { console.error('Could not handle a progress event from ' + url, ex); }
  });
  source.addEventListener('complete', function(e) {
    source.close();
    try {
      if (callbacks.onComplete) callbacks.onComplete(JSON.parse(e.data));
    } catch(ex) { console.error('Could not handle the complete event from ' + url, ex); }
  });
  source.onerror = function() {
    source.close();
    if (!callbacks.quietError) showToast('Connection lost', 'error');
    if (callbacks.onError) callbacks.onError();
  };
  return source;
}

/* ---------- Bottom Panel ---------- */
/** @param {number | null | undefined} seconds */
export function formatDuration(seconds) {
  if (seconds == null) return '-';
  if (seconds < 60) return seconds.toFixed(1) + 's';
  if (seconds < 3600) {
    var m = Math.floor(seconds / 60);
    var s = Math.round(seconds % 60);
    return m + 'm ' + s + 's';
  }
  var h = Math.floor(seconds / 3600);
  m = Math.floor((seconds % 3600) / 60);
  return h + 'h ' + m + 'm';
}

/** @type {Record<string,number>} */ var LEVEL_ORDER = { 'DEBUG': 0, 'INFO': 1, 'WARNING': 2, 'ERROR': 3, 'CRITICAL': 4 };
/** @type {NavLogRecord[]} */ var lpLines = [];
var lpVisible = 0;
/** @type {EventSource | null} */ var lpSource = null;
var lpMaxLines = 200;
/** @type {NavJob[]} */ var activeJobs = [];
/** @type {number | null} */ var _activeWsId = null;
var currentBpTab = 'jobs';
/** @type {VisiblePollHandle | null} */ var _jobPollTimer = null;
/** @type {VisiblePollHandle | null} */ var _navJobPollTimer = null;

// Job polls pause while the window is hidden, except while a job is live:
// the dock/taskbar progress is read from a minimized window. (``active``
// also carries jobs that finished within the last hour.)
/** @param {number} intervalMs */
function startJobPoll(intervalMs) {
  return /** @type {VisiblePoll} */ (/** @type {VireoNamespace} */ (Vireo).pollWhileVisible)(pollJobs, intervalMs, {
    runWhileHidden: function() { return activeJobs.some(isLiveJob); },
  });
}
/** @param {VisiblePollHandle | null} poll */
function stopJobPoll(poll) {
  if (poll) poll.stop();
  return null;
}

/** @param {string} id */
function runtimeWarningDismissKey(id) {
  return 'vireo_runtime_warning_dismissed_' + String(id || '');
}

function findRuntimeWarning() {
  for (var i = 0; i < activeJobs.length; i++) {
    var j = activeJobs[i];
    if (j?.status === 'running' && j.runtime_warning) return j.runtime_warning;
  }
  return null;
}

function updateRuntimeWarningBanner() {
  var banner = /** @type {HTMLElement} */ (document.getElementById('runtimeWarningBanner'));
  var text = /** @type {HTMLElement} */ (document.getElementById('runtimeWarningText'));
  if (!banner || !text) return;

  var warning = findRuntimeWarning();
  if (!warning || localStorage.getItem(runtimeWarningDismissKey(warning.id)) === '1') {
    banner.style.display = 'none';
    banner.dataset.warningId = '';
    return;
  }

  banner.dataset.warningId = warning.id || '';
  text.innerHTML =
    '<strong>' + bpEscape(warning.title || 'Using CPU only') + '.</strong> ' +
    bpEscape(warning.message || 'This job may be much slower than expected.') +
    ' ' + bpEscape(warning.detail || '') +
    ' ' + bpEscape(warning.next_action || '');
  banner.style.display = 'flex';
}

export function dismissRuntimeWarning() {
  var banner = /** @type {HTMLElement} */ (document.getElementById('runtimeWarningBanner'));
  if (!banner) return;
  var id = banner.dataset.warningId || 'cpu-only-ml';
  localStorage.setItem(runtimeWarningDismissKey(id), '1');
  banner.style.display = 'none';
  fetch('/api/jobs/runtime-warning/dismiss', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({id: id})
  }).catch(function() { /* This browser remembers the dismissal already. */ });
}

// Theme system
var THEMES = [
  {id: 'vireo-dark', name: 'Vireo Dark', icon: '\u2600'},
  {id: 'vireo-light', name: 'Vireo Light', icon: '\u263D'},
  {id: 'classic-dark', name: 'Classic Dark', icon: '\u2605'},
  {id: 'vireo-gold', name: 'Vireo Gold', icon: '\u2736'},
  {id: 'high-contrast', name: 'High Contrast', icon: '\u25C9'},
];

export function getThemeList() { return THEMES; }

// Restore theme on load (before init to avoid flash)
(function() {
  var saved = localStorage.getItem('vireo_theme') || 'vireo-gold';
  // Migrate old values
  if (saved === 'dark') saved = 'vireo-dark';
  if (saved === 'light') saved = 'vireo-light';
  applyTheme(saved, true);
})();

/** @param {string} themeId @param {boolean} [skipSave] */
function applyTheme(themeId, skipSave) {
  document.documentElement.setAttribute('data-theme', themeId);
  if (!skipSave) localStorage.setItem('vireo_theme', themeId);
  // navbar-help-menu.js marks the chosen theme in its menu.
  window.dispatchEvent(new Event('themechange'));
}

/** @param {string} themeId */
export function setTheme(themeId) {
  applyTheme(themeId);
}

/** The id of the theme the page is showing. */
export function currentTheme() {
  return document.documentElement.getAttribute('data-theme') || 'vireo-dark';
}

// Advanced mode system. Keep the old dev-mode names as aliases so pages
// and tests that still use them continue to work.
(function() {
  var stored = localStorage.getItem('vireo_advanced_mode');
  if (stored == null) stored = localStorage.getItem('vireo_dev_mode');
  var on = stored === 'true';
  document.documentElement.setAttribute('data-advanced-mode', on ? 'true' : 'false');
  document.documentElement.setAttribute('data-dev-mode', on ? 'true' : 'false');
})();

export function isAdvancedMode() {
  return document.documentElement.getAttribute('data-advanced-mode') === 'true';
}

export function toggleAdvancedMode() {
  var on = !isAdvancedMode();
  document.documentElement.setAttribute('data-advanced-mode', on ? 'true' : 'false');
  document.documentElement.setAttribute('data-dev-mode', on ? 'true' : 'false');
  localStorage.setItem('vireo_advanced_mode', on ? 'true' : 'false');
  localStorage.setItem('vireo_dev_mode', on ? 'true' : 'false');
  // Notify pages that may want to re-render; navbar-help-menu.js shows the state.
  window.dispatchEvent(new Event('advancedmodechange'));
  window.dispatchEvent(new Event('devmodechange'));
}

// Both controls that open the bottom panel (the status bar's arrow and the
// navbar's panel icon) say what they open and whether it is open.
/** @param {boolean} isOpen */
function labelBottomPanelToggles(isOpen) {
  var label = (isOpen ? 'Hide' : 'Show') + ' jobs, history and logs';
  ['bpArrow', 'navPanelToggle'].forEach(function(id) {
    var control = document.getElementById(id);
    if (!control) return;
    control.setAttribute('aria-expanded', String(isOpen));
    control.setAttribute('aria-label', label);
    control.title = label;
  });
}

function restoreBottomPanel() {
  if (localStorage.getItem('vireo_panel_open') === 'true') {
    var savedH = parseInt(localStorage.getItem('vireo_panel_height') || '') || 240;
    var panel = /** @type {HTMLElement} */ (document.getElementById('bottomPanel'));
    panel.classList.add('open');
    panel.style.height = savedH + 'px';
    /** @type {HTMLElement} */ (document.getElementById('bottomToggle')).classList.add('open');
    labelBottomPanelToggles(true);
    document.body.style.paddingBottom = (savedH + 28) + 'px';
    document.body.style.setProperty('--bottom-offset', (savedH + 28) + 'px');
  }
}

// Free the server's threads for the next page as soon as a link is clicked,
// and warn before a tab close that would abandon running work.
function bindNavigationTeardown() {
  // Close SSE and stop polling immediately on link click (before unload)
  var isInternalNav = false;
  document.addEventListener('click', function(e) {
    var link = /** @type {HTMLElement} */ (e.target).closest('a[href]');
    if (link instanceof HTMLAnchorElement && !e.defaultPrevented && !e.ctrlKey && !e.metaKey && !e.shiftKey && !e.altKey &&
        (!e.button || e.button === 0) && link.target !== '_blank' && !link.hasAttribute('download') &&
        link.hostname === location.hostname && !link.getAttribute('href')?.startsWith('#') &&
        !(link.pathname === location.pathname && link.search === location.search && link.hash)) {
      isInternalNav = true;
      // Kill SSE and polling NOW so threads are freed for the next page
      if (lpSource) { lpSource.close(); lpSource = null; }
      _jobPollTimer = stopJobPoll(_jobPollTimer);
      _navJobPollTimer = stopJobPoll(_navJobPollTimer);
    }
  });

  window.addEventListener('beforeunload', function(e) {
    // Save logs to sessionStorage so they persist across page navigations
    try {
      sessionStorage.setItem('vireo_logs', JSON.stringify(lpLines.slice(-lpMaxLines)));
    } catch(ex) { /* Storage can be disabled; the next page starts with the server log. */ }
    if (lpSource) { lpSource.close(); lpSource = null; }
    // Only warn on actual tab close, not internal navigation
    if (isInternalNav) { isInternalNav = false; return; }
    // Warn on tab close when user-attention work exists, including queued
    // or pending jobs. Ambient system jobs should not block tab close.
    var running = activeJobs.filter(isAttentionJob);
    if (running.length > 0) {
      e.preventDefault();
      e.returnValue = '';
    }
  });
}

// The log pane's lines survive page navigation in sessionStorage; show those
// first, then add what the server logged since the last of them.
function restoreLogLines() {
  /** @type {NavLogRecord[]} */ var savedLogs = [];
  try {
    var raw = sessionStorage.getItem('vireo_logs');
    if (raw) savedLogs = JSON.parse(raw);
  } catch(ex) { /* Storage can be disabled; the server log below still loads. */ }

  savedLogs.forEach(function(l) { addLpLine(l, true); });
  refreshLogLines();
}

// WARNING+ and ERROR+ have their own bounded histories. Apply the same
// threshold to the live queue so routine messages cannot evict a failure.
var logLoadGeneration = 0;
var logThreshold = 0;
function logMinimum() {
  const level = /** @type {HTMLSelectElement} */ (document.getElementById('lpLevelFilter')).value;
  return level === 'ERROR' || level === 'WARNING' ? level : '';
}

async function refreshLogLines() {
  const generation = ++logLoadGeneration;
  const minimum = logMinimum();
  logThreshold = LEVEL_ORDER[minimum] || 0;
  const url = '/api/logs/recent?count=200' + (minimum ? '&minimum=' + minimum : '');
  try {
    /** @type {NavLogRecord[]} */
    const recent = await safeFetch(url, {}, {toast: false});
    if (generation !== logLoadGeneration) return;
    // SSE can deliver the tail before this response. Merge it once and
    // keep older local lines when the server has just restarted.
    const seen = new Set(recent.map(line => JSON.stringify([line.time, line.level, line.message])));
    const local = lpLines.concat(_lpPending).filter(line => !seen.has(JSON.stringify([line.time, line.level, line.message])));
    _lpPending = [];
    const lines = recent.concat(local).filter(acceptLogLine).sort((a,b) => a.time - b.time).slice(-lpMaxLines);
    const container = /** @type {HTMLElement} */ (document.getElementById('lpContent'));
    lpLines = lines;
    lpVisible = 0;
    const order = _lpMinOrder();
    container.replaceChildren(...lines.map(line => _lpMakeLineEl(line, order)));
    if (/** @type {HTMLInputElement} */ (document.getElementById('lpAutoScroll')).checked) {
      container.scrollTop = container.scrollHeight;
    }
    updateLogPanelCount();
  } catch {
    // Leaving the page cancels this read. A notice raised then would be
    // stored and shown on the next page about a server that is answering.
    if (generation === logLoadGeneration && !Vireo.api?.isLeavingPage()) {
      showToast('Could not refresh recent logs. Showing available lines.', 'error');
    }
  }
}

/** @param {NavLogRecord} line */
function acceptLogLine(line) {
  return (LEVEL_ORDER[line.level] || 0) >= logThreshold;
}

function init() {
  // Restore panel state and height
  restoreBottomPanel();
  var savedTab = localStorage.getItem('vireo_panel_tab') || 'jobs';
  switchBpTab(savedTab);

  // Infinite scroll for history pane
  /** @type {HTMLElement} */ (document.getElementById('bpHistoryList')).addEventListener('scroll', function() {
    var el = this;
    if (el.scrollTop + el.clientHeight >= el.scrollHeight - 20) {
      loadEditHistory(true);
    }
  });

  // SSE for logs — only connect when panel is open
  var panelOpen = localStorage.getItem('vireo_panel_open') === 'true';
  if (panelOpen) { startLogStream(); }
  bindNavigationTeardown();
  restoreLogLines();

  refreshHistoryControls();

  // Always poll once for navbar badge
  pollJobs();

  // Clear any existing timers before starting new ones
  _jobPollTimer = stopJobPoll(_jobPollTimer);
  _navJobPollTimer = stopJobPoll(_navJobPollTimer);

  if (panelOpen) {
    // Fast poll when panel is open; no slow poll needed
    _jobPollTimer = startJobPoll(2000);
  } else {
    // Slow background poll keeps navbar badge current
    _navJobPollTimer = startJobPoll(15000);
  }
}

/* ---------- Tab switching ---------- */
/** @param {string} tab */
export function switchBpTab(tab) {
  currentBpTab = tab;
  var tabNames = ['jobs', 'history', 'logs'];
  /** @type {Record<string,string>} */ var paneIds = {'jobs': 'bpJobs', 'history': 'bpHistory', 'logs': 'bpLogs'};
  /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('.bp-tab')).forEach(function(t, i) {
    t.classList.toggle('active', tabNames[i] === tab);
  });
  /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('.bp-pane')).forEach(function(p) {
    p.classList.toggle('active', p.id === paneIds[tab]);
  });
  localStorage.setItem('vireo_panel_tab', tab);
  if (tab === 'history') loadEditHistory();
}

/* ---------- History tab ---------- */
var _historySessionCount = 0;
var _historyLoadSeq = 0;
var _historyAppendPending = false;

/** @param {boolean} [append] */
function loadEditHistory(append) {
  if (append && _historyAppendPending) return;
  if (!append) { _historyLoadSeq++; _historyAppendPending = false; }
  var sequence = _historyLoadSeq;
  var list = /** @type {HTMLElement} */ (document.getElementById('bpHistoryList'));
  if (!list) return;
  _historyAppendPending = true;
  var offset = append ? /** @type {NodeListOf<HTMLElement>} */ (list.querySelectorAll('.bp-history-row')).length : 0;
  /** @type {Promise<NavHistoryEntry[]>} */ var historyPromise = safeFetch('/api/edit-history?limit=50&offset=' + offset, {}, {toast: !!append});
  /** @type {Promise<NavHistoryStatus | null>} */ var redoPromise = !append ? /** @type {Promise<NavHistoryStatus>} */ (safeFetch('/api/redo/status', {}, {toast: false})).catch(function() { return null; }) : Promise.resolve(null);
  /** @type {Promise<NavHistoryStatus>} */ var undoPromise = safeFetch('/api/undo/status', {}, {toast: false});
  Promise.all([historyPromise, redoPromise, undoPromise])
    .then(function(results) {
      if (sequence !== _historyLoadSeq) return;
      var data = results[0];
      var redoStatus = results[1];
      if (!append) list.innerHTML = '';
      // Show redo banner if there's something to redo
      if (!append && redoStatus && redoStatus.available) {
        var redoRow = document.createElement('div');
        redoRow.className = 'bp-history-redo';
        redoRow.style.cssText = 'display:flex;align-items:center;gap:8px;padding:4px 8px;font-size:12px;border-bottom:1px solid var(--border-subtle);color:var(--text-muted);font-style:italic;';
        redoRow.innerHTML = '<span style="opacity:0.5;min-width:70px;">redo</span>'
          + '<span style="min-width:16px;text-align:center;">\u21B6</span>'
          + '<span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">' + _escapeHtml(redoStatus.description) + '</span>'
          + '<button type="button" style="background:none;border:1px solid var(--border-primary);color:var(--text-secondary);border-radius:4px;padding:2px 8px;cursor:pointer;font-size:11px;margin-left:4px;">Redo</button>';
        /** @type {HTMLButtonElement} */ (redoRow.querySelector('button')).addEventListener('click', function() {
          doRedo(/** @type {HTMLButtonElement} */ (this));
        });
        list.appendChild(redoRow);
      }
      if (!data || data.length === 0) {
        if (!append && !/** @type {HTMLElement | null} */ (list.querySelector('.bp-history-redo'))) list.innerHTML = '<div class="bp-history-empty" style="color:var(--text-muted);padding:12px;font-size:12px;">No edits yet</div>';
        return;
      }
      data.forEach(function(entry) {
        if (list.querySelector('[data-edit-id="' + entry.id + '"]')) return;
        var row = document.createElement('div');
        row.className = 'bp-history-row';
        row.dataset.editId = String(entry.id);
        row.style.cssText = 'display:flex;align-items:center;gap:8px;padding:4px 8px;font-size:12px;border-bottom:1px solid var(--border-subtle);';

        var icon = entry.action_type === 'rating' ? '\u2605' :
                   entry.action_type === 'flag' ? '\u2691' : '\uD83C\uDFF7';

        var ago = _timeAgo(entry.created_at);
        var isFirst = results[2] && entry.id === results[2].id;

        row.innerHTML = '<span style="opacity:0.5;min-width:70px;">' + ago + '</span>'
          + '<span style="min-width:16px;text-align:center;">' + icon + '</span>'
          + '<span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">' + _escapeHtml(entry.description) + '</span>'
          + (isFirst ? '<button type="button" style="background:none;border:1px solid var(--border-primary);color:var(--text-secondary);border-radius:4px;padding:2px 8px;cursor:pointer;font-size:11px;margin-left:4px;">Undo</button>'
                     : '');
        var undoButton = /** @type {HTMLButtonElement | null} */ (row.querySelector('button'));
        if (undoButton) undoButton.addEventListener('click', function() { doUndo(/** @type {HTMLButtonElement} */ (this)); });
        list.appendChild(row);
      });
    })
    .catch(function() {
      if (sequence !== _historyLoadSeq) return;
      // A failed "load more" keeps the rows; safeFetch shows its error.
      if (!append) list.innerHTML = '<div class="bp-history-empty" style="color:var(--text-muted);padding:12px;font-size:12px;">Could not load the edit history.</div>';
    }).finally(function() {
      if (sequence === _historyLoadSeq) _historyAppendPending = false;
    });
}

/** @param {unknown} s */
function _escapeHtml(s) {
  if (typeof escapeHtml === 'function') return escapeHtml(s);
  var d = document.createElement('div');
  d.textContent = String(s ?? '');
  return d.innerHTML;
}

var historyBusy = false;
var historyPendingWrites = 0;
var historyStatusSeq = 0;
/** @type {{undo: NavHistoryStatus; redo: NavHistoryStatus}} */ var historyStatus = {undo: {available: false}, redo: {available: false}};

/** @param {VireoHistoryOperation} operation @returns {NavHistoryStatus | null} */
function localHistoryStatus(operation) {
  var pageStatus = Vireo.pageHook('localHistoryStatus');
  return pageStatus ? pageStatus(operation) : null;
}

/** @param {VireoHistoryOperation} operation */
function historyBinding(operation) {
  if (location.pathname === '/pipeline/rapid-review') {
    return operation === 'undo' ? navbarState.shortcuts?.pipeline_rapid_review?.undo ?? 'ctrl+z' : '';
  }
  if (location.pathname === '/library' || location.pathname === '/browse' || nativeMenuLightboxOpen()) {
    return photoKey(navbarState.shortcuts?.browse, operation);
  }
  return operation === 'undo' ? 'ctrl+z' : 'ctrl+shift+z';
}

export function renderHistoryControls() {
  var blocked = historyBusy || historyPendingWrites > 0;
  /** @type {VireoHistoryOperation[]} */ (['undo', 'redo']).forEach(function(operation) {
    var button = /** @type {HTMLButtonElement} */ (document.getElementById(operation === 'undo' ? 'historyUndoBtn' : 'historyRedoBtn'));
    var status = localHistoryStatus(operation) || historyStatus[operation === 'undo' ? 'undo' : 'redo'];
    button.disabled = blocked || !status.available;
    var label = operation === 'undo' ? 'Undo' : 'Redo';
    button.title = status.available ? label + ': ' + status.description : 'Nothing to ' + operation;
    const key = historyBinding(operation);
    if (key) button.title += ' (' + formatShortcut(key) + ')';
    button.setAttribute('aria-label', button.title);
    if (key) button.setAttribute('aria-keyshortcuts', key.startsWith('ctrl+') ?
      'Control+' + key.slice(5) + ' Meta+' + key.slice(5) : key);
    else button.removeAttribute('aria-keyshortcuts');
  });
  var status = localHistoryStatus('undo') || historyStatus.undo;
  /** @type {HTMLElement} */ (document.getElementById('undoMsg')).textContent = historyBusy ? 'Updating…' : (status.description || '');
  /** @type {HTMLElement} */ (document.getElementById('undoToast')).setAttribute('aria-busy', String(blocked));
}

function refreshHistoryControls() {
  var seq = ++historyStatusSeq;
  return Promise.all([
    /** @type {Promise<NavHistoryStatus>} */ (safeFetch('/api/undo/status', {}, {toast: false})),
    /** @type {Promise<NavHistoryStatus>} */ (safeFetch('/api/redo/status', {}, {toast: false}))
  ]).then(function(results) {
    if (seq !== historyStatusSeq) return;
    historyStatus = {undo: results[0], redo: results[1]};
    renderHistoryControls();
  }).catch(function() {
    // Keep the last known action retryable after a transient status failure.
    if (seq === historyStatusSeq) renderHistoryControls();
  });
}
// Local editor steps change synchronously and need no server status poll.
window.addEventListener('focus', refreshHistoryControls);
export function vireoHistoryBusy() { return historyBusy; }

/** @param {VireoHistoryOperation} operation @param {HTMLButtonElement} [btn] @param {number} [editId] */
async function changeHistory(operation, btn, editId) {
  if (historyBusy || historyPendingWrites || document.querySelector(
    '#cullInspection[open], .grm-overlay.open, .inspect-overlay.open, #queuePrompt:not([hidden])')) return false;
  var changeLocalHistory = Vireo.pageHook('changeLocalHistory');
  if (changeLocalHistory && editId == null) {
    var localResult = changeLocalHistory(operation);
    if (localResult !== null) return localResult;
  }
  var beforeHistoryChange = Vireo.pageHook('beforeHistoryChange');
  if (beforeHistoryChange && beforeHistoryChange() === false) return false;
  historyBusy = true;
  document.dispatchEvent(new CustomEvent('vireo:edit-history-busy', {detail: {busy: true}}));
  if (btn) btn.disabled = true;
  renderHistoryControls();
  try {
    /** @type {NavHistoryChange} */ var data = await safeFetch('/api/' + operation, {
      method: 'POST',
      ...(editId == null ? {} : {headers: {'Content-Type': 'application/json'}, body: JSON.stringify({edit_id: editId})}),
    });
    if (!data || !data.ok) return false;
    _lbRefreshEditRecipeCache(data.edit_recipes);
    // Invalidate older in-flight lightbox flag reads before refreshing it.
    lbState.flagEditSeq++;
    var description = data[operation === 'undo' ? 'undone' : 'redone'];
    showToast((operation === 'undo' ? 'Undone: ' : 'Redone: ') + description, 'success');
    // The change stands, but something that follows it did not (Process
    // Review's saved results); say so instead of leaving it to the log.
    if (data.warning) showToast(data.warning, 'warning');
    // Something the replay did that its description does not say.
    if (data.notice) showToast(data.notice, 'info');
    _historySessionCount = Math.max(0, _historySessionCount + (operation === 'undo' ? -1 : 1));
    /** @type {HTMLElement} */ (document.getElementById('historyBadge')).textContent = String(_historySessionCount || '');
    loadEditHistory();
    document.dispatchEvent(new CustomEvent('vireo:edit-history-changed', {
      detail: { operation: operation, result: data }
    }));
    var afterHistoryChange = Vireo.pageHook('afterHistoryChange');
    if (afterHistoryChange) {
      try { await afterHistoryChange(data); }
      catch (e) { showToast('The edit was saved, but the view could not refresh. Reload to see the current state.', 'error'); }
    }
    await refreshHistoryLightbox();
    return true;
  } catch (e) {
    // A permanent conflict can retire an action while preserving its audit.
    // Invalidate stale row actions immediately; a list reload can be slow or fail.
    document.querySelectorAll('#bpHistoryList .bp-history-row button, #bpHistoryList .bp-history-redo button').forEach(function(button) { button.remove(); });
    historyStatus = {undo: {available: false}, redo: {available: false}};
    loadEditHistory();
    return false;
  } finally {
    await refreshHistoryControls();
    historyBusy = false;
    document.dispatchEvent(new CustomEvent('vireo:edit-history-busy', {detail: {busy: false}}));
    if (btn) btn.disabled = false;
    renderHistoryControls();
  }
}

async function refreshHistoryLightbox() {
  var photoId = vireoLightboxSession.requestedPhotoId();
  var openToken = vireoLightboxSession.capture();
  if (photoId == null || !/** @type {HTMLElement} */ (document.getElementById('lightboxOverlay')).classList.contains('active')) return;
  try {
    /** @type {NavPhoto} */ var photo = await safeFetch('/api/photos/' + photoId, {}, {toast: false});
    if (!vireoLightboxSession.isCurrent(openToken)) return;
    _lbPhotoDataByPhoto[photoId] = photo;
    _lbRecordFlag(photoId, photo.flag);
    recordLightboxRating(photoId, photo.rating ?? 0);
    document.dispatchEvent(new CustomEvent('lightbox:detailloaded', {detail: {photoId}}));
    _lbRenderKeywords(photo.keywords);
    _lbRenderLifeListPanel(photoId);
  } catch (e) {
    showToast('The edit was saved, but the photo details could not refresh. Reopen the photo to see its current state.', 'error');
  }
}

/** @param {HTMLButtonElement} [btn] */
export function doUndo(btn) { return changeHistory('undo', btn); }
/** @param {number} editId */
export function undoIdentification(editId) { return changeHistory('undo', undefined, editId); }
/** @param {HTMLButtonElement} [btn] */
export function doRedo(btn) { return changeHistory('redo', btn); }

// Browse keeps its configurable shortcut bindings; fields retain native
// text undo, and staged modal edits must not undo the catalog behind them.
Keymap.register('global', {name: 'undo_history', key: 'ctrl+z', action: function(e) {
  return historyShortcut(e, 'undo');
}});
Keymap.register('global', {name: 'redo_history', key: 'ctrl+shift+z', action: function(e) {
  return historyShortcut(e, 'redo');
}});
/** @param {Event} e @param {VireoHistoryOperation} operation */
function historyShortcut(e, operation) {
  // The Library's grid and viewer handle their configured keys before this
  // runs. Its other dialog panels bind no keys, so take the configured key here.
  var libraryPanel = location.pathname === '/library' && document.querySelector('#viewDialog[open]') &&
    !document.querySelector('dialog[open]:not(#viewDialog)') &&
    Keymap.matchesShortcut(/** @type {KeyboardEvent} */ (e), photoKey(navbarState.shortcuts?.browse, operation));
  if (!libraryPanel && (['/browse', '/library'].includes(location.pathname) || location.pathname.indexOf('/edit') === 0)) return false;
  if (location.pathname === '/pipeline/rapid-review') return true;
  if (nativeMenuLightboxOpen()) return false;
  if (document.querySelector('#cullInspection[open], .grm-overlay.open, .inspect-overlay.open, #queuePrompt:not([hidden])')) return true;
  if (/** @type {HTMLElement | null} */ (document.querySelector('.modal-overlay.open, .grm-overlay.open, .inspect-overlay.open, .help-overlay.active, .folder-browser-overlay.open, .shortcuts-overlay.open'))) return false;
  e.stopImmediatePropagation();
  changeHistory(operation);
  return true;
}


function _bumpHistoryBadge() {
  _historySessionCount++;
  var badge = /** @type {HTMLElement} */ (document.getElementById('historyBadge'));
  if (badge) badge.textContent = String(_historySessionCount);
  if (currentBpTab === 'history') loadEditHistory();
}

// Track at the shared transport so fetch, Request objects, and safeFetch
// all participate in the same pending-write guard exactly once.
/** @type {VireoApi} */ (/** @type {VireoNamespace} */ (Vireo).api).trackHistoryRequest = function(input, opts, send) {
  var url = input instanceof Request ? input.url : String(input);
  var method = (opts && opts.method) || (input instanceof Request ? input.method : 'GET');
  var mutation = /^(POST|PUT|PATCH|DELETE)$/i.test(method);
  var historyWrite = mutation && /\/(rating|flag|color_label|keywords|edit-recipe|batch\/|predictions\/|culling\/|misses\/reject|highlights\/(confirm|relabel)|species-highlights|photo-preferences|species-best\/choose|species\/label-cluster|encounters\/species|sync\/discard|pipeline\/(detach-|group\/apply|save-cache)|photos\/\d+\/(wildlife_excluded|location|subject-identifications)|detections\/\d+\/subject-verdict)/.test(url);
  if (historyWrite && historyBusy) {
    /** @type {Error & {code?: string}} */ var error = new Error('Undo or redo is still finishing — try again in a moment');
    error.code = 'history_busy';
    showToast(error.message, 'warning');
    return Promise.reject(error);
  }
  if (historyWrite) { historyPendingWrites++; renderHistoryControls(); }
  return Promise.resolve().then(send).then(function(response) {
    if (historyWrite && response.ok) _bumpHistoryBadge();
    return response;
  }).finally(function() {
    if (historyWrite) {
      historyPendingWrites--;
      refreshHistoryControls();
      renderHistoryControls();
    }
  });
};

/** @param {string | undefined} isoStr */
function _timeAgo(isoStr) {
  var d = new Date(isoStr + 'Z');
  var now = new Date();
  var sec = Math.floor((now.getTime() - d.getTime()) / 1000);
  if (sec < 60) return 'just now';
  if (sec < 3600) return Math.floor(sec / 60) + 'm ago';
  if (sec < 86400) return Math.floor(sec / 3600) + 'h ago';
  return d.toLocaleDateString();
}

/** @param {'history' | 'jobs' | 'logs'} tab */
export function showBottomPanel(tab) {
  // The palette can open over the lightbox, which covers the bottom panel.
  if (nativeMenuLightboxOpen()) closeLightbox();
  if (!document.getElementById('bottomPanel')?.classList.contains('open')) toggleBottomPanel();
  switchBpTab(tab);
}

export function toggleBottomPanel() {
  var panel = /** @type {HTMLElement} */ (document.getElementById('bottomPanel'));
  var toggle = /** @type {HTMLElement} */ (document.getElementById('bottomToggle'));
  panel.classList.add('animating');
  panel.classList.toggle('open');
  toggle.classList.toggle('open');
  var isOpen = panel.classList.contains('open');
  labelBottomPanelToggles(isOpen);
  localStorage.setItem('vireo_panel_open', String(isOpen));
  var h = isOpen ? (parseInt(localStorage.getItem('vireo_panel_height') || '') || 240) : 0;
  panel.style.height = h + 'px';
  var newPad = isOpen ? (h + 28) + 'px' : '28px';
  document.body.style.paddingBottom = newPad;
  document.body.style.setProperty('--bottom-offset', newPad);
  // Start/stop SSE and polling based on panel visibility
  if (isOpen) {
    startLogStream();
    refreshLogLines();
    // Fast poll while panel open; pause slow nav poll to avoid double-polling
    _navJobPollTimer = stopJobPoll(_navJobPollTimer);
    if (!_jobPollTimer) { pollJobs(); _jobPollTimer = startJobPoll(2000); }
  } else {
    stopLogStream();
    _jobPollTimer = stopJobPoll(_jobPollTimer);
    // Resume slow poll for navbar badge
    if (!_navJobPollTimer) { _navJobPollTimer = startJobPoll(15000); }
  }
  setTimeout(function() { panel.classList.remove('animating'); }, 200);
}

/* ---------- Panel drag resize ---------- */
(function() {
  var handle = /** @type {HTMLElement} */ (document.getElementById('bpDragHandle'));
  var panel = /** @type {HTMLElement} */ (document.getElementById('bottomPanel'));
  var dragging = false;
  var startY = 0, startH = 0;

  handle.addEventListener('mousedown', function(e) {
    dragging = true;
    startY = e.clientY;
    startH = panel.offsetHeight;
    handle.classList.add('dragging');
    document.body.style.userSelect = 'none';
    e.preventDefault();
  });

  document.addEventListener('mousemove', function(e) {
    if (!dragging) return;
    var newH = Math.max(100, Math.min(window.innerHeight - 100, startH + (startY - e.clientY)));
    panel.style.height = newH + 'px';
    document.body.style.paddingBottom = (newH + 28) + 'px';
    document.body.style.setProperty('--bottom-offset', (newH + 28) + 'px');
  });

  document.addEventListener('mouseup', function() {
    if (!dragging) return;
    dragging = false;
    handle.classList.remove('dragging');
    document.body.style.userSelect = '';
    localStorage.setItem('vireo_panel_height', String(panel.offsetHeight));
  });
})();

/* ---------- Log stream lifecycle ---------- */
function startLogStream() {
  if (lpSource) return;
  lpSource = new EventSource('/api/logs/stream');
  lpSource.addEventListener('log', function(e) {
    try { addLpLine(JSON.parse(e.data)); } catch(ex) { /* ignore malformed SSE data */ }
  });
}

function stopLogStream() {
  if (lpSource) { lpSource.close(); lpSource = null; }
}

/* ---------- Jobs polling ---------- */
// Pages signal job completion via this event so activeJobs stays current
window.addEventListener('vireo-job-done', function(e) {
  refreshHistoryControls();
  var jobId = /** @type {CustomEvent<{job_id?: string}>} */ (e).detail?.job_id;
  if (jobId) {
    activeJobs = activeJobs.filter(function(j) { return j.id !== jobId; });
    renderJobs();
    updateSummary();
    updateActivityDot();
    updateDockProgress();
    updateRuntimeWarningBanner();
  }
});

function pollJobs() {
  fetch('/api/jobs')
    .then(function(r) { return r.json(); })
    .then(function(/** @type {NavJobsPayload} */ data) {
      // Import tags and other worker edits commit after their start request
      // returns. Reconcile even if a short job finished between two polls.
      refreshHistoryControls();
      activeJobs = data.active || [];
      _activeWsId = data.active_workspace_id || null;
      renderJobs();
      updateSummary();
      updateActivityDot();
      updateDockProgress();
      updateRuntimeWarningBanner();
    })
    .catch(function() { /* The next poll retries. */ });
}

// Show OS-level progress on the dock/taskbar icon for the longest-running
// job so users can see progress when the window is minimized. No-op outside
// Tauri. With multiple concurrent jobs we pick the one that started first
// (earliest started_at); phases without a known total pulse instead.
/** @type {{state: string | null; value: number | null}} */ var _lastDockProgress = { state: null, value: -1 };
/** @param {NavProgress | null | undefined} progress */
function bpActiveProgress(progress) {
  if (!progress) return null;
  if (typeof progress.phase_current === 'number' && Number(progress.phase_total) > 0) {
    return {
      current: progress.phase_current,
      total: Number(progress.phase_total),
      label: progress.phase_label || progress.phase || 'Current phase',
      phase: true,
    };
  }
  if (Number(progress.total) > 0) {
    return {
      current: progress.current || 0,
      total: Number(progress.total),
      label: 'Overall',
      phase: false,
    };
  }
  return null;
}

/**
 * The status bar's speed suffix, or '' when the job reports none.
 *
 * A job's `rate` counts the items it finished, never bytes: standalone jobs
 * report items per second of the `current` they count, and the pipeline
 * reports the running stage's files per minute (`rate_unit: 'per_minute'`).
 * The pipeline's `current`/`total` are weighted stage progress, not files, so
 * its suffix names the files it counts. A standalone rate is a bare "/min" of
 * the counts beside it, so it is left out while those counts are a sub-phase's.
 * @param {NavProgress | null | undefined} progress
 * @param {boolean} showingPhaseCounts
 */
function bpRateText(progress, showingPhaseCounts) {
  var rate = Number(progress?.rate) || 0;
  if (rate <= 0) return '';
  if (progress?.rate_unit === 'per_minute') {
    return ' · ' + Math.round(rate).toLocaleString() + ' files/min';
  }
  if (showingPhaseCounts) return '';
  var perMinute = rate * 60;
  return ' · ' + (perMinute < 10 ? perMinute.toFixed(1) : Math.round(perMinute).toLocaleString()) + '/min';
}

/** @param {{current: number; total: number} | null} info */
function bpProgressPct(info) {
  if (!info || !info.total) return 0;
  return Math.max(0, Math.min(100, Math.round((info.current / info.total) * 100)));
}

function updateDockProgress() {
  if (!window.__TAURI_INTERNALS__) return;
  var running = activeJobs.filter(function(j) {
    return j.status === 'running' && countsForBadge(j);
  });
  var state, value;
  if (running.length === 0) {
    state = 'none'; value = null;
  } else {
    var longest = /** @type {NavJob} */ (running[0]);
    for (const candidate of running.slice(1)) {
      var a = candidate.started_at || '';
      var b = longest.started_at || '';
      if (a && (!b || a < b)) longest = candidate;
    }
    var progressInfo = bpActiveProgress(longest.progress);
    if (progressInfo) {
      var pct = bpProgressPct(progressInfo);
      state = 'normal'; value = pct;
    } else {
      state = 'indeterminate'; value = null;
    }
  }
  if (_lastDockProgress.state === state && _lastDockProgress.value === value) return;
  _lastDockProgress = { state: state, value: value };
  try {
    window.__TAURI_INTERNALS__.invoke('set_job_progress', {
      progress: value,
      indeterminate: state === 'indeterminate',
    }).catch(function() { /* The dock progress is only a hint. */ });
  } catch (e) { /* ignore */ }
}

function renderJobs() {
  var container = /** @type {HTMLElement} */ (document.getElementById('bpJobsList'));
  // "Active" includes queued/pending work waiting behind a busy slot,
  // not just running ones. Otherwise the bottom panel shows nothing
  // when the user has queued work and the slot is held by a sibling
  // pipeline — there'd be no way to find or cancel the queued run
  // from this surface.
  var allRunning = activeJobs.filter(isLiveJob);
  var attentionJobs = allRunning.filter(countsForBadge);
  // Include startup and maintenance jobs without a catalog key in the
  // library's job list. Only older records can refer to a retired photo set.
  var thisWs = allRunning.filter(function(j) {
    return j.workspace_id == null || j.workspace_id === _activeWsId;
  });
  var otherWs = allRunning.filter(function(j) {
    return j.workspace_id != null && j.workspace_id !== _activeWsId;
  });

  // Badges count attention-worthy work across all jobs. Ambient system
  // jobs stay visible in the panel without asking for attention.
  /** @type {HTMLElement} */ (document.getElementById('jobsBadge')).textContent = String(attentionJobs.length);
  var navBadge = /** @type {HTMLElement} */ (document.getElementById('navJobBadge'));
  if (navBadge) navBadge.textContent = attentionJobs.length > 0 ? ' (' + attentionJobs.length + ')' : '';

  if (allRunning.length === 0) {
    // "Last run" fallback must exclude live state — running,
    // queued, and pending. A queued job that hasn't started is not a "last
    // run" any more than a running one is.
    var lastDone = activeJobs.filter(function(j) { return !isLiveJob(j); }).sort(function(a, b) {
      return String(b.finished_at || b.created_at || '').localeCompare(String(a.finished_at || a.created_at || ''));
    })[0];
    if (lastDone) {
      container.innerHTML = '<div style="font-size:12px;color:var(--text-muted);padding:4px 0;">No active jobs. Last run: ' +
        bpEscape(formatJobType(lastDone.type)) + ' ' + (lastDone.status === 'completed' ? '\u2713' : '\u2717') +
        ' <a href="/jobs" style="color:var(--accent);text-decoration:none;">View history \u2192</a></div>';
    } else {
      container.innerHTML = '<div style="font-size:12px;color:var(--text-muted);padding:4px 0;">No active jobs. ' +
        '<a href="/jobs" style="color:var(--accent);text-decoration:none;">View history \u2192</a></div>';
    }
    return;
  }

  var html = '';

  // Library jobs
  if (thisWs.length > 0) {
    html += renderJobList(thisWs);
  } else if (otherWs.length > 0) {
    html += '<div style="font-size:12px;color:var(--text-muted);padding:4px 0;">No jobs in this library.</div>';
  }

  // Jobs for earlier photo sets
  if (otherWs.length > 0) {
    html += '<div style="margin-top:8px;padding-top:8px;border-top:1px solid var(--border-color);">';
    html += '<div style="font-size:11px;color:var(--text-invisible);margin-bottom:4px;">Earlier photo sets</div>';
    html += '<div style="font-size:11px;color:var(--text-muted);margin-bottom:6px;">These jobs were started for an earlier photo set and keep running. You can view them here.</div>';
    html += renderJobList(otherWs);
    html += '</div>';
  }

  container.innerHTML = html;
}

/**
 * The step whose counts belong beside the phase a job is showing, or null.
 *
 * A Process run names the stage of its latest progress event in `stage_id`
 * (and the model's own step in `step_id` while it classifies), and each stage
 * counts its photos on the step of the same id. `step_id` is trusted only
 * while it belongs to that stage: progress payloads merge, so one from an
 * earlier stage can still be there.
 * @param {NavJob} job
 */
function bpPhaseStep(job) {
  var stageId = job.progress && job.progress.stage_id;
  if (!stageId) return null;
  var ownStepId = job.progress && job.progress.step_id;
  var ids = ownStepId && ownStepId.startsWith(stageId + ':') ? [ownStepId, stageId] : [stageId];
  for (const id of ids) {
    var step = (job.steps || []).find(function(s) { return s.id === id && s.status === 'running'; });
    if (step && step.progress && Number(step.progress.total) > 0) return step;
  }
  return null;
}

/**
 * The counts of the phase a job is in, when it reports any: its own sub-phase
 * counts, else the counts of the Process stage that is running.
 * @param {NavJob} job
 * @param {ReturnType<typeof bpActiveProgress>} info
 */
function bpPhaseCounts(job, info) {
  if (info && info.phase) return {current: info.current, total: info.total};
  var step = bpPhaseStep(job);
  if (!step || !step.progress) return null;
  return {current: step.progress.current || 0, total: Number(step.progress.total)};
}

/**
 * A job's progress as its status line says it.
 *
 * A Process run's overall `current`/`total` are stage weights, not photos, so
 * its overall figure is a percent and its counts are the running stage's.
 * Every other job counts real items overall.
 * @param {NavJob} job
 * @param {ReturnType<typeof bpActiveProgress>} info
 */
function bpCountText(job, info) {
  if (!info) return '';
  var weighted = job.type === 'pipeline';
  var phase = bpPhaseCounts(job, info);
  var shown = phase || info;
  var bytes = job.type.includes('download') && shown.total > 1000000;
  var counts = bytes
    ? (shown.current / (1024*1024)).toFixed(0) + '/' + (shown.total / (1024*1024)).toFixed(0) + ' MB'
    : shown.current.toLocaleString() + '/' + shown.total.toLocaleString();
  var overall = {current: (job.progress && job.progress.current) || 0, total: Number(job.progress && job.progress.total) || 0};
  if (!phase) {
    return 'Overall: ' + (weighted ? bpProgressPct(overall) + '%' : counts + ' (' + bpProgressPct(overall) + '%)');
  }
  var text = 'This phase: ' + counts + ' (' + bpProgressPct(phase) + '%)';
  if (overall.total > 0) {
    text += ' · Overall: ' + (weighted
      ? bpProgressPct(overall) + '%'
      : overall.current.toLocaleString() + '/' + overall.total.toLocaleString());
  }
  return text;
}

/**
 * The errors and warnings a live job has recorded so far.
 *
 * Steps follow the Jobs page: a step that completed with a count had gaps it
 * could carry on past (thumbnails that need attention), which are warnings and
 * do not fail the run; the count of a running or failed step is errors.
 *
 * A running step may report its count only when it finishes, while failures
 * it hits along the way (a scan's unreadable sidecars, refused folders) land
 * in the error list at once, so a stepped job never shows fewer errors than
 * its list holds. The larger of the two is used rather than their sum, since
 * a failed step's count and the list can name the same failures.
 *
 * A Process run's `notes` are entries of its error list that explain a benign
 * skip (no detections to mask, an optional download that failed); they do not
 * fail the run, so they are not counted, nor is a step error that repeats one.
 * @param {NavJob} job
 */
function bpIssueCounts(job) {
  var notes = job.notes || [];
  var isNote = function(/** @type {string} */ text) {
    return notes.some(function(note) {
      return note === text || note.slice(-(text.length + 2)) === '] ' + text;
    });
  };
  var listed = (job.errors || []).filter(function(error) {
    return notes.indexOf(error) === -1;
  }).length;
  var counts = {errors: 0, warnings: 0};
  (job.steps || []).forEach(function(step) {
    var stepError = step.error && !isNote(step.error) ? 1 : 0;
    var count = Math.max(Number(step.error_count) || 0, stepError);
    if (step.status === 'completed') counts.warnings += count;
    else counts.errors += count;
  });
  counts.errors = Math.max(counts.errors, listed);
  return counts;
}

/** @param {number} count @param {string} noun */
function bpIssueText(count, noun) {
  if (count <= 0) return '';
  return count.toLocaleString() + ' ' + noun + (count === 1 ? '' : 's');
}

/**
 * A live job's errors and warnings as the status line shows them, each in its
 * own color, errors first.
 * @param {NavJob} job
 * @returns {{text: string; className: string; color: string}[]}
 */
function bpIssueParts(job) {
  var counts = bpIssueCounts(job);
  return [
    {text: bpIssueText(counts.errors, 'error'), className: 'errors', color: 'var(--danger)'},
    {text: bpIssueText(counts.warnings, 'warning'), className: 'warnings', color: 'var(--warning, #d99a24)'},
  ].filter(function(part) { return part.text !== ''; });
}

/** @param {NavJob[]} jobs */
function renderJobList(jobs) {
  var html = '';
  jobs.forEach(function(j) {
    var phase = j.progress && j.progress.phase ? j.progress.phase : '';
    var detail = bpCountText(j, bpActiveProgress(j.progress));
    if (j.status === 'running' && j.progress && detail) detail += window.VireoEta.estimateSuffix(j.progress);
    // Queued/pending work gets a muted dot so the user can tell it apart
    // from jobs actually consuming the GPU.
    var isWaiting = isWaitingJob(j);
    var isPaused = j.status === 'pausing' || j.status === 'paused';
    var waitingLabel = isPaused ? j.status : j.status === 'running' ? 'waiting' : 'queued';
    var dotBg = isPaused ? 'var(--warning, #d99a24)' :
      (isWaiting ? 'var(--text-muted)' : 'var(--accent)');
    html += '<div class="bp-compact-job" style="display:flex;align-items:center;gap:8px;padding:4px 0;font-size:12px;">';
    html += '<span style="width:6px;height:6px;border-radius:50%;background:' + dotBg + ';flex-shrink:0;"></span>';
    html += '<span style="font-weight:600;">' + bpEscape(formatJobType(j.type)) + '</span>';
    if (j.origin === 'system') {
      const reason = bpEscape(j.reason || 'Started by Vireo').replace(/"/g, '&quot;');
      html += '<span title="' + reason + '" style="font-size:10px;padding:0 5px;border-radius:3px;border:1px solid var(--border-subtle);color:var(--text-muted);">Vireo</span>';
    }
    if (isWaiting || isPaused) html += '<span style="color:var(--text-muted);">(' + waitingLabel + ')</span>';
    if (phase) html += '<span style="color:var(--text-muted);">\u2014 ' + bpEscape(phase) + '</span>';
    if (detail) html += '<span style="color:var(--text-muted);font-variant-numeric:tabular-nums;">' + detail + '</span>';
    bpIssueParts(j).forEach(function(part) {
      html += '<span class="bp-job-' + part.className + '" style="color:' + part.color + ';font-variant-numeric:tabular-nums;">' + part.text + '</span>';
    });
    html += '<a href="/jobs" style="margin-left:auto;color:var(--accent);text-decoration:none;font-size:11px;white-space:nowrap;">View \u2192</a>';
    html += '</div>';
  });
  return html;
}

function updateSummary() {
  var summary = /** @type {HTMLElement} */ (document.getElementById('jobSummary'));
  var liveJobs = activeJobs.filter(isLiveJob);
  var attentionJobs = liveJobs.filter(countsForBadge);
  var running = attentionJobs.filter(function(j) { return j.status === 'running' && !isWaitingJob(j); });
  var waiting = attentionJobs.filter(isWaitingJob);
  var paused = attentionJobs.filter(function(j) {
    return j.status === 'pausing' || j.status === 'paused';
  });

  if (running.length === 0 && waiting.length === 0 && paused.length > 0) {
    summary.textContent = paused.length === 1
      ? formatJobType(paused[0]?.type) + ' ' + paused[0]?.status
      : paused.length + ' jobs paused';
    summary.classList.add('idle');
    summary.classList.remove('active');
    return;
  }

  if (running.length === 0 && waiting.length === 0) {
    if (liveJobs.length > 0) {
      summary.textContent = liveJobs.length === 1
        ? 'Background: ' + formatJobType(liveJobs[0]?.type)
        : liveJobs.length + ' background jobs';
    } else {
      summary.textContent = 'No active jobs';
    }
    summary.classList.add('idle');
    summary.classList.remove('active');
    return;
  }

  summary.classList.remove('idle');

  // When the slot is empty and only waiting jobs exist (shouldn't
  // happen with the current scheduler — promotion is immediate on
  // enqueue when a slot is free — but cheap to handle), render a
  // short waiting-state line. Waiting jobs have no progress to drive
  // the running-job render path below.
  if (running.length === 0) {
    summary.textContent = waiting.length === 1
      ? formatJobType(waiting[0]?.type) + ' waiting'
      : waiting.length + ' jobs waiting';
    return;
  }

  var j = /** @type {NavJob} */ (running[0]);
  var text = formatJobType(j.type);
  if (j.progress && j.progress.phase) {
    text += ' — ' + j.progress.phase;
  }
  // Errors and warnings come before the speed and the "+ N more" backlog: the
  // line is cut with an ellipsis in a narrow window, and a run that is failing
  // photos must not read like one that is going well. Each keeps its color.
  var tail = '';
  var progressInfo = bpActiveProgress(j.progress);
  if (progressInfo) {
    text += ' · ' + bpCountText(j, progressInfo);
    if (j.status === 'running' && (j.progress?.job_eta || j.progress?.scan_eta || j.progress?.eta_state)) {
      tail += window.VireoEta.estimateSuffix(j.progress);
    }
    tail += bpRateText(j.progress, bpPhaseCounts(j, progressInfo) !== null);
  } else if (j.progress && j.progress.current_file) {
    text += ' ' + j.progress.current_file;
  }
  // The "+ N more" suffix counts running siblings AND any waiting jobs
  // so the user sees their total backlog at a glance.
  var extras = (running.length - 1) + waiting.length;
  if (extras > 0) tail += ' + ' + extras + ' more';
  /** @type {(string | HTMLElement)[]} */ var nodes = [text];
  bpIssueParts(j).forEach(function(part) {
    var issue = document.createElement('span');
    issue.className = 'job-summary-' + part.className;
    issue.style.color = part.color;
    issue.textContent = part.text;
    nodes.push(' · ', issue);
  });
  nodes.push(tail);
  summary.replaceChildren(...nodes);
}

function updateActivityDot() {
  // The dot signals attention-worthy work; ambient system jobs remain in
  // the Jobs panel without lighting up the navbar.
  var running = activeJobs.filter(isAttentionJob);
  var dot = /** @type {HTMLElement} */ (document.getElementById('navActivityDot'));
  if (dot) dot.classList.toggle('active', running.length > 0);
}


/* ---------- Log lines ---------- */
// Live log lines arrive over SSE at the job's log rate (can be many per
// second for hours). Doing per-line DOM work — appending, a forced
// auto-scroll reflow, and a full lpApplyFilter() re-scan over every
// retained node — saturates the renderer main thread and freezes the UI
// even while the backend stays responsive. So the live (non-bulk) path
// only enqueues; a single requestAnimationFrame flush coalesces a whole
// frame's worth of lines into one append + one scroll + one count write,
// with the level filter read once and applied inline per new node (no
// O(n) re-scan). lpApplyFilter() stays for the filter <select> onchange,
// where a full re-scan of existing lines is genuinely required.
/** @type {NavLogRecord[]} */ var _lpPending = [];
var _lpFlushScheduled = false;

function _lpMinOrder() {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('lpLevelFilter'));
  return LEVEL_ORDER[sel ? sel.value : 'DEBUG'] || 0;
}

/** @param {NavLogRecord} record @param {number} minOrder */
function _lpMakeLineEl(record, minOrder) {
  var time = new Date(record.time * 1000);
  var timeStr = window.VireoTime.time(time, { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  var div = document.createElement('div');
  div.className = 'lp-line lp-' + record.level;
  div.dataset.level = record.level;
  div.innerHTML = '<span class="lp-time">' + timeStr + '</span>' +
    '<span class="lp-level">' + record.level + '</span>' +
    bpEscape(record.message || '');
  // Apply the active level filter to just this node — cheap, and avoids
  // re-scanning every existing line on each new line.
  if ((LEVEL_ORDER[record.level] || 0) < minOrder) div.style.display = 'none';
  else lpVisible++;
  return div;
}

function updateLogPanelCount() {
  var count = String(lpLines.length);
  var prefix = _lpMinOrder() ? lpVisible + ' of ' : '';
  if (logThreshold) {
    count = String(lpVisible);
    prefix = 'Recent matches · ';
  }
  /** @type {HTMLElement} */ (document.getElementById('lpCount')).textContent = prefix + count;
  /** @type {HTMLElement} */ (document.getElementById('logsBadge')).textContent = count;
}

/** @param {ChildNode} node */
function removeLogPanelLine(node) {
  if (node instanceof HTMLElement && node.style.display !== 'none') lpVisible--;
  node.remove();
}

function _lpFlush() {
  _lpFlushScheduled = false;
  if (_lpPending.length === 0) return;
  var batch = _lpPending.filter(acceptLogLine);
  _lpPending = [];
  var container = /** @type {HTMLElement} */ (document.getElementById('lpContent'));
  if (!container) return;
  var minOrder = _lpMinOrder();

  for (const record of batch) lpLines.push(record);
  var overflow = lpLines.length - lpMaxLines;
  if (overflow > 0) lpLines.splice(0, overflow);

  // Only build nodes we'll actually keep — a single burst larger than
  // the cap would otherwise create (and immediately discard) thousands.
  var keepFrom = Math.max(0, batch.length - lpMaxLines);
  var frag = document.createDocumentFragment();
  for (const record of batch.slice(keepFrom)) {
    frag.appendChild(_lpMakeLineEl(record, minOrder));
  }
  container.appendChild(frag);
  while (container.childNodes.length > lpMaxLines && container.firstChild) {
    removeLogPanelLine(container.firstChild);
  }

  var autoScroll = /** @type {HTMLInputElement} */ (document.getElementById('lpAutoScroll'));
  if (autoScroll && autoScroll.checked) {
    container.scrollTop = container.scrollHeight;
  }
  updateLogPanelCount();
}

/** @param {NavLogRecord} record @param {boolean} [bulk] */
export function addLpLine(record, bulk) {
  if (bulk) {
    // Restore the saved tail synchronously without scrolling per line.
    if (lpLines.length >= lpMaxLines) {
      lpLines.shift();
      var firstB = /** @type {HTMLElement} */ (document.getElementById('lpContent')).firstChild;
      if (firstB) removeLogPanelLine(firstB);
    }
    lpLines.push(record);
    /** @type {HTMLElement} */ (document.getElementById('lpContent')).appendChild(
      _lpMakeLineEl(record, _lpMinOrder())
    );
    updateLogPanelCount();
    return;
  }
  if (!acceptLogLine(record)) return;
  _lpPending.push(record);
  // Bound the queue independent of rAF. A hidden/minimized tab pauses
  // requestAnimationFrame while the EventSource keeps delivering, so
  // without this the pending array would grow unbounded for the entire
  // life of a long job and then process one giant batch on resume.
  // Only the last lpMaxLines can ever be shown (the DOM cap in
  // _lpFlush), so dropping older pending records here is lossless and
  // mirrors the lpLines cap.
  if (_lpPending.length > lpMaxLines) {
    _lpPending.splice(0, _lpPending.length - lpMaxLines);
  }
  if (!_lpFlushScheduled) {
    _lpFlushScheduled = true;
    requestAnimationFrame(_lpFlush);
  }
}

export function lpApplyFilter() {
  refreshLogLines();
  lpVisible = 0;
  var minLevel = /** @type {HTMLSelectElement} */ (document.getElementById('lpLevelFilter')).value;
  var minOrder = LEVEL_ORDER[minLevel] || 0;
  /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#lpContent .lp-line')).forEach(function(el) {
    var ok = (LEVEL_ORDER[el.dataset.level || ''] || 0) >= minOrder;
    if (ok) lpVisible++;
    el.style.display = ok ? '' : 'none';
  });
  updateLogPanelCount();
}

/** @param {unknown} str */
function bpEscape(str) {
  if (str == null) return '';
  var div = document.createElement('div');
  div.appendChild(document.createTextNode(String(str)));
  return div.innerHTML;
}

// The name a user reads for a job type ("new_images_walk" is "Check folders
// for new photos"). The names come from the server's one table
// (vireo/job_type_names.py, published as window.VIREO_JOB_TYPE_NAMES); the two
// fallbacks below are the ones job_type_name applies there. Published on
// window so page scripts name jobs the same way.
/** @param {string | undefined} type @returns {string} */
export function formatJobType(type) {
  if (!type) return '';
  var key = String(type);
  var names = window.VIREO_JOB_TYPE_NAMES || {};
  if (Object.prototype.hasOwnProperty.call(names, key)) return String(names[key]);
  if (key.indexOf('download-') === 0 && key.length > 9) return 'Download a model (' + key.slice(9) + ')';
  var spelled = key.split(/[-_]+/)
    .filter(function(w) { return w.length > 0; })
    .map(function(w) { return w.toLowerCase() === 'nas' ? 'NAS' : w.toLowerCase(); })
    .join(' ');
  return spelled.charAt(0).toUpperCase() + spelled.slice(1);
}

// After the page's own scripts, as when this was a classic script waiting
// for DOMContentLoaded: module scripts always run before it fires.
document.addEventListener('DOMContentLoaded', init);

/** @param {HTMLElement | null} target */
export function restoreOverlayFocus(target) {
  const canFocus = (/** @type {HTMLElement | null} */ element) => !!element &&
    element !== document.body && element.isConnected && !element.matches(':disabled') &&
    !element.closest('[inert]') && element.getClientRects().length > 0 &&
    getComputedStyle(element).visibility === 'visible';
  const fallback = /** @type {HTMLElement | null} */ (document.querySelector('.nav-tab.active[href]'));
  const next = canFocus(target) ? target : fallback;
  if (canFocus(next)) next?.focus({preventScroll: true});
}
