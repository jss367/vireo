import { requestRemoval } from '../navbar-offline-removal.js';
import { lbState } from './shared-state.js';
import { _lbGuardReadOnly, vireoLightboxSession } from './state.js';
import { openLightbox } from './navigation.js';
import { closeLightbox } from './controls.js';
import { safeEventSource, safeFetch, showToast } from '../navbar-shared-helpers.js';

/* ---------- Delete Confirmation ---------- */
/** @type {number[]} */ export var _deletePhotoIds = [];
/** @type {((data: LightboxDeleteResult) => void) | null} */ export var _deleteCallback = null;
/** @type {EventSource | null} */ var _deleteJobSource = null;
/** @type {string[]} */ var _deleteProgressStageOrder = [];

export function showDeleteDialog(/** @type {number[]} */ photoIds, /** @type {number} */ companionCount, /** @type {((data: LightboxDeleteResult) => void) | null} */ callback) {
  _deletePhotoIds = photoIds;
  _deleteCallback = callback;
  var count = photoIds.length;
  /** @type {HTMLElement} */ (document.getElementById('deleteModalTitle')).textContent =
    count === 1 ? 'Delete photo?' : 'Delete ' + count + ' photos?';
  var compRow = /** @type {HTMLElement} */ (document.getElementById('deleteCompanionRow'));
  if (companionCount > 0) {
    compRow.style.display = '';
    /** @type {HTMLElement} */ (document.getElementById('deleteCompanionLabel')).textContent =
      'Also delete ' + companionCount + ' companion file' + (companionCount === 1 ? '' : 's');
    /** @type {HTMLInputElement} */ (document.getElementById('deleteCompanionCheck')).checked = true;
  } else {
    compRow.style.display = 'none';
  }
  /** @type {HTMLInputElement} */ (document.querySelector('input[name="deleteMode"][value="vireo"]')).checked = true;
  resetDeleteProgress();
  /** @type {HTMLElement} */ (document.getElementById('deleteModal')).classList.add('open');
}

export function hideDeleteModal() {
  if (_deleteJobSource) {
    _deleteJobSource.close();
    _deleteJobSource = null;
  }
  setDeleteModalBusy(false);
  resetDeleteProgress();
  /** @type {HTMLElement} */ (document.getElementById('deleteModal')).classList.remove('open');
  _deletePhotoIds = [];
  _deleteCallback = null;
}

function resetDeleteProgress() {
  var box = /** @type {HTMLElement} */ (document.getElementById('deleteProgress'));
  var detail = /** @type {HTMLElement} */ (document.getElementById('deleteProgressDetail'));
  if (box) box.style.display = 'none';
  if (detail) detail.textContent = '';
  _deleteProgressStageOrder = [];
  ['Files', 'Catalog', 'Cache'].forEach(function(name) {
    var row = /** @type {HTMLElement} */ (document.getElementById('deleteProgress' + name + 'Stage'));
    var status = /** @type {HTMLElement} */ (document.getElementById('deleteProgress' + name + 'Status'));
    if (!row) return;
    row.hidden = false;
    row.classList.add('waiting');
    row.classList.remove('active', 'complete', 'partial');
    delete row.dataset.failed;
    if (status) status.textContent = 'Waiting';
    var bar = row.querySelector('[role="progressbar"]');
    var fill = /** @type {HTMLElement | null} */ (row.querySelector('.inat-progress-fill'));
    if (bar) {
      bar.setAttribute('aria-valuemax', '1');
      bar.setAttribute('aria-valuenow', '0');
      bar.setAttribute('aria-valuetext', 'Waiting');
    }
    if (fill) fill.style.width = '0%';
  });
}

function setDeleteProgressStage(/** @type {string} */ stage, /** @type {string} */ state, /** @type {string | number | undefined} */ current = undefined, /** @type {string | number | undefined} */ total = undefined, /** @type {string | undefined} */ statusText = undefined) {
  var name = stage.charAt(0).toUpperCase() + stage.slice(1);
  var row = /** @type {HTMLElement} */ (document.getElementById('deleteProgress' + name + 'Stage'));
  if (!row) return;
  // A stage that has already recorded failures must not be silently
  // "completed" by a later phase transition \u2014 that would let the UI report
  // e.g. "Move files to Trash \u2713 Complete" while files were actually
  // retained. Keep the failure state visible until the modal is reset.
  if (state === 'complete' && row.dataset.failed) {
    return;
  }
  var status = /** @type {HTMLElement} */ (document.getElementById('deleteProgress' + name + 'Status'));
  var bar = row.querySelector('[role="progressbar"]');
  var fill = /** @type {HTMLElement | null} */ (row.querySelector('.inat-progress-fill'));
  current = Math.max(0, Number(current || 0));
  total = Math.max(0, Number(total || 0));
  var pct = (state === 'complete' || state === 'partial')
    ? 100
    : (total > 0 ? Math.max(0, Math.min(100, Math.round(100 * current / total))) : 0);

  row.classList.toggle('waiting', state === 'waiting');
  row.classList.toggle('active', state === 'active');
  row.classList.toggle('complete', state === 'complete');
  row.classList.toggle('partial', state === 'partial');
  if (fill) fill.style.width = pct + '%';
  if (bar) {
    bar.setAttribute('aria-valuemax', String(total || 1));
    bar.setAttribute(
      'aria-valuenow',
      String((state === 'complete' || state === 'partial') ? (total || 1) : current),
    );
  }

  var displayStatus = statusText;
  if (!displayStatus) {
    if (state === 'waiting') displayStatus = 'Waiting';
    else if (state === 'complete') displayStatus = '\u2713 Complete';
    else if (state === 'partial') displayStatus = 'Processed with errors';
    else if (total > 0) displayStatus = current + '/' + total;
    else displayStatus = 'Working\u2026';
  }
  if (status) status.textContent = displayStatus;
  if (bar) bar.setAttribute('aria-valuetext', displayStatus);
}

function startDeleteProgress(/** @type {string} */ mode, /** @type {number} */ count) {
  var filesRow = /** @type {HTMLElement} */ (document.getElementById('deleteProgressFilesStage'));
  var filesLabel = /** @type {HTMLElement} */ (document.getElementById('deleteProgressFilesLabel'));
  var diskMode = mode !== 'vireo';
  _deleteProgressStageOrder = diskMode
    ? ['files', 'catalog', 'cache']
    : ['catalog', 'cache'];
  if (filesRow) filesRow.hidden = !diskMode;
  if (filesLabel) {
    filesLabel.textContent = mode === 'disk_permanent'
      ? 'Delete files permanently'
      : 'Move files to Trash';
  }
  _deleteProgressStageOrder.forEach(function(stage) {
    setDeleteProgressStage(stage, 'waiting', 0, count);
  });
  var box = /** @type {HTMLElement} */ (document.getElementById('deleteProgress'));
  if (box) box.style.display = '';
}

function deleteProgressStageForPhase(/** @type {string} */ phase) {
  if (phase === 'Moving files to Trash' || phase === 'Deleting files permanently') {
    return 'files';
  }
  if (phase === 'Removing from Vireo' || phase === 'Removed from Vireo') {
    return 'catalog';
  }
  if (phase === 'Updating review cache' || phase === 'Cleaning cached files') {
    return 'cache';
  }
  if (phase === 'Starting delete') return _deleteProgressStageOrder[0];
  return null;
}

function markDeleteStageFailed(/** @type {string} */ stage, /** @type {number} */ failed, /** @type {number} */ current, /** @type {number} */ total) {
  var name = stage.charAt(0).toUpperCase() + stage.slice(1);
  var row = /** @type {HTMLElement} */ (document.getElementById('deleteProgress' + name + 'Stage'));
  if (!row) return;
  row.dataset.failed = String(failed);
  // ``failed`` is a per-photo count (len(failed_ids)) rather than a
  // per-path count. A single retained photo may leave both a companion and
  // its unattempted primary on disk, so labelling the number as "files"
  // would understate what remains -- label as photos to match the count's
  // real semantics.
  var statusText = failed === 1
    ? '1 photo retained'
    : failed + ' photos retained';
  setDeleteProgressStage(stage, 'partial', current, total, statusText);
}

function updateDeleteProgress(/** @type {LightboxDeleteProgress} */ data) {
  data = data || {};
  var box = /** @type {HTMLElement} */ (document.getElementById('deleteProgress'));
  var detail = /** @type {HTMLElement} */ (document.getElementById('deleteProgressDetail'));
  if (box) box.style.display = '';
  var phase = data.phase || 'Working';
  var total = Number(data.total || 0);
  var current = Number(data.current || 0);
  var failed = Number(data.failed || 0);
  var stageFailures = data.stage_failures || {};

  if (phase === 'Finishing') {
    _deleteProgressStageOrder.forEach(function(stage) {
      // Prefer the per-stage failure map so a single Finishing event is
      // enough to render the correct state even if an intermediate
      // per-stage emit never arrived. ``setDeleteProgressStage`` still
      // refuses to overwrite a stage flagged failed, so a stage already
      // marked partial by an earlier emit stays partial.
      var stageFailed = Number(stageFailures[stage] || 0);
      if (stageFailed > 0) {
        markDeleteStageFailed(stage, stageFailed, 0, 0);
      } else {
        setDeleteProgressStage(stage, 'complete');
      }
    });
    if (detail) detail.textContent = '';
    return;
  }

  var stage = deleteProgressStageForPhase(phase);
  var stageIndex = stage ? _deleteProgressStageOrder.indexOf(stage) : -1;
  if (stage && stageIndex >= 0) {
    _deleteProgressStageOrder.slice(0, stageIndex).forEach(function(previous) {
      setDeleteProgressStage(previous, 'complete');
    });
    var isDiskPhase = (
      phase === 'Moving files to Trash' ||
      phase === 'Deleting files permanently'
    );
    if (isDiskPhase && failed > 0 && total > 0 && current >= total) {
      // Filesystem step finished with retained files -- surface the failure
      // now rather than letting a later phase mark this stage green.
      markDeleteStageFailed(stage, failed, current, total);
    } else if (phase === 'Updating review cache') {
      // This usually completes too quickly to deserve its own bar. Keep the
      // cleanup bar monotonic at zero until per-photo cache cleanup begins.
      setDeleteProgressStage(stage, 'active', 0, 0, 'Updating review cache\u2026');
    } else if (phase === 'Removed from Vireo') {
      if (failed > 0) {
        // Catalog revalidation preserved rows whose identity changed mid-
        // delete -- keep the stage from turning green and let the user see
        // that the catalog work was only partially applied.
        markDeleteStageFailed(stage, failed, current, total);
      } else {
        setDeleteProgressStage(stage, 'complete', current, total);
      }
    } else {
      setDeleteProgressStage(
        stage, 'active', current, total,
        phase === 'Starting delete' ? 'Starting\u2026' : ''
      );
    }
  }

  var parts = [];
  if (data.current_file) parts.push(data.current_file);
  if (data.detail) parts.push(data.detail);
  if (detail) detail.textContent = parts.join(' · ');
}

// Ask before deleting, for good, the photos the Trash refused. The answer is
// the only thing between a failed Trash and an unrecoverable delete, so it is
// asked in the page: the desktop app never shows a native confirm(). Each
// row names a file that stopped a photo and the server's reason for it.
/** @param {{path?: string, error?: string}[]} trashFailed @param {number} photoCount @param {boolean} includeCompanions @returns {Promise<boolean>} */
export function confirmPermanentDelete(trashFailed, photoCount, includeCompanions) {
  var rows = trashFailed.map(function(f) {
    return [f.path, f.error].filter(Boolean).join(' \u2014 ');
  }).filter(Boolean);
  var shown = rows.slice(0, 5);
  if (rows.length > shown.length) shown.push('\u2026 and ' + (rows.length - shown.length) + ' more');
  var one = photoCount === 1;
  return Vireo.confirm({
    title: 'Delete permanently instead?',
    message: (one ? '1 photo' : photoCount + ' photos') + ' could not be moved to the Trash and ' +
      (one ? 'was' : 'were') + ' kept.\n\n' +
      'Deleting permanently removes ' + (one ? 'its' : 'their') + ' files from disk now' +
      (includeCompanions ? ', companion files included' : '') +
      '. They will not be in the Trash and cannot be recovered.',
    details: shown,
    confirmLabel: 'Delete permanently',
    cancelLabel: one ? 'Keep the photo' : 'Keep the photos',
    danger: true,
  });
}

async function handleDeleteJobComplete(/** @type {LightboxDeleteCompletion} */ evt, /** @type {((data: LightboxDeleteResult) => void) | null} */ savedCallback, /** @type {string} */ mode, /** @type {boolean} */ includeCompanions) {
  var data = evt && evt.result;
  // A delete that retained some photos after file errors ends "failed" but
  // still carries its result: handle it like a completed one so the
  // retained photos stay visible and the permanent-delete fallback is offered.
  var partial = !!(evt && evt.status === 'failed' && data &&
    data.failed_photo_ids && data.failed_photo_ids.length);
  if (!evt || !data || (evt.status !== 'completed' && !partial)) {
    hideDeleteModal();
    var errors = (evt && evt.errors) || [];
    showToast('Delete failed' + (errors.length ? ': ' + errors[0] : ''), 'error');
    return;
  }

  hideDeleteModal();

  var failedIds = (data.failed_photo_ids || []).filter(function(id, idx, all) {
    return all.indexOf(id) === idx;
  });
  var permanentlyDeleted = 0;
  if (data.trash_failed && data.trash_failed.length > 0 && failedIds.length) {
    if (await confirmPermanentDelete(data.trash_failed, failedIds.length, !!includeCompanions)) {
      try {
        // The server retains catalog rows whose Trash operation failed, so
        // retry by photo id and let it remove each row only after its
        // permanent file deletion succeeds. There is no retry by raw path:
        // the catalog row is what vouches for a file. ``confirm_permanent``
        // tells the server the user answered the question above; it refuses
        // a permanent delete without it.
        var retry = await /** @type {Promise<LightboxDeleteResult>} */ (safeFetch('/api/batch/delete', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({
            photo_ids: failedIds,
            mode: 'disk_permanent',
            confirm_permanent: true,
            include_companions: !!includeCompanions,
          }),
        }));
        permanentlyDeleted = Number(retry.deleted || 0);
        data.deleted += permanentlyDeleted;
        data.trashed += Number(retry.trashed || 0);
        data.trash_failed = retry.trash_failed || [];
        data.failed_photo_ids = retry.failed_photo_ids || [];
      } catch (e) {
        // safeFetch already surfaced the actionable error.
      }
    }
  }

  var movedToTrash = data.deleted - permanentlyDeleted;
  var msg = mode === 'vireo'
    ? data.deleted + ' photo' + (data.deleted === 1 ? '' : 's') + ' removed'
    : movedToTrash + ' photo' + (movedToTrash === 1 ? '' : 's') + ' moved to Trash';
  if (permanentlyDeleted) msg += '; ' + permanentlyDeleted + ' deleted permanently';
  if (data.failed_photo_ids && data.failed_photo_ids.length) {
    msg += '; ' + data.failed_photo_ids.length + ' retained after file errors';
  }
  showToast(msg, data.failed_photo_ids && data.failed_photo_ids.length ? 'error' : 'success');

  if (savedCallback) savedCallback(data);
}

// Toggle the delete modal's in-flight state. While busy we keep the modal
// open (rather than closing it instantly) so the user sees that their click
// registered and work is underway — deleting a large batch can take many
// seconds of synchronous backend work with no other feedback.
var _deleteBusy = false;
function setDeleteModalBusy(/** @type {boolean} */ busy, /** @type {number | undefined} */ count = undefined, /** @type {string | undefined} */ mode = undefined) {
  _deleteBusy = busy;
  var confirmBtn = /** @type {HTMLButtonElement} */ (document.getElementById('deleteConfirmBtn'));
  var cancelBtn = /** @type {HTMLButtonElement | null} */ (document.querySelector('#deleteModal .modal-btn-cancel'));
  // The mode radios and companion checkbox were already read into the request
  // when the delete started, so changing them mid-flight does nothing — lock
  // them too so the UI stays honest about what's in progress.
  var inputs = /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll(
    '#deleteModal input[name="deleteMode"], #deleteCompanionCheck'));
  if (busy) {
    var verb = mode === 'vireo' ? 'Removing' : 'Deleting';
    var noun = count === 1 ? 'photo' : count + ' photos';
    if (confirmBtn) {
      confirmBtn.disabled = true;
      confirmBtn.style.opacity = '0.85';
      confirmBtn.style.cursor = 'default';
      confirmBtn.innerHTML = '<span class="btn-spinner"></span>' + verb + ' ' + noun + '…';
    }
    if (cancelBtn) cancelBtn.disabled = true;
    inputs.forEach(function(el) { el.disabled = true; });
  } else {
    if (confirmBtn) {
      confirmBtn.disabled = false;
      confirmBtn.style.opacity = '';
      confirmBtn.style.cursor = 'pointer';
      confirmBtn.textContent = 'Delete';
    }
    if (cancelBtn) cancelBtn.disabled = false;
    inputs.forEach(function(el) { el.disabled = false; });
  }
}

export async function confirmDelete() {
  if (_deleteBusy) return;  // guard against double-submit
  var mode = /** @type {HTMLInputElement} */ (document.querySelector('input[name="deleteMode"]:checked')).value;
  var includeCompanions = /** @type {HTMLInputElement} */ (document.getElementById('deleteCompanionCheck')).checked &&
    /** @type {HTMLElement} */ (document.getElementById('deleteCompanionRow')).style.display !== 'none';
  var savedIds = _deletePhotoIds.slice();
  var savedCallback = _deleteCallback;
  setDeleteModalBusy(true, savedIds.length, mode);
  startDeleteProgress(mode, savedIds.length);
  updateDeleteProgress({
    phase: 'Starting delete',
    current: 0,
    total: savedIds.length,
  });
  try {
    var start = await /** @type {Promise<{job_id: number} | null>} */ (requestRemoval('/api/jobs/batch-delete', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        photo_ids: savedIds,
        mode: mode,
        include_companions: includeCompanions,
      }),
    }));
  } catch(e) { hideDeleteModal(); return; }
  if (!start) { hideDeleteModal(); return; }
  _deleteJobSource = safeEventSource('/api/jobs/' + start.job_id + '/stream', {
    onProgress: updateDeleteProgress,
    onComplete: function(/** @type {LightboxDeleteCompletion} */ evt) {
      _deleteJobSource = null;
      handleDeleteJobComplete(evt, savedCallback, mode, includeCompanions);
    },
    onError: function() {
      _deleteJobSource = null;
      hideDeleteModal();
    },
  });
}

export async function lightboxToggleWildlifeExcluded() {
  if (!vireoLightboxSession.requestedPhotoId()) return;
  if (_lbGuardReadOnly()) return false;
  const currentId = vireoLightboxSession.requestedPhotoId(); if (currentId == null) return;
  var excluded = !lbState.currentWildlifeExcluded;
  try {
    var setWildlifeExcludedFor = Vireo.pageHook('setWildlifeExcludedFor');
    if (setWildlifeExcludedFor) {
      var updated = await setWildlifeExcludedFor(currentId, excluded);
      if (updated === false) return false;
    } else {
      await safeFetch('/api/photos/' + currentId + '/wildlife_excluded', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ excluded: excluded }),
      }, { toast: false });
    }
    lbState.currentWildlifeExcluded = excluded;
  } catch (e) {
    showToast('Update failed: ' + (e instanceof Error ? e.message : 'unknown'), 'error');
  }
}

// The photo to show after a delete: the nearest photo after the deleted one,
// in the order the user was paging through, that the list still holds, else
// the nearest before it.
/** @returns {LightboxPhoto | null} */
export function _lbNextAfterDelete(/** @type {readonly LightboxPhoto[]} */ order, /** @type {number} */ deletedIndex, /** @type {readonly LightboxPhoto[]} */ remaining) {
  /** @param {LightboxPhoto | undefined} photo */
  var survivor = function(photo) {
    return (photo && remaining.find(function(x) { return x.id === photo.id; })) || null;
  };
  for (var after = deletedIndex + 1; after < order.length; after++) {
    var following = survivor(order[after]);
    if (following) return following;
  }
  for (var before = deletedIndex - 1; before >= 0; before--) {
    var preceding = survivor(order[before]);
    if (preceding) return preceding;
  }
  return null;
}

export function lightboxDelete() {
  if (_lbGuardReadOnly()) return false;
  var overlay = document.getElementById('lightboxOverlay');
  if (
    lbState.visualTransitionPending ||
    !vireoLightboxSession.requestedPhotoId() ||
    !overlay ||
    !overlay.classList.contains('active')
  ) return;
  const currentId = vireoLightboxSession.requestedPhotoId(); if (currentId == null) return;
  var p = lbState.photoList.find(function(x) { return x.id === currentId; });
  var companionCount = (p && p.companion_path) ? 1 : 0;

  showDeleteDialog([currentId], companionCount, function(data) {
    // If the server retained this photo because its Trash step failed (and
    // the user declined the permanent-delete fallback), leave it in the
    // lightbox and grid. Dropping it here would hide a file still on disk
    // until the next reload — the toast already told the user it was kept.
    var retained = (data && data.failed_photo_ids) || [];
    if (retained.indexOf(currentId) !== -1) {
      return;
    }

    // The order the user was paging through, taken before the page updates
    // its grid: Browse's lightbox shares the grid's array, and the page may
    // drop more rows than the deleted photo (its RAW+JPEG companion), so an
    // index into the list does not survive the hook.
    var order = lbState.photoList.slice();
    var idx = order.findIndex(function(x) { return x.id === currentId; });

    // Update the page's grid before touching lightbox state. Otherwise
    // Browse's `lightbox:closed` handler still finds the deleted row in
    // its photo list and re-selects it (loading stale detail state that this
    // block would then null out — leaving the sidebar blank).
    var removeDeletedLightboxPhoto = Vireo.pageHook('removeDeletedLightboxPhoto');
    if (removeDeletedLightboxPhoto) removeDeletedLightboxPhoto(currentId, data);

    // Remove the photo from the lightbox's list by id, unless the page's
    // list is this list and the hook already removed it.
    var remainingIdx = lbState.photoList.findIndex(function(x) { return x.id === currentId; });
    if (remainingIdx >= 0) lbState.photoList.splice(remainingIdx, 1);

    if (lbState.photoList.length === 0) {
      closeLightbox();
    } else {
      var next = idx >= 0 ? _lbNextAfterDelete(order, idx, lbState.photoList) : null;
      if (!next) return;
      // Re-evaluate the owning page's read-only decision for the next photo,
      // mirroring lightboxNav. The deleted photo was editable (_lbReadOnly ===
      // false), so without this hook openLightbox would inherit that and leave
      // Delete and Edit enabled when the next photo is out of scope
      // (Find Similar lists mix in-scope and out-of-scope results).
      /** @type {LightboxOpenOptions} */ var navOptions = {};
      var getLightboxOpenOptions = Vireo.pageHook('getLightboxOpenOptions');
      if (getLightboxOpenOptions) {
        var opened = getLightboxOpenOptions(next.id);
        if (opened && Object.prototype.hasOwnProperty.call(opened, 'readOnly')) {
          navOptions.readOnly = opened.readOnly;
          navOptions.readOnlyMessage = opened.readOnlyMessage;
          navOptions.marksEditable = opened.marksEditable;
        }
      }
      openLightbox(next.id, next.filename, lbState.photoList, navOptions);
    }

    document.dispatchEvent(new CustomEvent('lightbox:photodeleted', {
      detail: { photoId: currentId, result: data || null }
    }));
  });
  return true;
}
