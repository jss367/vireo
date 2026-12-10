// Import mode, file types, tags, validation, and the Start button gate.
// ES module.

import { updateAdvancedImportOptions, updateAfterMoveUI } from './after-import.js';
import {
  hideDestStructure, importIsAbsolutePath, importRemoteTarget, importRemoteTargetId, normalizeRemoteSubpath,
  onImportDestModeChange,
} from './destinations.js';
import { importLocationChoicesProblem, importLocationsPending, refreshImportLocations } from './locations.js';
import { newImagesIncludedFileCount } from './new-images.js';
import { clearImportPreviewGrid } from './preview-grid.js';
import { importPreviewSignatureChanged, scheduleImportPreview } from './preview.js';
import { importCheckedCount, importCopyCount, importEligibleCount, updateImportSelectionUI } from './selection.js';
import { preferredScrollBehavior, rsyncInstallHint } from './shared.js';
import { state } from './state.js';

/** @param {string} name */
function normalizedImportTag(name) {
  return String(name || '').trim().replace(/\s+/g, ' ');
}

function renderImportTags() {
  const list = /** @type {HTMLElement} */ (document.getElementById('importTagList'));
  list.innerHTML = '';
  state.importTags.forEach((name, index) => {
    const chip = document.createElement('span');
    chip.className = 'import-tag-chip';
    const label = document.createElement('span');
    label.textContent = name;
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.setAttribute('aria-label', 'Remove tag ' + name);
    remove.textContent = '×';
    remove.addEventListener('click', () => {
      state.importTags.splice(index, 1);
      renderImportTags();
    });
    chip.append(label, remove);
    list.appendChild(chip);
  });
}

/** @param {string} name */
function addImportTag(name) {
  const clean = normalizedImportTag(name);
  if (!clean) return false;
  if (!state.importTags.some(tag => tag.toLocaleLowerCase() === clean.toLocaleLowerCase())) {
    state.importTags.push(clean);
    renderImportTags();
  }
  return true;
}

export function addImportTagFromInput() {
  const input = /** @type {HTMLInputElement} */ (document.getElementById('importTagInput'));
  if (addImportTag(input.value)) input.value = '';
}

/** @param {KeyboardEvent} event */
export function handleImportTagKeydown(event) {
  if (event.key !== 'Enter' && event.key !== ',') return;
  event.preventDefault();
  addImportTagFromInput();
}

export function selectedImportMode() {
  const checked = /** @type {HTMLInputElement | null} */ (document.querySelector('input[name="importMode"]:checked'));
  return checked ? checked.value : 'in_place';
}

// SINGLE DEFINITION of "per-file selection applies here". Read by the
// renderer (which draws the boxes), updateImportSelectionUI() (which shows
// the select-all row and the explanatory note) and updateStartGate() (which
// counts the selection into the button label). Three copies of this
// expression would be three chances for the boxes and the readouts about
// them to disagree.
//
// Copy mode only. The in-place path runs through do_scan(restrict_files=…),
// which vireo/scanner/ honours only alongside restrict_dirs, and filling
// restrict_dirs would change which directories get registered as workspace
// roots — a core scanner change, deliberately deferred. The snapshot
// (new-images) flow is a third state: it imports exactly one frozen list.
export function importSelectionEnabled() {
  return state.newImagesSnapshotId === null && selectedImportMode() === 'copy';
}

// Why the boxes aren't there. An unexplained absence is the same class of
// failure as an unexplained disabled control: the user cannot tell whether
// selection is missing, broken, or hidden behind a setting they haven't
// found. Both strings therefore carry two halves — where selection DOES
// live, and what this mode will do instead — and both halves are pinned by
// tests.
//
// "Copy to archive" is the radio's own label, quoted exactly: a user
// scanning the screen for the words the note used cannot find "when copying
// files". Plural "source folders" because Add in place walks every source
// added, recursively when Include subfolders is on.
//
// The two strings must stay distinct. In snapshot mode both mode radios are
// DISABLED, so naming Copy to archive would point at a control the user
// cannot reach, and that import adds exactly the captured list rather than
// everything the source folders hold.
export function selectionUnavailableText() {
  if (state.newImagesSnapshotId !== null) {
    return 'File selection is not available for this import. It adds exactly'
      + ' the captured list of newly detected images, leaving the originals'
      + ' where they are. Use × on a source folder to leave that folder out.';
  }
  return 'File selection is available in Copy to archive mode. Add in place'
    + ' catalogs every file it finds in your source folders.';
}

export function updateImportMode() {
  if (state.newImagesSnapshotId !== null) {
    /** @type {HTMLInputElement} */ (document.getElementById('modeInPlace')).checked = true;
  }
  state.activeImportMode = selectedImportMode();
  const copyMode = state.activeImportMode === 'copy';
  /** @type {HTMLElement} */ (document.getElementById('destCard')).style.display = copyMode ? '' : 'none';
  /** @type {HTMLElement} */ (document.getElementById('fileTypesWrap')).style.display = copyMode ? '' : 'none';
  /** @type {HTMLButtonElement} */ (document.getElementById('btnPreview')).textContent =
    copyMode ? 'Check for duplicates' : 'Preview import';
  /** @type {HTMLElement} */ (document.getElementById('previewSummary')).textContent = '';
  hideDestStructure();
  clearImportPreviewGrid();
  // A mode switch throws the rendered preview away, so the lifecycle has to
  // hear about it. Staleness alone can't: copy -> in place -> copy inside the
  // 350ms re-preview debounce restores the EXACT signature the completed
  // preview captured, so the check reports "current" over a grid that no
  // longer exists — live Start, invisible grid, and a select-all still
  // reading "3 of 3 selected", all at once.
  //
  // Here and not in clearImportPreviewGrid(): the zero-file branch of
  // previewImport() calls that AFTER capturing the signature, so resetting
  // there would push a completed empty preview back into "no preview run"
  // and re-enable Start over it.
  state.importPreviewCapturedSignature = null;
  state.importPreviewedPaths = [];
  updateImportSelectionUI();
  showError('');
  updateFileTypeControls();
  updateWorkspaceMode();
  onImportDestModeChange();
  scheduleImportPreview();
  updateAfterMoveUI();
  updateStartGate();
}

export function selectedFileTypes() {
  const preset = /** @type {HTMLSelectElement} */ (document.getElementById('fileTypePreset')).value;
  if (preset !== 'custom') return preset;
  return Array.from(/** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('.file-ext:checked')))
    .map(el => el.value);
}

export function updateFileTypeControls() {
  const preset = /** @type {HTMLSelectElement} */ (document.getElementById('fileTypePreset'));
  const custom = /** @type {HTMLElement} */ (document.getElementById('customFileTypes'));
  if (!preset || !custom) return;
  custom.style.display = preset.value === 'custom' ? '' : 'none';
}

export function updateWorkspaceMode() {
  const newMode = !!/** @type {HTMLInputElement} */ (document.getElementById('workspaceNew'))?.checked;
  const row = /** @type {HTMLElement} */ (document.getElementById('newWorkspaceRow'));
  if (row) row.style.display = newMode ? '' : 'none';
  // Flipping between "current workspace" and "new workspace" changes
  // which default (workspace-scoped vs global) the server will resolve
  // after_import against, so the After Import display must resync.
  updateAdvancedImportOptions();
  // ...and the resync can change whether a process chains at all, which
  // gates the "Then move to NAS" row.
  updateAfterMoveUI();
  updateStartGate();
}

export function importFormProblem() {
  if (!state.sources.length && state.newImagesSnapshotId === null) {
    return {
      message: 'Add at least one source folder.',
      target: /** @type {HTMLElement} */ (document.getElementById('sourceCard')),
    };
  }
  if (state.newImagesSnapshotId !== null && state.newImagesFileCount > 0
      && newImagesIncludedFileCount() === 0) {
    return {
      message: 'Every folder is left out. Include at least one to import.',
      target: /** @type {HTMLElement} */ (document.getElementById('sourceCard')),
    };
  }
  const allowMissingExiftool =
    !!/** @type {HTMLInputElement} */ (document.getElementById('chkAllowMissingExiftool'))?.checked;
  if (
    state.importExiftoolRequired && state.importExiftoolReady === false
    && !allowMissingExiftool
  ) {
    return {
      message: 'Repair ExifTool before importing, or use Advanced → Import without metadata.',
      target: /** @type {HTMLElement} */ (document.getElementById('exiftoolCard')),
    };
  }
  if (/** @type {HTMLInputElement} */ (document.getElementById('workspaceNew'))?.checked) {
    const name =
      (/** @type {HTMLInputElement} */ (document.getElementById('newWorkspaceName'))?.value || '').trim();
    if (!name) {
      return {
        message: 'Enter a name for the new workspace.',
        target: /** @type {HTMLInputElement} */ (document.getElementById('newWorkspaceName')),
      };
    }
  }
  const locationProblem = importLocationChoicesProblem();
  if (locationProblem) {
    return {
      message: locationProblem,
      target: /** @type {HTMLElement} */ (document.getElementById('importLocationPanel')),
    };
  }
  const copyMode =
    state.newImagesSnapshotId === null && selectedImportMode() === 'copy';
  if (!copyMode) return null;
  const fileTypes = selectedFileTypes();
  if (Array.isArray(fileTypes) && !fileTypes.length) {
    return {
      message: 'Choose at least one file extension.',
      target: /** @type {HTMLSelectElement} */ (document.getElementById('fileTypePreset')),
    };
  }
  const remoteId = importRemoteTargetId();
  if (remoteId) {
    const target = importRemoteTarget();
    const subResult = normalizeRemoteSubpath(
      /** @type {HTMLInputElement} */ (document.getElementById('remoteSubpath')).value);
    if (!target) {
      return {
        message: 'Choose a configured NAS target.',
        target: /** @type {HTMLSelectElement} */ (document.getElementById('destMode')),
      };
    }
    if (!state.importRsyncAvailable) {
      return {
        message: 'Direct NAS transfer needs GNU rsync. ' + rsyncInstallHint(),
        target: /** @type {HTMLSelectElement} */ (document.getElementById('destMode')),
      };
    }
    if (!target.mount_path || !importIsAbsolutePath(target.mount_path)) {
      return {
        message: 'This NAS target needs an absolute mounted path in Settings before Vireo can catalog imported files.',
        target: /** @type {HTMLSelectElement} */ (document.getElementById('destMode')),
      };
    }
    if (subResult.error || !subResult.value) {
      return {
        message: subResult.error
          ? subResult.error + ' Enter a folder such as Raw Files/USA.'
          : 'Enter the folder inside ' + target.remote_path +
            ', for example Raw Files/USA.',
        target: /** @type {HTMLInputElement} */ (document.getElementById('remoteSubpath')),
      };
    }
  } else {
    const destination =
      (/** @type {HTMLInputElement} */ (document.getElementById('destInput')).value || '').trim();
    if (!destination) {
      return {
        message: 'Choose a destination folder.',
        target: /** @type {HTMLInputElement} */ (document.getElementById('destInput')),
      };
    }
  }
  return null;
}

/** @param {string} msg @param {HTMLElement | null | undefined} [target] */
export function showError(msg, target) {
  const el = /** @type {HTMLElement} */ (document.getElementById('importError'));
  el.textContent = msg;
  el.style.display = msg ? 'block' : 'none';
  if (msg && target) {
    const focusTarget = target;
    target.scrollIntoView({ behavior: preferredScrollBehavior(), block: 'center' });
    if (focusTarget) focusTarget.focus({ preventScroll: true });
  }
}

// SINGLE OWNER of #btnStart.disabled and its label. Every other site that
// touches the button must call this instead of assigning directly, or the
// two will race — finishJob() re-enabling the button after an import would
// otherwise undo a gate that wants it disabled.
//
// Preview state is FOUR-valued and the values must not collapse:
//   no preview run ....... enabled; the import sends no include_paths and
//                          copies everything, which is what the screen says.
//   preview current ...... enabled.
//   preview stale ........ disabled; the controls moved on and the grid no
//                          longer describes what would be copied.
//   preview in flight .... disabled; the grid is cleared before the disk
//                          walk starts, and on a 5,000-file card that walk
//                          is long enough to click through.
export function updateStartGate() {
  const btn = /** @type {HTMLButtonElement} */ (document.getElementById('btnStart'));
  if (!btn) return;
  // Every change that can move the gate can move the location suggestions.
  refreshImportLocations();
  // Same predicate as the boxes themselves — see importSelectionEnabled().
  // The label counts the selection, so it must not outlive the controls
  // that produce one: "Start import (3 files)" in in-place mode would be a
  // promise the request never makes, since the scan catalogues whatever is
  // on disk when it runs rather than the three cards on screen.
  const copyMode = importSelectionEnabled();
  let reason = null;
  if (state.activeJobId !== null || state.importStartPending) reason = 'Importing…';
  else if (copyMode && state.importPreviewInFlight) reason = 'Previewing…';
  else if (copyMode && state.importPreviewCapturedSignature !== null
           && importPreviewSignatureChanged(state.importPreviewCapturedSignature)) {
    reason = 'Preview again before importing';
  } else if (copyMode && state.importDupStreamPending) reason = 'Checking duplicates…';
  else if (copyMode && state.importPreviewFailed) {
    // The failed run already cleared the grid, so the screen shows nothing
    // while the signature still matches — "not stale, nothing eligible"
    // would read as safe and re-enable Start over an empty preview.
    reason = 'Preview again before importing';
  } else if (copyMode && state.importPreviewCapturedSignature !== null
             && state.importPreviewedPaths.length === 0) {
    // A completed preview that found nothing is NOT "no preview run". Leaving
    // Start live here would import whatever lands on the card later, unseen.
    reason = 'No files to import';
  } else if (copyMode && importEligibleCount() > 0
             && importCheckedCount() === 0) {
    // The `importEligibleCount() > 0` qualifier is load-bearing: an
    // already-archived card renders zero checked through no choice of the
    // user's, and blocking Start there would remove the only way to get the
    // safe-to-format verdict on it.
    reason = 'No files selected';
  } else if (importLocationsPending()) reason = 'Reading GPS for locations…';
  // Form validity, from importFormProblem(). This function is the button's
  // single owner of btn.disabled (there is no separate
  // updateStartAvailability()) — two writers would leave it reading
  // whichever ran last. It answers two different questions, and either can
  // hold the button shut: "is the FORM complete" (no destination, no file
  // types, unrepaired ExifTool, an unusable NAS target) and "does the
  // PREVIEW still describe what would be copied".
  //
  // The two report through different channels on purpose: a lifecycle
  // `reason` replaces the LABEL, because it describes something the page is
  // doing and the user only has to wait; a form `problem` names a field the
  // user must go fix, and belongs in the tooltip next to the inline error
  // already rendered beside that field. A form problem must not
  // overwrite "Importing…".
  const problem = importFormProblem();
  btn.disabled = reason !== null || state.newImagesStartBlocked || !!problem;
  btn.title = problem ? problem.message : '';
  btn.setAttribute('aria-disabled', btn.disabled ? 'true' : 'false');
  const checked = importCheckedCount();
  btn.textContent = reason
    || (copyMode && state.importPreviewCapturedSignature !== null
        ? 'Start import (' + checked.toLocaleString() + ' file'
          + (checked === 1 ? '' : 's') + ')'
        : 'Start import');
  const summary = /** @type {HTMLElement} */ (document.getElementById('importActionSummary'));
  if (summary) {
    // Use the same current selection and lifecycle gate as the action.
    // A stale or unfinished preview must not promise a copy count.
    summary.textContent = reason
      || (problem ? problem.message
          : copyMode && state.importPreviewCapturedSignature !== null
          ? checked.toLocaleString() + ' file' + (checked === 1 ? '' : 's')
            + ' selected · ' + importCopyCount().toLocaleString() + ' to copy'
          : copyMode ? 'All matching files will be copied'
              : 'Originals will stay in place');
  }
}
