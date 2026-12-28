// An import too large for this computer's free space, which the server runs as
// parts: the question before it starts, its result, and importing the rest.
// ES module.

import { watchJob } from './jobs.js';
import { updateDestinationModeHint } from './destinations.js';
import { updateStartGate } from './form.js';
import { confirmInPage, jobLink } from './shared.js';
import { state } from './state.js';

/**
 * What the storage check says about splitting, or '' when the photos fit.
 * Reads the same whether or not the keep-local box is on, because the box can
 * change after the check.
 * @param {ImportParts | null | undefined} parts
 */
export function partsStorageNote(parts) {
  if (!parts) return '';
  return ' ' + parts.summary + (parts.count
    ? ' If “Keep photos local” is on, Vireo asks before turning it off.' : '');
}

/**
 * Offer to import in parts when the photos do not fit and the user asked to
 * keep them local. Turns the keep-local box off when they agree.
 * @param {ImportParts} parts @returns {Promise<boolean>}
 */
export async function agreeToParts(parts) {
  const agreed = await confirmInPage({
    title: 'Import in parts?',
    message: parts.summary + '\n\nThe photos cannot stay on this computer for review first, so this turns off '
      + '“Keep photos local until I choose Send to NAS”. You can still review them on the NAS.',
    confirmLabel: 'Import in parts',
  });
  if (!agreed) return false;
  /** @type {HTMLInputElement} */ (document.getElementById('chkDeferNasTransfer')).checked = false;
  updateDestinationModeHint();
  return true;
}

/** @param {HTMLElement} list @param {string[]} lines */
function fillList(list, lines) {
  list.replaceChildren(...lines.map((line) => {
    const item = document.createElement('li');
    item.textContent = line;
    return item;
  }));
  list.hidden = !lines.length;
}

/** Each part's outcome, what stopped the import, and the photos left. @param {ImportResult} res */
export function renderPartsResult(res) {
  const box = /** @type {HTMLElement} */ (document.getElementById('importPartsResult'));
  box.hidden = !res.parts;
  if (!res.parts) return;
  const sidecarLines = new Set(res.sidecar_failures || []);
  fillList(/** @type {HTMLElement} */ (document.getElementById('importPartsErrors')),
    (res.errors || []).filter((line) => !sidecarLines.has(line)));
  fillList(/** @type {HTMLElement} */ (document.getElementById('importPartsList')),
    res.parts.map((part) => 'Part ' + part.number + ' · ' + part.photos.toLocaleString()
      + (part.photos === 1 ? ' photo' : ' photos') + ' · ' + part.outcome));
  const left = res.photos_remaining || 0;
  /** @type {HTMLElement} */ (document.getElementById('continuePartsRow')).style.display = left ? '' : 'none';
  const button = /** @type {HTMLButtonElement} */ (document.getElementById('btnContinueParts'));
  button.disabled = false;
  button.textContent = 'Import the remaining ' + left.toLocaleString() + (left === 1 ? ' photo' : ' photos');
  /** @type {HTMLElement} */ (document.getElementById('continuePartsHint')).textContent =
    'Uses the same source, destination and settings.';
}

export async function continuePartsImport() {
  const job = state.lastFinishedImportJob;
  if (!job || state.importStartPending || state.activeJobId) return;
  const button = /** @type {HTMLButtonElement} */ (document.getElementById('btnContinueParts'));
  const hint = /** @type {HTMLElement} */ (document.getElementById('continuePartsHint'));
  button.disabled = true;
  hint.textContent = 'Starting…';
  state.importStartPending = true;
  updateStartGate();
  const started = Date.now();
  let refused = false;
  try {
    const response = await fetch('/api/jobs/import-parts/' + encodeURIComponent(job.id) + '/continue', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}',
    });
    refused = !response.ok && response.status < 500 && response.status !== 408;
    /** @type {{job_id?: string; continuation_job_id?: string; error?: string}} */ const data = await response.json();
    if (response.status === 409 && data.continuation_job_id) {
      jobLink('importJobLink', 'import-parts', data.continuation_job_id);
      hint.textContent = 'This import already continued. Open the later run in Jobs.';
      return;
    }
    if (!response.ok) throw new Error(data.error || 'The import could not continue.');
    if (!data.job_id) throw new Error('Missing job id.');
    state.activeJobId = data.job_id;
    /** @type {HTMLElement} */ (document.getElementById('progressCard')).style.display = '';
    /** @type {HTMLElement} */ (document.getElementById('resultCard')).style.display = 'none';
    watchJob(data.job_id);
  } catch (error) {
    button.disabled = false;
    if (!refused) jobLink('importJobLink', 'import-parts', null, started);
    hint.textContent = (refused ? '' : 'Import status unknown. Check Jobs before trying again. ')
      + (error instanceof Error ? error.message : String(error));
  } finally {
    state.importStartPending = false;
    updateStartGate();
  }
}
