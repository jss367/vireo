// The server rechecks the reviewed track, place assignments and scope on save.
import { hasPartialAssignmentProgress } from './assignment.js';
import { formatNumber } from './format.js';
import { bindGpxClock, previewSummary } from './gpx-clock.js';
import { bindGpxMatches } from './gpx-matches.js';
import { refreshLocationReview } from './initialize.js';
import { safeFetch, showToast } from './shared.js';
import { state } from './state.js';

/** @param {string} action @param {object} body */
function post(action, body) {
  return safeFetch('/api/location-review/gpx/' + action, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
  }, {toast: false});
}

export function bindGpxDialog() {
  const dialog = /** @type {HTMLDialogElement} */ (document.getElementById('gpxDialog'));
  /** @param {string} id */
  const input = id => /** @type {HTMLInputElement} */ (document.getElementById(id));
  const file = input('gpxFile'), offset = input('gpxOffset'), gap = input('gpxGap');
  const controls = /** @type {HTMLFieldSetElement} */ (document.getElementById('gpxControls'));
  const review = /** @type {HTMLFieldSetElement} */ (document.getElementById('gpxReview'));
  const apply = /** @type {HTMLButtonElement} */ (document.getElementById('gpxApply'));
  const status = /** @type {HTMLElement} */ (document.getElementById('gpxStatus'));
  const matches = bindGpxMatches(apply);
  const clock = bindGpxClock(reset);
  /** @type {{track:string, fallback_offset:string, max_gap_seconds:number, include_assigned:boolean, include_camera_gps:boolean, clock_shift_seconds:number, token:string} & LocationSource | null} */
  let reviewed = null;

  function reset() {
    reviewed = null;
    matches.clear();
    review.hidden = true;
    status.textContent = '';
    apply.disabled = true;
  }

  document.getElementById('gpxOpen')?.addEventListener('click', () => {
    if (state.isAssigning || hasPartialAssignmentProgress()) return;
    const params = new URLSearchParams(window.location.search);
    if (!state.source && (params.has('source') || params.has('collection_id'))) {
      showToast('Choose a collection or All available photos to match a track.', 'error');
      return;
    }
    reset();
    const source = /** @type {HTMLElement} */ (document.getElementById('gpxSource'));
    const picker = /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewCollection'));
    const collection = picker.value === String(state.source?.collection_id) && picker.selectedOptions[0]?.textContent;
    const scope = state.source?.photo_ids ? formatNumber(state.source.photo_ids.length) + ' selected photos'
      : state.source?.collection_id != null ? collection || 'Selected collection'
      : 'All available photos';
    source.textContent = scope + ' · Skips photos already placed by a track, a map pin or an Audit correction.';
    dialog.showModal();
  });
  controls.addEventListener('input', reset);
  dialog.addEventListener('cancel', event => { if (controls.disabled) event.preventDefault(); });
  dialog.addEventListener('close', () => { reset(); clock.close(); });
  document.getElementById('gpxClose')?.addEventListener('click', () => {
    if (!controls.disabled) dialog.close();
  });

  /** @param {boolean} save */
  async function run(save) {
    if (controls.disabled || (save && !reviewed)) return;
    const trackFile = file.files?.[0];
    if (!trackFile || trackFile.size > 8 * 1024 * 1024) {
      status.textContent = 'Choose a GPX file up to 8 MiB.';
      return;
    }
    if (!gap.reportValidity()) return;
    const shift = clock.correction();
    if (shift === null) return;
    controls.disabled = review.disabled = apply.disabled = true;
    try {
      if (save && reviewed) {
        const selected = Array.from(matches.selected);
        const result = /** @type {{applied:number}} */ (await post('apply', {...reviewed, selected}));
        reset();
        status.textContent = 'Saved coordinates for ' + formatNumber(result.applied) +
          (result.applied === 1 ? ' photo.' : ' photos.') + ' To remove them, open Audit → Check GPS jumps.';
        if (state.source) await refreshLocationReview();
      } else {
        reset();
        status.textContent = 'Matching capture times…';
        const body = {...(state.source || {scope:'all'}), track:await trackFile.text(), clock_shift_seconds:shift,
          fallback_offset:offset.value.trim(), max_gap_seconds:gap.valueAsNumber, include_assigned:true, include_camera_gps:true};
        const result = /** @type {GpxPreview} */ (await post('preview', body));
        status.textContent = previewSummary(result);
        if (!result.matches.length) return;
        clock.collapse();
        reviewed = {...body, token:result.token};
        review.hidden = false;
        matches.show(result);
      }
    } catch (error) {
      reset();
      status.textContent = error instanceof Error ? error.message : 'Could not process the track.';
    } finally {
      controls.disabled = review.disabled = false;
    }
  }
  document.getElementById('gpxPreview')?.addEventListener('click', () => run(false));
  apply.addEventListener('click', () => run(true));
}
