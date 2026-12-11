// Match a local track within the location review's current photo source.
// bindGpxDialog() binds the dialog's controls; its state is private to it.

import { hasPartialAssignmentProgress } from './assignment.js';
import { refreshLocationReview } from './initialize.js';
import { safeFetch } from './shared.js';
import { state } from './state.js';

export function bindGpxDialog() {
  const dialog = /** @type {HTMLDialogElement} */ (document.getElementById('gpxDialog'));
  /** @param {string} id */
  const input = id => /** @type {HTMLInputElement} */ (document.getElementById(id));
  const file = input('gpxFile'), offset = input('gpxOffset'), gap = input('gpxGap');
  const controls = /** @type {HTMLFieldSetElement} */ (document.getElementById('gpxControls'));
  const apply = /** @type {HTMLButtonElement} */ (document.getElementById('gpxApply'));
  const list = /** @type {HTMLElement} */ (document.getElementById('gpxMatches'));
  const status = /** @type {HTMLElement} */ (document.getElementById('gpxStatus'));
  /** @type {{track:string, fallback_offset:string, max_gap_seconds:number, token:string} & LocationSource | null} */
  let reviewed = null;
  function reset() {
    reviewed = null;
    list.replaceChildren();
    status.textContent = '';
    apply.disabled = true;
  }
  document.getElementById('gpxOpen')?.addEventListener('click', () => {
    if (state.isAssigning || hasPartialAssignmentProgress()) return;
    reset();
    const source = document.getElementById('gpxSource');
    const picker = /** @type {HTMLSelectElement} */ (document.getElementById('locationReviewCollection'));
    if (source) source.textContent = 'Photos missing catalog GPS in ' +
      (state.source && picker.value ? picker.selectedOptions[0]?.textContent : 'all available photos') + '.';
    dialog.showModal();
  });
  controls.addEventListener('input', reset);
  dialog.addEventListener('cancel', e => { if (controls.disabled) e.preventDefault(); });
  document.getElementById('gpxClose')?.addEventListener('click', () => {
    if (!controls.disabled) dialog.close();
  });
  list.addEventListener('change', () => { apply.disabled = !reviewed || !list.querySelector(':checked'); });

  /** @param {boolean} save */
  async function run(save) {
    const trackFile = file.files?.[0];
    if (!trackFile || trackFile.size > 8 * 1024 * 1024) {
      status.textContent = 'Choose a GPX file up to 8 MiB.';
      return;
    }
    if (!gap.reportValidity() || controls.disabled) return;
    controls.disabled = true;
    apply.disabled = true;
    try {
      if (save && reviewed) {
        const selected = Array.from(list.querySelectorAll('input:checked'),
          item => Number(/** @type {HTMLInputElement} */ (item).value));
        const result = /** @type {{applied:number}} */ (await post('apply', {...reviewed, selected}));
        reset();
        status.textContent = 'Saved coordinates for ' + result.applied + ' photos. To remove them, open Audit → GPS.';
        if (state.source) await refreshLocationReview();
      } else {
        reset();
        status.textContent = 'Matching capture times…';
        const body = {...(state.source || {scope:'all'}), track:await trackFile.text(),
          fallback_offset:offset.value.trim(), max_gap_seconds:gap.valueAsNumber};
        const result = /** @type {{token:string, matches:{id:number,filename:string,captured:string,latitude:number,longitude:number,method:string}[], skipped:Record<string,number>}} */ (await post('preview', body));
        const entries = document.createDocumentFragment();
        for (const match of result.matches) {
          const label = document.createElement('label');
          const check = document.createElement('input');
          check.type = 'checkbox';
          check.checked = true;
          check.value = String(match.id);
          label.append(check, ' ' + match.filename + ' · ' + match.captured + ' · ' +
            match.latitude.toFixed(6) + ', ' + match.longitude.toFixed(6) + ' (' + match.method + ')');
          entries.append(label);
        }
        list.replaceChildren(entries);
        reviewed = {...body, token:result.token};
        status.textContent = [result.matches.length + ' matched',
          ...Object.entries(result.skipped).map(([why, count]) => why + ' (' + count + ')')].join(' · ');
        apply.disabled = !result.matches.length;
      }
    } catch (error) {
      reset();
      status.textContent = error instanceof Error ? error.message : 'Could not process the track.';
    } finally {
      controls.disabled = false;
    }
  }
  /** @param {string} action @param {object} body */
  function post(action, body) {
    return safeFetch('/api/location-review/gpx/' + action, {method:'POST',
      headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)}, {toast:false});
  }
  document.getElementById('gpxPreview')?.addEventListener('click', () => run(false));
  apply.addEventListener('click', () => run(true));
}
