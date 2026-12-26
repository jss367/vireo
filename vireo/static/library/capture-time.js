// Keep the reviewed settings and server token together. Any input change,
// including the backup checkbox, invalidates an in-flight preview.
import {button, dialog, el, entry, failure, modal, node, select} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */

/** @param {Data} preview */
function examples(preview) {
  const table = node('table');
  const row = table.createTHead().insertRow();
  for (const label of ['File','Current','After']) row.append(node('th',label));
  const body = table.createTBody();
  for (const sample of preview.samples) {
    const line = body.insertRow();
    line.insertCell().textContent = sample.filename;
    for (const field of ['before','after']) {
      line.insertCell().textContent = [sample[field + '_time'] || 'No capture time',sample[field + '_offset']].filter(Boolean).join(' ');
    }
  }
  return table;
}

/** @param {string} name @param {HTMLElement} field */
function label(name, field) {
  const row = node('label',name);
  row.append(field);
  return row;
}

/** @param {number[]} ids @param {AbortSignal} signal @param {()=>Promise<void>} verify
 * @param {(id:string)=>void} started */
export function captureTime(ids,signal,verify,started) {
  const fields = node('fieldset','','lv-time');
  const mode = select('Correction',[
    ['preserve_instant','Change time zone and keep the same moment'],
    ['set_offset','Set time zone and optionally shift the clock'],
    ['manual','Shift the clock only'],
  ]);
  const offset = entry('UTC offset');
  offset.placeholder = 'e.g. −03:00';
  const shift = entry('Shift in minutes','0');
  shift.type = 'number';
  const backup = node('input');
  backup.type = 'checkbox';
  backup.checked = false;
  const zone = label('UTC offset',offset);
  const minutes = label('Shift in minutes',shift);
  const keep = node('label');
  keep.append(backup,' Keep backups after verification');
  const sample = node('div');
  const preview = button('Preview changes',review);
  let version = 0;
  function invalidate() {
    version++;
    preview.disabled = false;
    zone.hidden = mode.value === 'manual';
    minutes.hidden = mode.value === 'preserve_instant';
    sample.replaceChildren();
    el('dialogError').replaceChildren();
  }
  async function review() {
    invalidate();
    const current = version;
    const delta = minutes.hidden ? 0 : shift.valueAsNumber;
    if (!Number.isSafeInteger(delta) || (zone.hidden && !delta)) throw new Error('Enter a whole number of minutes to shift.');
    const target = zone.hidden ? null : offset.value.trim().replace('−','-');
    if (!zone.hidden && !target) throw new Error('Enter a UTC offset, such as -03:00.');
    const body = {photo_ids:ids,mode:mode.value,target_offset:target,shift_minutes:delta,keep_backups:backup.checked};
    preview.disabled = true;
    try {
      const data = await request('capture-time/preview',body,signal);
      if (current !== version || signal.aborted) return;
      if (data.count !== ids.length || !data.expected_state || !data.samples?.length) throw new Error('Could not verify these capture times.');
      const apply = button('Apply to ' + ids.length + (ids.length === 1 ? ' photo' : ' photos'),async () => {
        if (current !== version || signal.aborted || fields.disabled) return;
        fields.disabled = apply.disabled = true;
        try {
          await verify();
          if (current !== version || signal.aborted || !dialog.open) return;
          const job = await request('jobs/capture-time',{...body,expected_state:data.expected_state});
          if (!signal.aborted) dialog.close();
          started(job.job_id);
        } finally {
          fields.disabled = false;
          invalidate();
        }
      },'lv-primary');
      sample.append(node('p',data.shifts_vary ? 'Sample changes · clock shifts vary by photo' : 'Sample changes'),
        examples(data),node('p',backup.checked ? 'Vireo updates the original files, verifies the images and times, and keeps the backups.' :
          'Vireo updates the originals and deletes the temporary backups only after the entire batch passes verification.'),apply);
    } catch (error) {
      if (current === version && !signal.aborted) failure(error);
    } finally { if (current === version) preview.disabled = false; }
  }
  fields.append(label('Correction',mode),zone,minutes,keep,preview);
  fields.addEventListener('input',invalidate);
  invalidate();
  modal.append(fields,sample);
}
