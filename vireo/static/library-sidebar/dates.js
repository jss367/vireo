import {node} from './controls.js';

/** @typedef {{id: string|number|number[], op: string}} Choice */
const days = new Intl.DateTimeFormat('en-US', {dateStyle:'medium', timeZone:'UTC'});
const months = new Intl.DateTimeFormat('en-US', {month:'long', year:'numeric', timeZone:'UTC'});

/** @param {Choice} choice */
export function dateLabel(choice) {
  const id = String(choice.id);
  if (choice.op === 'range') {
    const [from = '', through = ''] = id.split('/');
    if (!from) return 'Through ' + days.format(new Date(through));
    if (!through) return 'From ' + days.format(new Date(from));
    return days.formatRange(new Date(from), new Date(through));
  }
  if (id === 'none') return 'Unknown date';
  if (id.length === 7) return months.format(new Date(id));
  return id.length === 10 ? days.format(new Date(id)) : id;
}

/** A trip row's id holds its first and last day. Returns '' for any other id.
 * @param {string} id */
export function tripLabel(id) {
  try {
    const [first,last] = JSON.parse(id);
    const span = days.formatRange(new Date(first), new Date(last));
    // Within one month the days read as one figure: Nov 2–3, 2025.
    return first.slice(0,7) === last.slice(0,7) ? span.replace(/\s–\s/,'–') : span;
  } catch {
    return '';
  }
}

/** @param {Choice|undefined} choice */
function bounds(choice) {
  if (!choice || choice.id === 'none') return ['', ''];
  const id = String(choice.id);
  if (choice.op === 'range') return id.split('/');
  if (id.length === 4) return [id + '-01-01', id + '-12-31'];
  if (id.length === 7) {
    const last = new Date(id);
    last.setUTCMonth(last.getUTCMonth() + 1, 0);
    return [id + '-01', last.toISOString().slice(0,10)];
  }
  return [id, id];
}

/** @param {HTMLElement} host @param {(axis:string,choice:Choice,label:string)=>void} choose */
export function dateRange(host, choose) {
  const range = node('details', '', 'lv-range');
  const toggle = node('summary', 'Custom range');
  const form = node('form');
  /** @param {string} name */
  function field(name) {
    const label = node('label', name);
    const input = node('input');
    input.type = 'date';
    input.max = '9999-12-31';
    label.append(input);
    form.append(label);
    return input;
  }
  const from = field('From');
  const through = field('Through');
  const apply = node('button', 'Apply range', 'lv-primary');
  form.append(apply);
  range.append(toggle, form);
  host.append(range);
  function validate() {
    apply.disabled = !from.value && !through.value;
    through.setCustomValidity(from.value && through.value && from.value > through.value
      ? 'Choose an end date on or after the start date.' : '');
  }
  form.addEventListener('input',validate);
  form.addEventListener('submit',event=>{
    event.preventDefault();
    if (apply.disabled) return;
    const choice = {op:'range', id:from.value + '/' + through.value};
    range.open = false;
    toggle.focus();
    choose('dates',choice,dateLabel(choice));
  });
  /** @type {Choice|undefined} */ let selected;
  function reset() {
    const [start,end] = bounds(selected);
    from.value = start || '';
    through.value = end || '';
    validate();
  }
  range.addEventListener('toggle', () => { if (!range.open) reset(); });
  /** @param {Choice|undefined} choice */
  return choice => {
    selected = choice;
    reset();
  };
}
