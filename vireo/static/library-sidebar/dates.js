import {node} from './controls.js';

/** @typedef {{id: string|number|number[], op: string}} Choice */
const days = new Intl.DateTimeFormat('en-US', {dateStyle:'medium', timeZone:'UTC'});
const months = new Intl.DateTimeFormat('en-US', {month:'long', year:'numeric', timeZone:'UTC'});
const list = new Intl.ListFormat('en-US', {type:'conjunction'});

/** The full set of years in the response, including years the tree folds into a single month or day.
 * @param {Record<string, any>[]} rows @param {string} source */
export function dateSpan(rows,source) {
  const years = rows.map(row => row.id).filter(id => /^\d{4}$/.test(id)).sort();
  if (!years.length) return '';
  return source + ' · ' + (years.length === 1 ? years[0] : years[0] + '–' + years.at(-1));
}

export function auditLegend() {
  const legend = node('small','Audit','lv-audit-key');
  legend.title = 'Coverage counts photos with current rules and evidence, including checks with findings. ' +
    'Open Audit to see what needs checking.';
  for (const [state,label] of Object.entries({full:'Current',partial:'Partial',due:'Needs checks',none:'No record'})) {
    const item = node('span',label);
    item.dataset.audit = state;
    legend.append(item);
  }
  return legend;
}

/** @param {HTMLElement} button @param {string} label @param {number} total
 * @param {{audited:number, last_audit:string|null}} coverage */
export function markAudit(button,label,total,{audited,last_audit}) {
  const state = audited === total ? 'full' : audited ? 'partial' : last_audit ? 'due' : 'none';
  button.dataset.audit = state;
  const status = state === 'full' ? 'Fully audited' : state === 'partial' ? 'Partially audited' :
    state === 'due' ? 'Checks outstanding' : 'No audit recorded';
  const count = total.toLocaleString();
  const parts = [label, count + (total === 1 ? ' photo' : ' photos'), status];
  if (last_audit) {
    parts.push(audited.toLocaleString() + ' of ' + count + ' up to date', 'Last check ' + days.format(new Date(last_audit)));
  }
  button.title = parts.join(' · ');
  button.setAttribute('aria-label',button.title);
}

/** @param {Choice} choice */
export function dateLabel(choice) {
  const id = String(choice.id);
  if (choice.op === 'days') {
    const chosen = id.split(',');
    if (chosen.length <= 3) return list.format(chosen.map(day => days.format(new Date(day))));
    const [first = '', last = ''] = [chosen[0], chosen[chosen.length-1]];
    return chosen.length + ' days in ' + days.formatRange(new Date(first), new Date(last));
  }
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
  if (choice.op === 'days') {
    const chosen = id.split(',');
    return [chosen[0] || '', chosen[chosen.length-1] || ''];
  }
  if (id.length === 4) return [id + '-01-01', id + '-12-31'];
  if (id.length === 7) {
    const last = new Date(id);
    last.setUTCMonth(last.getUTCMonth() + 1, 0);
    return [id + '-01', last.toISOString().slice(0,10)];
  }
  return [id, id];
}

/** The days a choice covers, out of the days the list shows.
 * @param {Choice|undefined} choice @param {string[]} shown */
function chosenDays(choice, shown) {
  if (!choice || choice.id === 'none') return [];
  if (choice.op === 'days') return String(choice.id).split(',');
  const [from,through] = bounds(choice);
  return shown.filter(day => (!from || day >= from) && (!through || day <= through));
}

/** Changes the chosen days the way a file list changes its selection. Command-click adds a row's
 * days or takes them out; Shift-click chooses every shown day from the anchor row through this one.
 * A year or month row stands for all of its shown days. Returns null when no day is left.
 * @param {Choice|undefined} choice @param {string} row @param {'toggle'|'extend'} action
 * @param {string} anchor @param {string[]} shown every day id in the list, 'YYYY-MM-DD' */
export function changeDays(choice, row, action, anchor, shown) {
  const within = (/** @type {string} */ id) => shown.filter(day => day.startsWith(id));
  let next;
  if (action === 'extend') {
    const ends = [...within(anchor), ...within(row)].sort();
    const [low = '', high = ''] = [ends[0], ends[ends.length-1]];
    next = shown.filter(day => day >= low && day <= high);
  } else {
    const set = new Set(chosenDays(choice, shown));
    const mine = within(row);
    const remove = mine.length > 0 && mine.every(day => set.has(day));
    for (const day of mine) remove ? set.delete(day) : set.add(day);
    next = [...set];
  }
  next.sort();
  if (!next.length) return null;
  return next.length === 1 ? {id:String(next[0]), op:'under'} : {id:next.join(','), op:'days'};
}

/** @param {Choice|undefined} choice @param {string} day */
export function hasDay(choice, day) {
  return choice?.op === 'days' && String(choice.id).split(',').includes(day);
}

/** @param {HTMLElement} host @param {(axis:string,choice:Choice,label:string)=>void} choose */
export function dateRange(host, choose, title = 'Custom range') {
  const range = node('details', '', 'lv-range');
  const toggle = node('summary', title);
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
