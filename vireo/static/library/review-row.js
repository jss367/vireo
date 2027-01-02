// The viewer's Pick, Reject, star and color-label controls. A click sends the
// same edit as the matching shortcut, so it is one Undo step and the grid
// card behind the viewer updates with it.
import {button, dialog, modal, node} from './controls.js';
import {binding, shortcutText} from './shared.js';

/** @typedef {import('./keyboard.js').Edit} Edit */
/** @typedef {Record<string, any>} Data */
/** @typedef {{rating:number, flag:string, color_label:string}} Marks */
/** @typedef {{row:HTMLElement, fill(data:Data):void, saved(edit:Edit):void,
 *   wrote(field:'rating'|'flag'|'color_label'):boolean, marks():Partial<Marks>}} ReviewRow */

const colors = ['red','yellow','green','blue','purple'];
const fields = /** @type {const} */ (['rating','flag','color_label']);

/** @type {WeakMap<Element, ReviewRow>} */
const rows = new WeakMap();

/** The review row of the photo the viewer shows now. @param {number} id */
export function shownRow(id) {
  const row = dialog.open && Number(dialog.dataset.photoId) === id ? modal.querySelector('.lv-review') : null;
  return row ? rows.get(row) : undefined;
}

/** @param {string} label @param {string} name */
function hint(label, name) {
  const keys = binding(name);
  return keys ? label + ' (' + shortcutText(keys) + ')' : label;
}

/** @param {string} name @param {string} label @param {HTMLElement[]} controls */
function group(name, label, controls) {
  const box = node('span','',name);
  box.setAttribute('role','group');
  box.setAttribute('aria-label',label);
  box.append(...controls);
  return box;
}

/** @param {HTMLButtonElement} control @param {boolean} pressed @param {string} title */
function reflect(control, pressed, title) {
  control.setAttribute('aria-pressed',String(pressed));
  control.title = title;
}

/** @param {(edit:Edit)=>void} change @returns {ReviewRow} */
export function reviewRow(change) {
  /** @type {Partial<Marks>} */ const shown = {};
  // A write that finished is newer than a detail response still in flight.
  const written = new Set(/** @type {string[]} */ ([]));
  let ready = false;
  let suggested = false;
  /** @param {string} value */
  const flag = value => button(value === 'flagged' ? 'Pick' : 'Reject',
    () => change({action:'flag', value:shown.flag === value && !suggested ? 'none' : value}),
    value === 'flagged' ? 'lv-pick' : 'lv-reject');
  const pick = flag('flagged'), reject = flag('rejected');
  const clear = button('Suggested reject ×', () => change({action:'flag', value:'none'}), 'lv-suggested-reject');
  clear.title = hint('Clear suggested reject','unflag');
  clear.setAttribute('aria-label','Clear suggested reject');
  const stars = [1,2,3,4,5].map(n => {
    const star = button('★', () => change({action:'rating', value:shown.rating === n ? 0 : n}));
    star.setAttribute('aria-label', n === 1 ? '1 star' : n + ' stars');
    return star;
  });
  const labels = colors.map(color => {
    const label = button('', () => change({action:'color_label', value:shown.color_label === color ? '' : color}));
    label.dataset.colorLabel = color;
    label.setAttribute('aria-label', color[0]?.toUpperCase() + color.slice(1) + ' label');
    return label;
  });
  const row = node('div','','lv-review');
  row.append(group('lv-flags','Flag',[pick,reject,clear]), group('lv-stars','Rating',stars),
    group('lv-labels','Color label',labels));

  function draw() {
    for (const control of row.querySelectorAll('button')) control.disabled = !ready;
    reflect(pick, shown.flag === 'flagged', shown.flag === 'flagged' ? hint('Clear flag','unflag') : hint('Pick','flag'));
    clear.hidden = !suggested;
    reject.textContent = suggested ? 'Confirm reject' : 'Reject';
    const rejected = shown.flag === 'rejected' && !suggested;
    reflect(reject, rejected, rejected ? hint('Clear flag','unflag') : hint(reject.textContent,'reject'));
    stars.forEach((star, i) => {
      const n = i + 1, current = shown.rating === n;
      star.classList.toggle('lv-on', n <= (shown.rating || 0));
      reflect(star, current, current ? 'Clear rating' : hint(n === 1 ? '1 star' : n + ' stars','rate_' + n));
    });
    labels.forEach((label, i) => {
      const color = colors[i] || '', current = shown.color_label === color;
      reflect(label, current, hint((current ? 'Clear ' + color : color[0]?.toUpperCase() + color.slice(1)) + ' label','color_' + color));
    });
  }

  /** @type {ReviewRow} */
  const api = {
    row,
    // Show what the catalog holds, except where a newer write already has.
    fill(data) {
      const read = {rating:Number(data.rating) || 0, flag:data.flag || 'none', color_label:data.color_label || ''};
      for (const field of fields) if (!written.has(field)) Object.assign(shown,{[field]:read[field]});
      if (!written.has('flag')) suggested = read.flag === 'rejected' && data.rejection_status === 'suggested';
      ready = true;
      draw();
    },
    // A write for this photo finished.
    saved({action, value}) {
      Object.assign(shown,{[action]:value});
      if (action === 'flag') suggested = false;
      written.add(action);
      draw();
    },
    wrote(field) { return written.has(field); },
    marks() { return shown; },
  };
  rows.set(row, api);
  draw();
  return api;
}
