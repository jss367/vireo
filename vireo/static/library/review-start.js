// What a review tab offers above the Library grid: the way into its tool on
// the photos shown. The whole library opens the tool as it is. Any other view,
// or a checked selection, is fixed as a named review set first, so the photos
// under review stay the same while the view goes on changing.
import {button,node} from './controls.js';

/** @typedef {{collection:number, review:string, name:string, count:number, created:number|null}} ReviewSet */

/** @param {number} n */
function photos(n) { return n.toLocaleString() + (n === 1 ? ' photo' : ' photos'); }

/** @param {number|null} [seconds] */
export function reviewDate(seconds) {
  return (seconds ? new Date(seconds * 1000) : new Date())
    .toLocaleDateString(undefined, {year:'numeric', month:'short', day:'numeric'});
}

/** The photos' description and the day, plus the time when that name is already in use.
 * @param {string} summary @param {string} [taken] */
export function reviewSetName(summary, taken) {
  const text = summary.length > 80 ? summary.slice(0, 79).trimEnd() + '…' : summary;
  const name = text + ' · ' + reviewDate();
  if (name !== taken) return name;
  return name + ', ' + new Date().toLocaleTimeString(undefined, {hour:'numeric', minute:'2-digit'});
}

/** @param {ReviewSet} row */
export function reviewSetFacts(row) {
  return photos(row.count) + (row.created ? ' · made ' + reviewDate(row.created) : '');
}

/** @param {HTMLElement[]} buttons @param {string} text */
function choices(buttons, text) {
  const row = node('div', '', 'lv-tools');
  row.append(...buttons);
  return [row, node('p', text)];
}

/** The photos a tool reads when it opens with no review set. By species shows
 * the analysis it last stored, and a Process run on one folder can have written that.
 * @param {string} id */
export function plainScope(id) {
  return id === 'cull' ? 'its most recent analysis, which can cover only part of your library' : 'your whole library';
}

/**
 * `whole` is what the tool reads when it opens with no review set, or false when it needs one.
 * @param {{tool:string, total:number, picked:number, whole:string|false, existing?:ReviewSet|null,
 *   open:() => unknown, start:() => unknown, resume:() => unknown}} options
 * @returns {HTMLElement[]}
 */
export function reviewChoices({tool, total, picked, whole, existing, open, start, resume}) {
  const fixed = 'Vireo fixes this set of photos, so it stays the same while you review. ' +
    'Find it again under Library tools → Reopen review.';
  if (picked) {
    return choices([button('Review the ' + photos(picked).replace(' ', ' selected ') + ' in ' + tool, start, 'lv-primary')],
      fixed + (whole ? ' Clear the selection to open ' + tool + ' on ' + whole + '.' :
        ' Clear the selection to review every photo in this view.'));
  }
  if (whole) {
    return choices([button('Open ' + tool, open, 'lv-primary')],
      tool + ' opens on ' + whole + '. Check photos here first to review only those.');
  }
  if (!total) return [node('p', 'No photos in this view to review in ' + tool + '.')];
  const these = total === 1 ? 'this photo' : 'these ' + photos(total);
  if (!existing) return choices([button('Review ' + these + ' in ' + tool, start, 'lv-primary')], fixed);
  return choices([button('Continue review of ' + existing.name, resume, 'lv-primary'),
    button('Start a new review of ' + these, start)],
    'The fixed set has ' + photos(existing.count) + (existing.created ? ' and was made on ' + reviewDate(existing.created) : '') +
    '. This view has ' + photos(total) + ' now.');
}
