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
  return photos(row.count) + (row.created ? ' · fixed on ' + reviewDate(row.created) : '');
}

/**
 * @param {{tool:string, total:number, picked:number, whole:boolean, existing?:ReviewSet|null,
 *   open:() => unknown, start:() => unknown, resume:() => unknown}} choices
 * @returns {HTMLElement[]}
 */
export function reviewChoices({tool, total, picked, whole, existing, open, start, resume}) {
  const fixed = 'Vireo fixes this set of photos, so it stays the same while you review. ' +
    'Find it again under Library tools → Reopen review.';
  if (picked) {
    return [button('Review the ' + photos(picked).replace(' ', ' selected ') + ' in ' + tool, start, 'lv-primary'),
      node('p', fixed + ' Clear the selection to review ' + (whole ? 'your whole library.' : 'every photo in this view.'))];
  }
  if (whole) {
    return [button('Open ' + tool, open, 'lv-primary'),
      node('p', tool + ' opens on your whole library. Check photos here first to review only those.')];
  }
  if (!total) return [node('p', 'No photos in this view to review in ' + tool + '.')];
  const fresh = 'Review these ' + photos(total) + ' in ' + tool;
  if (!existing) return [button(fresh, start, 'lv-primary'), node('p', fixed)];
  return [button('Continue review of ' + existing.name, resume, 'lv-primary'),
    button('Start a new review of these ' + photos(total), start),
    node('p', reviewSetFacts(existing) + '. This view has ' + photos(total) + ' now. Continuing opens the fixed set in ' + tool + '.')];
}
