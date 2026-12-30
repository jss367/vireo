// What a review tab offers above the Library grid: the way into its tool on
// the photos shown. The whole library opens the tool as it is, when the tool
// can show the whole library. Any other view, or a checked selection, is fixed
// as a named review set first, so the photos under review stay the same while
// the view goes on changing.
import {button,node} from './controls.js';
import {VireoLoadingStatus} from './shared.js';

export const reviewStatus = node('div');
reviewStatus.setAttribute('role', 'status');
export const reviewProgress = VireoLoadingStatus.create(reviewStatus);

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

/**
 * `whole` is true when the tool can open with no review set and show exactly the photos of this view.
 * `existing` is the review set already made from this view. It is offered in every
 * state, because it keeps its photos after the view stops matching them.
 * @param {{tool:string, total:number, picked:number, whole:boolean, existing?:ReviewSet|null,
 *   open:() => unknown, start:(all?:boolean) => unknown, resume:() => unknown}} options
 * @returns {HTMLElement[]}
 */
export function reviewChoices({tool, total, picked, whole, existing, open, start, resume}) {
  const fixed = 'Vireo fixes this set of photos, so it stays the same while you review. ' +
    'Find it again under Library tools → Reopen review.';
  const made = existing ? 'The fixed set has ' + photos(existing.count) +
    (existing.created ? ' and was made on ' + reviewDate(existing.created) : '') + '.' : '';
  /** @param {string} [style] */
  const again = style => existing ? [button('Continue review of ' + existing.name, resume, style)] : [];
  // An empty view has nothing to start from. The Library has already dropped
  // any checked photo that left the view.
  if (!total) {
    if (!existing) return [node('p', 'This view has no photos now, so there is nothing to review in ' + tool + '.')];
    return choices(again('lv-primary'), made + ' This view has no photos now, so a new review cannot start from it.');
  }
  if (picked) {
    const selected = 'Review the ' + photos(picked).replace(' ', ' selected ') + ' in ' + tool;
    const commands = [button(selected, () => start(), 'lv-primary')];
    if (picked < total) commands.push(button('Review all ' + photos(total) + ' in view',()=>start(true)));
    return [node('strong',picked.toLocaleString()+' selected · '+total.toLocaleString()+' in view'),
      ...choices([...commands,...again()],fixed + (made && ' ' + made))];
  }
  if (whole) {
    return choices([button('Open ' + tool, open, 'lv-primary'), ...again()],
      tool + ' opens on your whole library. Check photos here first to review only those.' + (made && ' ' + made));
  }
  const these = total === 1 ? 'this photo' : 'these ' + photos(total);
  if (!existing) return choices([button('Review ' + these + ' in ' + tool, () => start(), 'lv-primary')], fixed);
  return choices([...again('lv-primary'), button('Start a new review of ' + these, () => start())],
    made + ' This view has ' + photos(total) + ' now.');
}
