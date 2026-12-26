import {el, failure} from './controls.js';

/** @typedef {import('./keyboard.js').Edit} Edit */

const menuButton = el('actionMenu');
const badge = el('selectedCount');

// The count sits on the button's corner, outside the row's layout, so a
// selection of any size leaves the toolbar's width and height alone.
/** @param {number} count @param {boolean} [selecting] */
export function showSelection(count, selecting = false) {
  el('clearSelection').toggleAttribute('disabled', !selecting && !count);
  badge.hidden = !selecting && !count;
  badge.textContent = selecting ? 'Selecting…' : count.toLocaleString();
  const label = selecting ? 'Selecting photos…' : count === 1 ? '1 photo selected'
    : count ? count.toLocaleString() + ' photos selected' : '';
  menuButton.title = label || 'Actions for all photos in this view';
  if (label) menuButton.setAttribute('aria-label', 'Actions, ' + label);
  else menuButton.removeAttribute('aria-label');
}

/** @param {Edit} edit */
export function editLabel({action, value}) {
  if (action === 'rating') return value ? 'Set rating to ' + value + ' ★' : 'Clear rating';
  if (action === 'flag') return value === 'none' ? 'Clear flag' : 'Set flag to ' + (value === 'flagged' ? 'Pick' : 'Rejected');
  return value ? 'Set color label to ' + value : 'Clear color label';
}

/** @param {(edit:Edit)=>unknown} review @returns {LibraryMenuItem[]} */
function reviewRows(review) {
  /** @param {string} label @param {Edit} edit @param {string} [color] */
  const chip = (label, edit, color) => ({label, title:editLabel(edit), color, colorBaseTitle:editLabel(edit),
    onClick:() => Promise.resolve(edit).then(review).catch(failure)});
  return [
    {label:'Rating', chips:[0,1,2,3,4,5].map(n => chip(n ? String(n) : '☆', {action:'rating',value:n}))},
    {label:'Color', chips:['','red','yellow','green','blue','purple'].map(c =>
      chip(c ? '●' : '○', {action:'color_label',value:c}, c || undefined))},
    {label:'Flag', chips:[chip('⚑ Pick', {action:'flag',value:'flagged'}),
      chip('✕ Reject', {action:'flag',value:'rejected'}), chip('○ Clear', {action:'flag',value:'none'})]},
  ];
}

// Up and Down move between rows, Left and Right within a row of choices.
/** @param {HTMLElement} menu @param {KeyboardEvent} event */
function moveFocus(menu, event) {
  const items = /** @type {HTMLElement[]} */ ([...menu.querySelectorAll('[role=menuitem]:not([aria-disabled=true])')]);
  const current = items.indexOf(/** @type {HTMLElement} */ (document.activeElement));
  const row = current < 0 ? null : items[current]?.closest('.vireo-ctx-chips');
  let next;
  if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
    if (!row) return;
    const chips = items.filter(item => row.contains(item));
    const index = chips.indexOf(/** @type {HTMLElement} */ (items[current])) + (event.key === 'ArrowLeft' ? -1 : 1);
    next = items.indexOf(/** @type {HTMLElement} */ (chips[(index + chips.length) % chips.length]));
  } else if (event.key === 'ArrowDown') {
    next = items.findIndex((item, i) => i > current && !(row && row.contains(item)));
    if (next < 0) next = 0;
  } else if (event.key === 'ArrowUp') {
    // Land on the first choice of the row above.
    const above = items.filter((item, i) => (current < 0 || i < current) && !(row && row.contains(item))).at(-1);
    const target = above?.closest('.vireo-ctx-chips')?.querySelector('[role=menuitem]:not([aria-disabled=true])') || above;
    next = target ? items.indexOf(/** @type {HTMLElement} */ (target)) : items.length - 1;
  } else return;
  event.preventDefault();
  event.stopPropagation();
  items[next]?.focus();
}

/**
 * Open the Actions menu under its button. `heading` says which photos the
 * items act on.
 * @param {string} heading @param {(edit:Edit)=>unknown} review
 * @param {[string, (() => unknown)?, {disabled?:boolean, disabledHint?:string, danger?:boolean}?][]} commands
 *   An entry with no handler is a separator. The optional third element can
 *   turn the item off with a reason or mark it as destructive.
 */
export function openActions(heading, review, commands) {
  const box = menuButton.getBoundingClientRect();
  /** @type {LibraryMenuItem[]} */
  const items = [{heading}, ...reviewRows(review), {separator:true}];
  for (const [label, run, extra] of commands) {
    items.push(run ? {label, ...extra, onClick:() => Promise.resolve().then(run).catch(failure)} : {separator:true});
  }
  const menu = window.openContextMenu({clientX:box.left, clientY:box.bottom + 4, target:menuButton}, items, {
    returnFocus:menuButton,
    onDismiss:() => menuButton.setAttribute('aria-expanded','false'),
  });
  menu.id = 'actionItems';
  // The shared menu ends a color chip's spoken name with " label". These
  // names already say "color label".
  for (const chip of /** @type {NodeListOf<HTMLElement>} */ (menu.querySelectorAll('[data-color]'))) {
    const name = chip.dataset.colorLabelBaseTitle || '';
    chip.dataset.colorLabelBaseAria = name;
    chip.setAttribute('aria-label', (chip.getAttribute('aria-label') || '').replace(name + ' label', name));
  }
  menuButton.setAttribute('aria-expanded','true');
  menu.addEventListener('keydown', event => moveFocus(menu, event), {capture:true});
  /** @type {HTMLElement|null} */ (menu.querySelector('[role=menuitem]:not([aria-disabled=true])'))?.focus();
}
