import {dialog, failure} from './controls.js';
import {binding, redo, request, undo} from './shared.js';

/** @typedef {Record<string, any>} Data */
/** @typedef {{action:'rating'|'flag'|'color_label', value:number|string}} Edit */
/** @typedef {(ids:number[], edit:Edit, options?:{toggle?:boolean})=>void} Review */

/** @param {KeyboardEvent} event @param {string} name */
export function matches(event, name) {
  return window.matchesShortcut(event, binding(name));
}

/** @param {KeyboardEvent} event */
export function plain(event) {
  return !event.ctrlKey && !event.metaKey && !event.altKey;
}

/** @param {KeyboardEvent} event @returns {Edit|undefined} */
export function reviewKey(event) {
  for (let rating = 0; rating <= 5; rating++) {
    if (matches(event, 'rate_' + rating)) return {action:'rating', value:rating};
  }
  for (const value of ['red','yellow','green','blue']) {
    if (matches(event, 'color_' + value)) return {action:'color_label', value};
  }
  for (const [key, value] of Object.entries({flag:'flagged', reject:'rejected', unflag:'none'})) {
    if (matches(event, key)) return {action:'flag', value};
  }
}

/** @param {Data} photo */
export function marks(photo) {
  return [Number(photo.rating) ? '★ ' + photo.rating : '',
    photo.flag === 'flagged' ? 'Pick' : photo.flag === 'rejected' ? 'Rejected' : '',
    photo.color_label ? photo.color_label + ' label' : ''].filter(Boolean).join(' · ');
}

// Snapshot both the IDs and the source at keydown. The empty selection used
// by the Actions menu means the entire view and must never reach this path.
let pending = Promise.resolve();
let writing = false;
export function canChangeHistory() { return !writing; }

/** @param {Data} scope @param {number[]} ids @param {Edit} edit @param {()=>void} saved */
export function saveReview(scope, ids, {action,value}, saved) {
  if (!ids.length) return;
  const body = {...structuredClone(scope), selection:ids, action};
  pending = pending.then(async () => {
    writing = true;
    const plan = await request('library/preview', body);
    if (plan.blocked) throw new Error('Finish local work or pending archive changes before editing these photos.');
    if (!plan.token || plan.count !== ids.length) throw new Error('Selection changed. Select the photos again.');
    await request('batch/' + action, {library_manifest:plan.token, [action]:value === '' ? null : value});
    saved();
  }).catch(failure).finally(() => { writing = false; });
}

/** @param {KeyboardEvent} event */
function occupied(event) {
  const target = event.target;
  if (target instanceof HTMLElement && (target.isContentEditable ||
      target.closest('textarea,select,input:not(.lv-card > input,.lv-frame > input,.lv-controls input[type=checkbox]),[role=textbox]'))) return true;
  return document.querySelector('dialog[open]:not(#viewDialog), #commandPalette:not([hidden]), ' +
    '#browseCompareOverlay.active, .vireo-ctx-menu, .modal-overlay.open, .shortcuts-overlay.open, .help-overlay.active, .report-overlay.active, ' +
    '.inspect-overlay.open, .folder-browser-overlay.open, .lightbox-overlay.active');
}

/**
 * @param {AbortSignal} signal
 * @param {boolean} viewing
 * @param {(event:KeyboardEvent)=>boolean} handle
 */
export function bindKeys(signal, viewing, handle) {
  window.addEventListener('keydown', event => {
    if (event.defaultPrevented || event.isComposing || viewing !== dialog.open || occupied(event)) return;
    if (!viewing && event.target instanceof Element && event.target !== document.body &&
        !event.target.closest('#library main')) return;
    if (!viewing && event.target instanceof Element && event.target.closest('#libraryFilters')) return;
    if (matches(event,'undo') || matches(event,'redo')) {
      const change = matches(event,'undo') ? undo : redo;
      // History stays busy through its status refresh. Queue rapid undo,
      // redo and the next edit in exactly the order the user pressed them.
      if (!event.repeat) pending = pending.then(async () => { await change(); }).catch(failure);
    } else if (!handle(event)) return;
    event.preventDefault();
    event.stopImmediatePropagation();
  }, {capture:true, signal});
}
