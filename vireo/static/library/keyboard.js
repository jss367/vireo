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
  // The review of pending changes shows and hides itself with an inline style.
  if (document.getElementById('syncPreviewOverlay')?.getClientRects().length) return true;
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
    // The open disclosure owns Escape before the grid clears any checks.
    if (event.key === 'Escape' && event.target instanceof Element && event.target.closest('#gridOptions[open]')) return;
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

// After a pointer selection, Tab temporarily clears space for the photos.
// Leave Tab and Shift+Tab alone when navigating controls with the keyboard.
/** @param {()=>boolean} toggle */
export function bindPanelShortcut(toggle) {
  let pointing = false;
  window.addEventListener('pointerdown', event => {
    pointing = event.target instanceof Element && !!event.target.closest('#viewResults .lv-card');
  }, true);
  window.addEventListener('keydown', event => {
    if (event.key !== 'Tab') return;
    const target = event.target;
    if (!pointing || !plain(event) || event.shiftKey || event.defaultPrevented || event.isComposing ||
        dialog.open || occupied(event) || !(target instanceof Element) ||
        (target !== document.body && !target.closest('.lv-card, .lv-frame'))) {
      pointing = false;
      return;
    }
    if (event.repeat || toggle()) event.preventDefault();
  }, true);
}
