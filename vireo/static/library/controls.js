// The sidebar and Library dialogs share their controls. Only Library owns a grid.
export {el,input,node,button,select,entry,dialog,modal,errorBox,failure,panel,panelSignal,dialogGeneration} from './shared.js';
export const results = /** @type {HTMLElement} */ (document.getElementById('viewResults'));

// A panel owns the history refresh until it closes or another panel replaces it.
/** @type {(() => Promise<void>) | undefined} */
export let reopenPanel;

/** @param {AbortSignal} signal @param {() => Promise<void>} reopen */
export function reopenOnHistoryChange(signal, reopen) {
  reopenPanel = reopen;
  signal.addEventListener('abort', () => { reopenPanel = undefined; }, {once:true});
}
