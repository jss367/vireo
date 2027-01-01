// The same photo intent can stage changes in a burst or save in a single
// photo inspector. Callers own that distinction and resolve their own targets.


/** @param {KeyboardEvent} e @param {'burst'|'cull'|'inspector'} view */
export function burstCommand(e, view = 'burst') {
  if (e.defaultPrevented || e.isComposing ||
      (e.target instanceof HTMLElement && (e.target.isContentEditable ||
       e.target.closest('input, textarea, select, [role=textbox], .grm-mouse-help'))) ||
      document.querySelector('.shortcuts-overlay.open, .help-overlay.active, .report-overlay.active, .vireo-ctx-menu, ' +
        '#commandPalette:not([hidden]), .lightbox-overlay.active, .similar-overlay.active, .modal-overlay.open')) return '';
  const api = /** @type {{_vireoShortcuts?:{browse?: Record<string,string>}, vireoShortcutDefaults:(ctx:string)=>Record<string,string>, matchesShortcut:(e:KeyboardEvent,k:string)=>boolean}} */ (/** @type {unknown} */ (window));
  const plain = !e.metaKey && !e.ctrlKey && !e.altKey && !e.shiftKey;
  const key = e.key.toLowerCase();
  if (plain && (key === 'arrowleft' || key === 'arrowright')) return key;
  if (e.repeat) return '';
  const actions = ['flag', 'reject'];
  if (view !== 'inspector') actions.push('unflag');
  if (view === 'burst') actions.push('zoom');
  const keys = api._vireoShortcuts?.browse ?? api.vireoShortcutDefaults('browse');
  for (const action of actions) {
    if (api.matchesShortcut(e, keys[action] || '')) return action;
  }
  if (view === 'burst' && api.matchesShortcut(e, 'ctrl+enter')) return 'apply';
  return plain && ['escape','delete','backspace','g','c','v','e'].includes(key) ? key : '';
}

/** @param {KeyboardEvent} event
 * @param {{close:()=>void,step:(delta:number)=>void,layout:(mode:'grid'|'pair'|'single')=>void,
 * eyes:()=>void,zoom:()=>void,remove:()=>void,pick:()=>void,reject:()=>void,clear:()=>void}} actions */
export function handleBurstKey(event, actions) {
  switch (burstCommand(event)) {
    case 'escape': actions.close(); break;
    case 'arrowleft': actions.step(-1); break;
    case 'arrowright': actions.step(1); break;
    case 'g': actions.layout('grid'); break;
    case 'c': actions.layout('pair'); break;
    case 'v': actions.layout('single'); break;
    case 'e': actions.eyes(); break;
    case 'delete': case 'backspace': actions.remove(); break;
    case 'flag': actions.pick(); break;
    case 'reject': actions.reject(); break;
    case 'unflag': actions.clear(); break;
    case 'zoom': actions.zoom(); break;
    case 'apply': document.getElementById('grmApplyBtn')?.click(); break;
    default: return;
  }
  event.preventDefault();
  event.stopImmediatePropagation();
}
