import {dialog, results} from './controls.js';

/** @typedef {Record<string,any>} Row */
/** @typedef {ReturnType<typeof import('./scroll.js').showGrid>} Grid */

/** @param {Row[]} rows @param {number} total @param {number} size @param {number} id */
export function position(rows, total, size, id) {
  const index = rows.findIndex(row => row.id === id);
  const first = results.querySelector('.lv-card')?.getAttribute('data-page');
  if (!first || index < 0) return null;
  return {position:(Number(first)-1)*size + index + 1, total};
}

/** @type {ReturnType<typeof session>|undefined} */
let active;
export function inspecting() { return !!active; }

/** @param {number} id @param {readonly unknown[]} list */
export function listPosition(id, list) {
  return list === active?.list ? active.position(id) : null;
}

/** @param {number} id */
export function options(id) {
  const row = active?.list.find(item => item.id === id);
  if (row?.folder_status === 'missing') return {readOnly:true, readOnlyMessage:'Original offline'};
  if (row?.inspection_read_only) return {readOnly:true, readOnlyMessage:'Finish local work or pending archive changes first.'};
  return null;
}

/**
 * The inspector owns its list (it can splice out deleted photos). Keep
 * loaded pages in Library order without handing it the mutable grid rows.
 * @param {Row[]} rows @param {number} total @param {number} size @param {Grid} grid
 */
function session(rows, total, size, grid) {
  const list = rows.map(row => ({...row}));
  const seen = new Set(list.map(row => row.id));
  const controller = new AbortController();
  const signal = controller.signal;
  let removed = 0;
  let offset = (Number(results.querySelector('.lv-card')?.getAttribute('data-page'))-1)*size;
  /** @param {number} id @param {number} delta */
  async function extend(id, delta) {
    const token = window.vireoLightboxSession.capture();
    const edge = delta < 0 ? grid.previous : grid.next;
    const before = rows.length;
    const start = rows.findIndex(row => row.id === id);
    if (!rows[start+delta] && edge.more()) await edge.load();
    if (signal.aborted || !window.vireoLightboxSession.isCurrent(token)) return;
    // Auto-loading in the grid can also have completed since opening.
    const index = rows.findIndex(row => row.id === id);
    const batch = [];
    for (let i = index + delta; ; i += delta) {
      const row = rows[i];
      if (!row || seen.has(row.id)) break;
      batch.push({...row});
      seen.add(row.id);
    }
    if (delta < 0) {
      offset = Math.max(0,offset-batch.length);
      list.unshift(...batch.reverse());
    }
    else list.push(...batch);
    if (batch.length && window.vireoLightboxSession.requestedPhotoId() === id) window.lightboxNav(delta);
    else if (before === rows.length && edge.more()) window.showToast('Could not load more photos. Try again.', 'error');
  }
  document.addEventListener('lightbox:navigationboundary', event => {
    if (!size || !(event instanceof CustomEvent)) return;
    const {photoId, delta} = event.detail;
    if (Math.abs(delta) === 1 && seen.has(photoId)) void extend(photoId,delta);
  }, {signal});
  document.addEventListener('lightbox:photodeleted', event => {
    if (event instanceof CustomEvent) removed += event.detail.result?.deleted || 1;
    window.refreshLightboxCounter();
  }, {signal});
  /** @param {number} id */
  function place(id) {
    const index = list.findIndex(row => row.id === id);
    return index < 0 ? null : {position:offset + index + 1, total:total-removed};
  }
  return {list,controller,position:place};
}

/**
 * @param {Row} row @param {Row[]} rows @param {number} total @param {number} size
 * @param {Grid} grid @param {AbortSignal} signal @param {(id:number)=>void} closed
 */
export function openInspector(row, rows, total, size, grid, signal, closed) {
  if (active || signal.aborted) return;
  const current = active = session(rows,total,size,grid);
  const stop = () => {
    current.controller.abort();
    active = undefined;
  };
  signal.addEventListener('abort',stop,{once:true,signal:current.controller.signal});
  document.addEventListener('lightbox:closed', event => {
    stop();
    const id = event instanceof CustomEvent && event.detail.photoId || row.id;
    queueMicrotask(() => { if (!signal.aborted) closed(id); });
  }, {signal:current.controller.signal});
  if (dialog.open) dialog.close();
  window.openLightbox(row.id, row.filename, current.list, options(row.id) || {});
}
