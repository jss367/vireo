import {dialog, failure, results} from './controls.js';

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

// Deletion can remove a cataloged companion too. Drop it before the
// shared lightbox picks a successor, then ask for the scoped count.
/** @param {number} id @param {{deleted?:number}|null} [result] */
export function removePhoto(id,result) {
  if (!active) return;
  const list = active.list;
  const primary = list.find(row => row.id === id);
  if (!primary) return;
  const paired = Number(result?.deleted) > 1 && primary.companion_path && primary.folder_id;
  const remaining = list.filter(row => row.id !== id && !(paired &&
    row.folder_id === primary.folder_id && row.filename === primary.companion_path));
  active.removed(list.length - remaining.length);
  list.splice(0,list.length,...remaining);
}

/** @param {number} id */
export function options(id) {
  const row = active?.list.find(item => item.id === id);
  // An offline photo still takes a rating, flag or color label. Those are marks in the catalog.
  if (row?.folder_status === 'missing') {
    return {readOnly:true, readOnlyMessage:'Original offline', marksEditable:true, requireEditable:true};
  }
  // Navigation inherits the previous photo's read-only state unless told
  // otherwise, so an editable inspected photo must clear it explicitly.
  return row ? {readOnly:false, requireEditable:true} : null;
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
  let changed = false;
  let offset = (Number(results.querySelector('.lv-card')?.getAttribute('data-page'))-1)*size;
  /** @param {number} id @param {number} delta */
  async function extend(id, delta) {
    const token = window.vireoLightboxSession.capture();
    if (changed) return refresh(id,delta);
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
    else if (before === rows.length && edge.more()) window.showToast?.('Could not load more photos. Try again.', 'error');
  }
  document.addEventListener('lightbox:navigationboundary', event => {
    if (!size || !(event instanceof CustomEvent)) return;
    const {photoId, delta} = event.detail;
    if (Math.abs(delta) === 1 && list.some(row => row.id === photoId)) void extend(photoId,delta).catch(failure);
  }, {signal});
  // Offsets can shift by a different amount than the server's delete
  // count. A companion can be outside the filters and a stack can survive.
  let revision = 0;
  /** @param {number} id */
  async function refresh(id,delta=0) {
    const seq = ++revision;
    const current = () => !signal.aborted && seq === revision && window.vireoLightboxSession.requestedPhotoId() === id;
    const page = await grid.read(1,id);
    if (!current()) return;
    const photos = page.photos;
    const index = photos.findIndex(/** @param {Row} row */ row => row.id === id);
    if (index < 0) return;
    total = page.card_total ?? page.total;
    offset = (page.page-1)*size;
    if (delta && !photos[index+delta] && offset+index+delta >= 0 && offset+index+delta < total) {
      const more = await grid.read(page.page + delta);
      if (!current()) return;
      if (delta < 0) { photos.unshift(...more.photos); offset -= more.photos.length; }
      else photos.push(...more.photos);
    }
    list.splice(0,list.length,...photos);
    window.refreshLightboxCounter();
    if (delta && list[list.findIndex(row => row.id === id)+delta]) window.lightboxNav(delta);
  }
  document.addEventListener('lightbox:photodeleted', () => {
    window.refreshLightboxCounter();
    const id = window.vireoLightboxSession.requestedPhotoId();
    if (size && id) void refresh(id).catch(failure);
  }, {signal});
  /** @param {number} id */
  function place(id) {
    const index = list.findIndex(row => row.id === id);
    return index < 0 ? null : {position:offset + index + 1, total};
  }
  /** @param {number} count */
  function removed(count) { changed = true; total -= count; }
  return {list,controller,position:place,removed};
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
  signal.addEventListener('abort', () => {
    // Detach the old grid's focus restoration before closing the overlay.
    stop();
    window.closeLightbox();
  }, {once:true,signal:current.controller.signal});
  document.addEventListener('lightbox:closed', event => {
    stop();
    const id = event instanceof CustomEvent && event.detail.photoId || row.id;
    queueMicrotask(() => { if (!signal.aborted) closed(id); });
  }, {signal:current.controller.signal});
  if (dialog.open) dialog.close();
  window.openLightbox(row.id, row.filename, current.list, options(row.id) || {});
}
