import {button,node} from './controls.js';
import {keepPosition} from './scroll.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Row */

// Expand only on request. Read the same scope in bounded pages, and never
// present a partial stack as a complete selection if the view changed.
/** @param {Row} scope @param {number[]} ids @param {AbortSignal} signal */
async function read(scope,ids,signal) {
  const query = structuredClone(scope);
  const rules = query.view.rules;
  query.view.rules = [...(Array.isArray(rules) ? rules : rules ? [rules] : []),{field:'photo_ids',value:ids}];
  const photos = new Map();
  for (let offset = 0; offset < ids.length; offset += 200) {
    const data = await request('library/resolve',{...query, page:offset/200+1, size:200},signal);
    for (const row of data.photos) photos.set(row.id,row);
  }
  if (photos.size !== ids.length || !ids.every(id => photos.has(id))) {
    throw new Error('Stack membership changed. Refresh the view.');
  }
  return ids.map(id => photos.get(id));
}

/**
 * @param {Row} row @param {number[]} ids @param {Row} scope
 * @param {AbortSignal} signal @param {(item:Row)=>HTMLElement} card
 */
export function disclosure(row,ids,scope,signal,card) {
  const details = node('details','','lv-stack');
  const count = ids.length + ' frames';
  const summary = node('summary','Show ' + count);
  const strip = node('div','','lv-frames');
  details.append(summary,strip);
  /** @type {AbortController|undefined} */ let active;
  const collapse = () => {
    active?.abort();
    delete row.frames;
    strip.replaceChildren();
  };
  async function expand() {
    collapse();
    const controller = active = new AbortController();
    strip.textContent = 'Loading stack…';
    try {
      const frames = await read(scope,ids,controller.signal);
      if (controller.signal.aborted || !details.open || signal.aborted) return;
      row.frames = frames;
      keepPosition(() => strip.replaceChildren(...frames.map(frame => card({...frame,cover:row}))));
      const restore = details.dataset.restoreFrame;
      delete details.dataset.restoreFrame;
      // A slow restore must never steal a later focus or selection.
      if (restore && document.activeElement === details.parentElement?.querySelector('button')) {
        const target = strip.querySelector('[data-photo="' + restore + '"] button');
        if (target instanceof HTMLButtonElement) target.focus();
      }
    } catch (error) {
      if (controller.signal.aborted) return;
      const message = error instanceof Error ? error.message : 'Could not load the stack.';
      strip.replaceChildren(node('span',message),button('Retry',expand));
    }
  }
  details.addEventListener('toggle', () => {
    summary.textContent = (details.open ? 'Hide ' : 'Show ') + count;
    if (details.open) void expand();
    else { delete details.dataset.restoreFrame; collapse(); }
  }, {signal});
  signal.addEventListener('abort',collapse,{once:true});
  return details;
}
