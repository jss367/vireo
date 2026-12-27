import {safeFetch} from '../navbar-shared-helpers.js';
import {previewUrl} from './inat-preview.js';

/** @typedef {{photo_id:number, reason:string, seconds:number, filename:string}} Suggestion */

/** Keep the observation's metadata source independent of attachment order.
 * @param {InatQueueItem} item */
export function orderedViews(item) {
  const ids = new Set([item.photo_id, ...item.additional_photo_ids]);
  const first = (item.order || []).filter(id => ids.delete(id));
  return [...first, ...ids];
}

/** @param {string} label @param {() => void} run @param {string} [title] */
function action(label, run, title = '') {
  const button = document.createElement('button');
  button.type = 'button';
  button.textContent = label;
  button.className = 'inat-link';
  if (title) button.title = title;
  button.addEventListener('click', run);
  return button;
}

/** @param {string} url @param {string} alt */
function image(url, alt) {
  const img = document.createElement('img');
  img.alt = alt;
  img.src = url;
  return img;
}

/** @param {HTMLElement} card @param {string} url @param {string} filename */
function compare(card, url, filename) {
  const dialog = document.createElement('dialog');
  dialog.className = 'inat-compare';
  const lead = /** @type {HTMLImageElement} */ (card.querySelector('.inat-selected img') ||
    card.closest('.inat-card')?.querySelector('.inat-outgoing img'));
  const other = lead.src === new URL(url, location.href).href
    ? /** @type {HTMLImageElement | null} */ (card.querySelector('.inat-selected .inat-frame:nth-child(2) img')) : null;
  dialog.append(image(other?.src || lead.src, other ? 'Second view' : 'Lead view'), image(url, filename),
    action('Close comparison', () => dialog.close()));
  dialog.addEventListener('close', () => dialog.remove(), {once:true});
  card.append(dialog);
  dialog.showModal();
}

/** @param {InatQueueItem} item @param {number} id */
function viewUrl(item, id) {
  const view = item.viewDetails?.[id];
  return view ? previewUrl(id, view.publication_recipe || view.edit_recipe) : '/thumbnails/' + id + '.jpg';
}

/** @param {HTMLElement} host @param {InatQueueItem} item @param {number[]} ids
 * @param {() => void} redraw @param {(id:number) => void} prepare */
function filmstrip(host, item, ids, redraw, prepare) {
  if (ids.length < 2) return;
  const list = document.createElement('div');
  list.className = 'inat-view-list inat-selected';
  ids.forEach((id, index) => {
    const entry = document.createElement('div');
    entry.className = 'inat-frame';
    const base = id === item.photo_id;
    const view = item.viewDetails?.[id];
    const name = base ? item.filename : view?.filename || 'View ' + (index + 1);
    const url = () => base ? (/** @type {HTMLImageElement|null} */ (host.closest('.inat-card')?.querySelector('.inat-outgoing img'))?.src || '') : viewUrl(item, id);
    const zoom = action(index === 0 ? 'Lead' : 'View ' + (index + 1), () => compare(host, url(), name), name);
    zoom.prepend(image(url(), name));
    entry.append(zoom);
    if (index > 0) entry.append(action('Move up', () => {
      ids.splice(index, 1);
      ids.splice(index - 1, 0, id);
      item.order = ids;
      redraw();
    }));
    if (!base) {
      if (view?.publication_recipe) {
        entry.append(action('Undo auto edit', () => {
          delete view.publication_recipe;
          delete view.publication_token;
          redraw();
        }));
      } else if (!view?.edit_recipe) entry.append(action('Auto edit', () => prepare(id)));
      else entry.append('Saved edit');
      const remove = action('Remove', () => {
        item.additional_photo_ids = item.additional_photo_ids.filter(v => v !== id);
        item.order = ids.filter(v => v !== id);
        (item.dismissedViews ??= []).push(id);
        redraw();
      });
      remove.dataset.inatRemoveView = String(id);
      remove.setAttribute('aria-label', 'Remove view ' + (index + 1));
      entry.append(remove);
    }
    list.append(entry);
  });
  host.append(list, ids.length + ' views of one individual · Date and location from ' + item.filename);
}

/** @param {HTMLElement} host @param {Suggestion[]} suggestions @param {(ids:number[]) => void} add */
function choices(host, suggestions, add) {
  if (!suggestions.length) return;
  const heading = document.createElement('strong');
  heading.textContent = 'Suggested views';
  const list = document.createElement('div');
  list.className = 'inat-view-list';
  for (const s of suggestions) {
    const frame = document.createElement('div');
    frame.className = 'inat-frame';
    const zoom = action(s.reason, () => compare(host, previewUrl(s.photo_id, null), s.filename), s.filename);
    zoom.prepend(image('/thumbnails/' + s.photo_id + '.jpg', s.filename));
    frame.append(zoom, (s.seconds > 0 ? '+' : '') + s.seconds + ' s', action('Add', () => add([s.photo_id])));
    list.append(frame);
  }
  host.append(heading, 'Check that these show the same individual.', list);
  if (suggestions.length > 1) host.append(action('Add all suggested views', () => add(suggestions.map(s => s.photo_id))));
}

/** @param {HTMLElement} card @param {InatQueueItem} item @param {InatQueueItem[]} queue
 * @param {(item:InatQueueItem, redraw:()=>void)=>void} addView @param {()=>void} changed */
export function bindViews(card, item, queue, addView, changed) {
  const host = /** @type {HTMLElement} */ (card.querySelector('.inat-views'));
  const details = item.viewDetails ??= {};
  let generation = 0;
  const used = () => queue.flatMap(entry => [entry.photo_id, ...entry.additional_photo_ids]);
  const available = () => !item.submitted && card.isConnected && !document.querySelector('#inatAdd:disabled');
  /** @param {number} id */
  async function prepare(id) {
    const current = generation;
    try {
      const data = /** @type {InatPreparedPhoto} */ (await safeFetch('/api/inat/prepare/' + id,
        {headers:{'X-Vireo-Publication':'auto'}}, {toast:false}));
      if (generation !== current || !available()) return;
      details[id] = data;
      redraw();
      if (!data.publication_recipe) host.append(data.publication_warning || 'No automatic edit recommended.');
    } catch {
      if (generation === current) host.append('Automatic edit unavailable.');
    }
  }
  /** @param {number[]} ids */
  function add(ids) {
    if (!available()) return;
    const free = ids.filter(id => !used().includes(id)).slice(0, 19 - item.additional_photo_ids.length);
    item.additional_photo_ids.push(...free);
    redraw();
  }
  async function redraw() {
    const current = ++generation;
    const selected = orderedViews(item);
    const manual = action('Add view', () => addView(item, redraw));
    manual.dataset.inatAddView = '';
    manual.className = 'inat-secondary';
    manual.disabled = selected.length >= 20;
    const restoreFocus = document.activeElement === host.querySelector('[data-inat-add-view]');
    host.replaceChildren();
    filmstrip(host, item, selected, redraw, prepare);
    host.append(manual);
    if (restoreFocus) manual.focus();
    changed();
    const missing = item.additional_photo_ids.filter(id => !details[id]);
    const requests = missing.map(async id => {
      /** @type {InatPreparedPhoto} */
      const data = await safeFetch('/api/inat/prepare/' + id, {}, {toast:false});
      if (current === generation && available()) details[id] = data;
    });
    if (requests.length) {
      await Promise.allSettled(requests);
      if (current !== generation || !available()) return;
      if (missing.every(id => details[id])) return void redraw();
      host.append('Some view previews are unavailable. ', action('Retry previews', redraw));
    }
    if (selected.length >= 20 || !card.isConnected) return;
    const scope = item.comparison;
    try {
      const response = /** @type {{views:Suggestion[]}} */ (await safeFetch('/api/inat/views?' + (scope?.trip || ''), {
        method:'POST', headers:{'Content-Type':'application/json'},
        body:JSON.stringify({selected, exclude:[...used(), ...item.dismissedViews || []], library_source:scope?.source}),
      }, {toast:false}));
      if (current === generation && available()) choices(host, response.views.filter(s => !used().includes(s.photo_id)), add);
    } catch {
      if (current === generation && available()) host.append('Suggestions unavailable. You can still add views.');
    }
  }
  card.addEventListener('inat:visible', () => { if (!generation) void redraw(); });
  card.querySelector('[data-publication]')?.addEventListener('change', () => { void redraw(); });
}
