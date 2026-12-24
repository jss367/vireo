import {button, dialog, modal, node, panelSignal} from './controls.js';
import {fullscreen, inspect, leaveFullscreen, reflectFullscreen} from './inspect.js';
import {bindKeys, plain, reviewKey} from './keyboard.js';

// Use the rendered thumbnail's aspect ratio so orientation and saved crops
// count, but the letterboxing around an object-fit:contain image does not.
/** @param {HTMLImageElement} image */
function displayPixels(image) {
  const {clientWidth, clientHeight, naturalWidth, naturalHeight} = image;
  const longEdge = naturalWidth && naturalHeight
    ? Math.max(naturalWidth, naturalHeight) * Math.min(clientWidth / naturalWidth, clientHeight / naturalHeight)
    : Math.max(clientWidth, clientHeight);
  return longEdge * window.devicePixelRatio * (window.visualViewport?.scale || 1);
}

// The grid pauses its thumbnail queue behind the viewer. After the current
// image settles, warm at most two small previews. Never speculate on an
// original or hold decoded images across a different catalog or edit.
const warm = new Map(/** @type {[string,HTMLImageElement][]} */ ([]));
/** @param {string} url @param {string} key */
function take(url,key) {
  const cached = warm.get(url);
  if (!cached || cached.dataset.renderKey !== key || (cached.complete && !cached.naturalWidth)) return;
  warm.delete(url);
  return cached;
}
function release() {
  for (const image of warm.values()) image.removeAttribute('src');
  warm.clear();
}
dialog.addEventListener('close', release);

/** @param {Element|null} card @param {number} size @param {AbortSignal} signal */
function preload(card, size, signal) {
  if (!card || size > 1920) return;
  const timer = setTimeout(() => {
    if (signal.aborted || !dialog.open) return;
    release();
    for (const step of ['nextElementSibling','previousElementSibling']) {
      const adjacent = step === 'nextElementSibling' ? card.nextElementSibling : card.previousElementSibling;
      const source = adjacent?.querySelector('img')?.dataset.thumbnailSrc;
      if (!source || !adjacent?.matches('.lv-card:not([data-offline])')) continue;
      const url = source.split('thumbnail?')[0] + 'preview?size=' + size;
      const image = new Image();
      image.dataset.renderKey = new URL(source,location.href).searchParams.get('v') || '';
      image.fetchPriority = 'low';
      image.src = url;
      warm.set(url,image);
      void image.decode().catch(() => { if (warm.get(url) === image) warm.delete(url); });
    }
  }, 300);
  signal.addEventListener('abort', () => clearTimeout(timer), {once:true});
}

// Build the next frame offscreen so its title, pixels and controls move
// together. Arrow keys can still skip ahead while a thumbnail is in flight.
/** @param {number} id @param {HTMLImageElement} image @param {()=>void} shown @param {HTMLElement[]} elements */
function present(id, image, shown, ...elements) {
  const signal = panelSignal();
  const frame = document.createDocumentFragment();
  frame.append(...elements);
  function reveal() {
    if (signal.aborted || !dialog.open || !frame.firstChild) return;
    shown();
    dialog.dataset.photoId = String(id);
    modal.inert = false;
    modal.replaceChildren(frame);
    reflectFullscreen();
  }
  const previous = modal.querySelector('img.lv-large');
  if (previous instanceof HTMLImageElement && previous.naturalWidth && !(image.complete && image.naturalWidth)) {
    modal.inert = true;
    image.addEventListener('load', reveal, {once:true, signal});
    image.addEventListener('error', reveal, {once:true, signal});
    signal.addEventListener('abort', () => { modal.inert = false; }, {once:true});
  } else reveal();
  return reveal;
}

/** @param {AbortSignal} signal @param {()=>void} fit */
function watchDisplay(signal,fit) {
  function watchDensity() {
    const density = window.matchMedia('(resolution: ' + window.devicePixelRatio + 'dppx)');
    density.addEventListener('change', () => { watchDensity(); fit(); }, {once:true, signal});
  }
  watchDensity();
  window.addEventListener('resize', fit, {signal});
  window.visualViewport?.addEventListener('resize', fit, {signal});
}

/** @param {HTMLElement} stage @param {AbortSignal} signal */
function histogram(stage,signal) {
  const section = node('details','','lv-histogram');
  const canvas = node('canvas');
  canvas.width = 320;
  canvas.height = 100;
  canvas.setAttribute('role','img');
  const stats = node('small');
  section.append(node('summary','Histogram'),canvas,stats);
  function update() {
    if (!section.open) return;
    const image = stage.querySelector('img');
    const values = image && window.previewHistogram(image,canvas);
    canvas.hidden = !values;
    stats.textContent = values ? 'Near black ' + values.low + ' · Near channel limit ' + values.high :
      'Preview histogram unavailable.';
  }
  const observer = new MutationObserver(update);
  observer.observe(stage,{childList:true});
  signal.addEventListener('abort',() => observer.disconnect(),{once:true});
  stage.addEventListener('load',update,{capture:true,signal});
  stage.addEventListener('error',update,{capture:true,signal});
  section.addEventListener('toggle',update,{signal});
  return section;
}

/** @param {AbortSignal} signal @param {()=>HTMLImageElement} current
 * @param {Map<number,HTMLImageElement>} pending @param {()=>void} fit */
function watchImage(signal,current,pending,fit) {
  watchDisplay(signal,fit);
  signal.addEventListener('abort', () => {
    const image = current();
    if (!image.complete) image.removeAttribute('src');
    for (const next of pending.values()) next.removeAttribute('src');
  }, {once:true});
  current().addEventListener('load', fit, {signal});
  current().addEventListener('error', fit, {signal});
}

/**
 * @param {{id:number, buttons:HTMLElement, base:string, card:Element|null, filename?:string,
 *   full:boolean, review:import('./keyboard.js').Review, shown:()=>void}} options
 */
export function showPhoto({id, buttons, base, card, filename = '', full, review, shown}) {
  const signal = panelSignal();
  const title = node('div','','lv-photo-title');
  title.append(node('h2',filename));
  let image = node('img','','lv-large');
  image.alt = filename;
  const stage = node('div','','lv-stage');
  stage.append(image);
  const zoom = inspect(stage, buttons, fit);
  const status = node('small');
  status.setAttribute('role', 'status');
  /** @type {Map<number, HTMLImageElement>} */
  const pending = new Map();
  let displayed = 0;
  let key = '';
  const failed = new Set(/** @type {number[]} */ ([]));
  const retry = button('Retry image', () => {
    retry.hidden = true;
    return load(Math.max(...failed));
  });
  retry.hidden = true;
  /** @type {number[]} */ let sizes = [];
  let offline = true;
  function highest() { return Math.max(displayed, ...pending.keys()); }
  function updateRetry() {
    // A decoded fallback still leaves the sharper request available for retry.
    const target = Math.max(0,...failed);
    retry.hidden = target <= highest();
    status.textContent = retry.hidden ? '' : target === Infinity ? 'Original unavailable' : 'Higher resolution unavailable';
  }
  buttons.append(status,retry);

  // Keep the last good image visible until the new pixels are decoded. A
  // late preview must never replace a sharper image or the next photo.
  /** @param {number} size */
  async function load(size) {
    if (signal.aborted || size <= highest()) return;
    const url = base + (size === Infinity ? 'original' : 'preview?size=' + size);
    const next = take(url,key) || new Image();
    pending.set(size, next);
    next.alt = image.alt;
    next.className = image.className;
    if (!next.src) next.src = url;
    const timer = setTimeout(() => {
      if (signal.aborted || size !== highest()) return;
      status.textContent = size === Infinity ? 'Loading full resolution…' : 'Loading preview…';
    }, 250);
    const decoded = await next.decode().then(() => true, () => false);
    clearTimeout(timer);
    pending.delete(size);
    if (signal.aborted || displayed >= size) return;
    if (decoded) {
      if (!displayed && !offline && sizes[0]) preload(card,sizes[0],signal);
      image.replaceWith(next);
      image = next;
      displayed = size;
      zoom.paint();
      failed.delete(size);
      if (size === highest()) updateRetry();
      return;
    }
    if (size < highest()) return;
    failed.add(size);
    const fallback = sizes[0];
    if (!highest() && fallback && size !== fallback) return load(fallback);
    updateRetry();
  }

  function fit() {
    if (!image.src || !image.complete || !image.clientWidth || !image.clientHeight) return;
    zoom.paint();
    const needed = displayPixels(image) * zoom.factor();
    const size = sizes.find(edge => edge >= needed) ?? (offline ? sizes.at(-1) : Infinity);
    if (size && !failed.has(size)) void load(size);
  }

  watchImage(signal,()=>image,pending,fit);
  const thumb = card?.querySelector('img');
  const url = thumb?.dataset.thumbnailSrc;
  if (url) image.src = thumb.naturalWidth ? thumb.currentSrc : url;
  const reveal = present(id, image, shown, title, stage, buttons, histogram(stage,signal));
  viewerKeys(id, buttons, full, review, zoom.key);

  // The grid can supply the first frame. Only the detail response knows
  // which preview sizes are available offline and whether the edit changed.
  /** @param {string} name @param {number[]} previews @param {boolean} missing @param {string} renderKey */
  function resolve(name, previews, missing, renderKey) {
    image.alt = name;
    key = renderKey;
    sizes = previews;
    offline = missing;
    if (!offline) status.before(button('Full resolution', () => load(Infinity)));
    const source = base + 'thumbnail?v=' + encodeURIComponent(renderKey);
    if (source !== url) image.src = source;
    else fit();
  }
  return {title, reveal, resolve};
}

/**
 * @param {number} id
 * @param {HTMLElement} buttons
 * @param {boolean} full
 * @param {import('./keyboard.js').Review} review
 * @param {(event:KeyboardEvent)=>boolean} zoomKey
 */
function viewerKeys(id, buttons, full, review, zoomKey) {
  const signal = panelSignal();
  if (full && !dialog.classList.contains('lv-fullscreen')) fullscreen();
  signal.addEventListener('abort', () => {
    delete dialog.dataset.photoId;
    // Navigating to another photo replaces the panel in the same task.
    queueMicrotask(() => { if (!dialog.dataset.photoId && !modal.inert) leaveFullscreen(); });
  }, {once:true});
  bindKeys(signal, true, event => {
    if (!modal.inert && zoomKey(event)) return true;
    const edit = reviewKey(event);
    if (edit) {
      if (!modal.inert && !event.repeat) review([id],edit);
      return true;
    }
    if (!plain(event) || event.shiftKey) return false;
    if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
      const selector = event.key === 'ArrowLeft' ? '.lv-previous' : '.lv-next';
      const control = buttons.querySelector(selector);
      if (control instanceof HTMLButtonElement) control.click();
    } else if (event.key === 'f' && !event.repeat) fullscreen();
    else if (event.key === 'i' && !modal.inert && !event.repeat) {
      const control = buttons.querySelector('.lv-inspect');
      if (control instanceof HTMLButtonElement) control.click();
    }
    else if (event.key === 'g') dialog.close();
    else return false;
    return true;
  });
}
