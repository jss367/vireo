import {button, dialog, modal, node, panelSignal} from './controls.js';
import {fullscreen, inspect, leaveFullscreen, reflectFullscreen, toggleControls} from './inspect.js';
import {bindKeys, matches, plain, reviewKey} from './keyboard.js';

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
/** @param {number} size @param {string} key */
function previewPath(size,key) {
  return 'preview?size=' + size + '&v=' + encodeURIComponent(key);
}

/** @param {string} url */
function take(url) {
  const cached = warm.get(url);
  if (!cached || (cached.complete && !cached.naturalWidth)) return;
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
      const key = new URL(source,location.href).searchParams.get('v') || '';
      const url = source.split('thumbnail?')[0] + previewPath(size,key);
      const image = new Image();
      image.fetchPriority = 'low';
      image.src = url;
      warm.set(url,image);
      void image.decode().catch(() => { if (warm.get(url) === image) warm.delete(url); });
    }
  }, 300);
  signal.addEventListener('abort', () => clearTimeout(timer), {once:true});
}

// Keep one previous image for 1:1 comparisons. Match the catalog, photo
// and fresh edit version in the URL. On a quick reversal the requested
// original can still be the one on screen.
/** @type {HTMLImageElement|undefined} */
let lastImage;
dialog.addEventListener('close', () => {
  if (dialog.open) return;
  lastImage?.removeAttribute('src');
  lastImage = undefined;
  const current = modal.querySelector('.lv-stage img.lv-large');
  if (current) {
    current.removeAttribute('src');
    modal.replaceChildren();
  }
});
/** @param {string} url */
function recentOriginal(url) {
  for (const image of [lastImage, modal.querySelector('img.lv-large')]) {
    if (image instanceof HTMLImageElement && image.getAttribute('src') === url &&
        image.complete && image.naturalWidth) return image;
  }
}

// Build the next frame offscreen so its title, pixels and controls move
// together. At locked 1:1 wait for the original instead of a fitted thumbnail.
/** @param {number} id @param {HTMLImageElement} image @param {boolean} actual
 * @param {()=>void} shown @param {HTMLElement[]} elements */
function present(id, image, actual, shown, ...elements) {
  const signal = panelSignal();
  const frame = document.createDocumentFragment();
  frame.append(...elements);
  const loading = node('small', '', 'lv-switching');
  let delay = 0;
  function stopLoading() {
    clearTimeout(delay);
    loading.remove();
  }
  function reveal() {
    if (signal.aborted || !dialog.open || !frame.firstChild) return;
    stopLoading();
    // A detached panel can outlive its turn in the cache. Drop its image
    // source unless a quick reversal has just moved it into the new frame.
    if (lastImage && !frame.contains(lastImage)) lastImage.removeAttribute('src');
    lastImage = undefined;
    const outgoing = modal.querySelector('img.lv-large');
    if (actual && outgoing instanceof HTMLImageElement) {
      outgoing.remove();
      lastImage = outgoing;
    }
    shown();
    dialog.dataset.photoId = String(id);
    modal.inert = false;
    modal.replaceChildren(frame);
    // An image that failed while its frame waited offscreen sent its error
    // nowhere the page heard, so it still needs its unavailable words.
    const large = modal.querySelector('img.lv-large');
    if (large instanceof HTMLImageElement) window.VireoPhotoFallback.settle(large);
    reflectFullscreen();
    // Opening the dialog puts focus on its close button, where Space or
    // Enter would close the photo. The photo's keys work wherever focus is,
    // so hold focus on the photo, which neither key activates.
    const stage = modal.querySelector('.lv-stage');
    if (stage instanceof HTMLElement && !modal.contains(document.activeElement)) stage.focus({preventScroll:true});
  }
  const previous = modal.querySelector('img.lv-large');
  if (previous instanceof HTMLImageElement && previous.naturalWidth && (actual || !(image.complete && image.naturalWidth))) {
    modal.inert = true;
    if (actual) {
      loading.setAttribute('role','status');
      modal.before(loading);
      delay = window.setTimeout(() => {
        if (loading.isConnected) loading.textContent = image.alt ? 'Loading ' + image.alt + '…' : 'Loading photo…';
      }, 250);
    } else {
      image.addEventListener('load', reveal, {once:true, signal});
      image.addEventListener('error', reveal, {once:true, signal});
    }
    signal.addEventListener('abort', () => { stopLoading(); modal.inert = false; }, {once:true});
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
export function histogram(stage,signal) {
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
    if (image && !image.complete) {
      canvas.hidden = true;
      stats.textContent = 'Loading preview…';
      return;
    }
    const values = image && window.previewHistogram(image,canvas);
    canvas.hidden = !values;
    stats.textContent = values ? 'Near black ' + values.low + ' · Near channel limit ' + values.high :
      'Preview histogram unavailable.';
  }
  const observer = new MutationObserver(update);
  observer.observe(stage,{childList:true,subtree:true,attributes:true,attributeFilter:['src']});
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
 * The line beside the zoom controls. It names a load in progress or a failed
 * one. 1:1 promises the original's own pixels, so it also says when 1:1 shows
 * something else.
 * @param {{zoom:{factor():number, enlarged():boolean}, pending:Map<number,HTMLImageElement>,
 *   failed:Set<number>, slow:Set<number>, load:(size:number)=>unknown}} parts
 * @param {()=>{displayed:number, offline:boolean, known:boolean}} shown
 */
function loadStatus({zoom, pending, failed, slow, load}, shown) {
  const status = node('small');
  status.setAttribute('role', 'status');
  const retry = button('Retry image', () => {
    retry.hidden = true;
    return load(Math.max(...failed));
  });
  retry.hidden = true;
  /** @param {number} displayed @param {boolean} offline */
  function standIn(displayed, offline) {
    if (offline) {
      return displayed ? 'Original offline. 1:1 shows the cached ' + displayed.toLocaleString() + ' px preview.' :
        'Original offline. 1:1 shows the thumbnail.';
    }
    return displayed === Infinity && zoom.enlarged() ? 'This photo is smaller than the window, so 1:1 shows it enlarged.' : '';
  }
  function report() {
    const {displayed, offline, known} = shown();
    // A decoded fallback still leaves the sharper request available for retry.
    const target = Math.max(0,...failed);
    const waiting = Math.max(displayed, ...pending.keys());
    retry.hidden = target <= waiting;
    const text = !retry.hidden ? (target === Infinity ? 'Original unavailable' : 'Higher resolution unavailable') :
      pending.size ? (!slow.has(waiting) ? '' : waiting === Infinity ? 'Loading full resolution…' : 'Loading preview…') :
        known && zoom.factor() === Infinity ? standIn(displayed, offline) : '';
    if (status.textContent !== text) status.textContent = text;
  }
  return {status, retry, report};
}

/** @param {HTMLImageElement} image @param {AbortSignal} signal @param {()=>void} slow */
async function decode(image, signal, slow) {
  const timer = setTimeout(() => { if (!signal.aborted) slow(); }, 250);
  const decoded = await image.decode().then(() => true, () => false);
  clearTimeout(timer);
  return decoded;
}

/** @param {string} filename */
function photoStage(filename) {
  const title = node('div','','lv-photo-title');
  title.append(node('h2',filename));
  const image = node('img','','lv-large');
  image.alt = filename;
  const stage = node('div','','lv-stage');
  // A photo with nothing cached shows words, not the browser's broken-image icon.
  stage.dataset.photoFallback = '';
  stage.tabIndex = -1;
  stage.append(image);
  return {title, stage, image};
}

/**
 * @param {{id:number, buttons:HTMLElement, base:string, card:Element|null, filename?:string,
 *   full:boolean, review:import('./keyboard.js').Review, shown:()=>void}} options
 */
export function showPhoto({id, buttons, base, card, filename = '', full, review, shown}) {
  const signal = panelSignal();
  const {title, stage, image: initial} = photoStage(filename);
  let image = initial;
  /** @type {Map<number, HTMLImageElement>} */ const pending = new Map();
  let displayed = 0;
  let key = '';
  const failed = new Set(/** @type {number[]} */ ([]));
  /** @type {number[]} */ let sizes = [];
  let offline = true, known = false;
  // Requests that have run long enough to mention, or that 1:1 is waiting on.
  const slow = new Set(/** @type {number[]} */ ([]));
  const zoom = inspect(stage, buttons, fit, () => displayed === Infinity || (known && offline) || failed.has(Infinity));
  function highest() { return Math.max(displayed, ...pending.keys()); }
  const {status, retry, report} = loadStatus({zoom, pending, failed, slow, load}, () => ({displayed, offline, known}));
  buttons.append(status,retry);

  // Keep the last good image visible until the new pixels are decoded. A
  // late preview must never replace a sharper image or the next photo.
  /** @param {number} size */
  async function load(size) {
    if (signal.aborted || size <= highest()) return;
    const url = base + (size === Infinity ? 'original?v=' + encodeURIComponent(key) : previewPath(size,key));
    const oneToOne = size === Infinity && zoom.factor() === Infinity;
    const cached = oneToOne && recentOriginal(url);
    const next = cached || take(url) || new Image();
    pending.set(size, next);
    next.alt = image.alt;
    next.className = image.className;
    if (!next.src) next.src = url;
    // At 1:1 the image on screen is a stand-in until the original arrives.
    if (oneToOne) slow.add(size);
    if (!cached) report();
    const decoded = !!cached || await decode(next, signal, () => { slow.add(size); report(); });
    pending.delete(size);
    slow.delete(size);
    if (signal.aborted || displayed >= size) return;
    if (decoded) {
      if (!cached && !displayed && !offline && sizes[0]) preload(card,sizes[0],signal);
      if (size !== Infinity) next.style.transform = image.style.transform;
      image.replaceWith(next);
      image = next;
      displayed = size;
      reveal();
      zoom.paint();
      failed.delete(size);
      report();
      return;
    }
    if (size < highest()) return;
    failed.add(size);
    // During a locked step, keep the outgoing original and its title together
    // until a usable preview arrives or the last fallback has also failed.
    const fallback = sizes[0];
    if (!highest() && fallback && size !== fallback) return load(fallback);
    reveal();
    zoom.paint();
    report();
  }

  function fit() {
    if (!image.src || !image.complete || !image.clientWidth || !image.clientHeight) return;
    zoom.paint();
    const needed = displayPixels(image) * zoom.factor();
    const size = sizes.find(edge => edge >= needed) ?? (offline ? sizes.at(-1) : Infinity);
    if (size && !failed.has(size)) void load(size);
    report();
  }

  watchImage(signal,()=>image,pending,fit);
  const thumb = card?.querySelector('img');
  const url = thumb?.dataset.thumbnailSrc;
  if (url) image.src = thumb.naturalWidth ? thumb.currentSrc : url;
  const actual = zoom.factor() === Infinity;
  const reveal = present(id, image, actual, shown, title, stage, buttons, histogram(stage,signal));
  viewerKeys(id, buttons, full, review, zoom.key);

  // The grid can supply the first frame. Only the detail response knows
  // which preview sizes are available offline and whether the edit changed.
  /** @param {string} name @param {number[]} previews @param {boolean} missing @param {string} renderKey */
  function resolve(name, previews, missing, renderKey) {
    image.alt = name;
    key = renderKey;
    sizes = previews;
    offline = missing;
    known = true;
    const source = base + 'thumbnail?v=' + encodeURIComponent(renderKey);
    if (source !== url) image.src = source;
    if (actual) {
      const size = offline ? sizes.at(-1) : Infinity;
      if (size) return void load(size);
      reveal();
    }
    if (source === url || actual) fit();
  }
  return {title, status, reveal, resolve};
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
  if (full) fullscreen(true);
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
    if (matches(event,'toggle_ui') && dialog.classList.contains('lv-fullscreen')) {
      if (!event.repeat) toggleControls();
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
