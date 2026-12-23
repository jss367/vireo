import {button, node, panelSignal} from './controls.js';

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

/**
 * @param {HTMLImageElement} image
 * @param {HTMLElement} buttons
 * @param {string} base
 * @param {number[]} sizes Ordered Classic Browse preview sizes, or just the cached sizes offline.
 * @param {boolean} offline
 * @param {string} renderKey
 */
export function showPhoto(image, buttons, base, sizes, offline, renderKey) {
  const signal = panelSignal();
  const status = node('small');
  status.setAttribute('role', 'status');
  /** @type {Map<number, HTMLImageElement>} */
  const pending = new Map();
  let displayed = 0;
  function highest() { return Math.max(displayed, ...pending.keys()); }
  if (!offline) buttons.append(button('Full resolution', () => load(Infinity)));
  buttons.append(status);

  // Keep the last good image visible until the new pixels are decoded. A
  // late preview must never replace a sharper image or the next photo.
  /** @param {number} size */
  async function load(size) {
    if (signal.aborted || size <= highest()) return;
    const next = new Image();
    pending.set(size, next);
    next.alt = image.alt;
    next.className = image.className;
    next.src = base + (size === Infinity ? 'original' : 'preview?size=' + size);
    const timer = setTimeout(() => {
      if (signal.aborted || size !== highest()) return;
      status.textContent = size === Infinity ? 'Loading full resolution…' : 'Loading preview…';
    }, 250);
    const decoded = await next.decode().then(() => true, () => false);
    clearTimeout(timer);
    pending.delete(size);
    if (signal.aborted || displayed >= size) return;
    if (decoded) {
      image.replaceWith(next);
      image = next;
      displayed = size;
      if (size === highest()) status.textContent = '';
      return;
    }
    if (size < highest()) return;
    const fallback = sizes[0];
    if (!highest() && fallback && size !== fallback) return load(fallback);
    status.textContent = size === Infinity ? 'Original unavailable' : 'Higher resolution unavailable';
  }

  function fit() {
    if (!image.complete || !image.clientWidth || !image.clientHeight) return;
    const needed = displayPixels(image);
    const size = sizes.find(edge => edge >= needed) ?? (offline ? sizes.at(-1) : Infinity);
    if (size) void load(size);
  }

  function watchDensity() {
    const density = window.matchMedia('(resolution: ' + window.devicePixelRatio + 'dppx)');
    density.addEventListener('change', () => { watchDensity(); fit(); }, {once:true, signal});
  }
  watchDensity();
  window.addEventListener('resize', fit, {signal});
  window.visualViewport?.addEventListener('resize', fit, {signal});
  signal.addEventListener('abort', () => {
    for (const next of pending.values()) next.removeAttribute('src');
  }, {once:true});
  image.addEventListener('load', fit, {once:true, signal});
  image.addEventListener('error', fit, {once:true, signal});
  image.src = base + 'thumbnail?v=' + encodeURIComponent(renderKey);
}
