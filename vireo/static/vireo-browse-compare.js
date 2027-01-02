/* Comparison overlay controller. Selection and photo lookup belong to the
 * browse page; navigation, zoom, requests and event listeners belong here.
 * Each instance owns its state: create() builds one record, never hands it
 * out, and passes it to the functions below. destroy() releases listeners and
 * pending work.
 */
(function(root) {
  'use strict';
  /** @param {ComparePhoto} photo */
  function browseCompareMeta(photo) {
    var parts = [];
    if (photo.width && photo.height) parts.push(photo.width + ' × ' + photo.height);
    if (photo.timestamp) parts.push(window.VireoTime.captureDateTime(photo.timestamp));
    if (photo.rating != null && photo.rating > 0) parts.push(photo.rating + ' star' + (photo.rating === 1 ? '' : 's'));
    if (photo.sharpness != null) parts.push('sharpness ' + Math.round(photo.sharpness));
    if (photo.flag && photo.flag !== 'none') parts.push(photo.flag);
    return parts.join(' · ');
  }

  /** @param {Document} document @param {ComparePane} prefix */
  function browseCompareElements(document, prefix) {
    return {
      wrap: document.getElementById('browseCompareWrap' + prefix),
      img: /** @type {HTMLImageElement | null} */ (document.getElementById('browseCompareImg' + prefix)),
      badge: document.getElementById('browseCompareZoom' + prefix)
    };
  }


  // Add a listener the comparison removes when it closes.
  /** @template {keyof GlobalEventHandlersEventMap} T @param {CompareContext} compare @param {Pick<EventTarget, 'addEventListener' | 'removeEventListener'>} target @param {T} type @param {(event: GlobalEventHandlersEventMap[T]) => void} callback @param {AddEventListenerOptions} [listenerOptions] */
  function listen(compare, target, type, callback, listenerOptions) {
    /** @type {EventListener} */
    var listener = function(event) { callback(/** @type {GlobalEventHandlersEventMap[T]} */ (event)); };
    target.addEventListener(type, listener, listenerOptions);
    compare.listeners.push(function() { target.removeEventListener(type, listener, listenerOptions); });
  }

  function releaseOriginalProbes(/** @type {CompareContext} */ compare) {
    Object.values(compare.originalProbes).forEach(function(probe) {
      probe.onload = null;
      probe.onerror = null;
    });
    compare.originalProbes = {};
  }

  function isBrowseCompareOpen(/** @type {CompareContext} */ compare) {
    var overlay = compare.document.getElementById('browseCompareOverlay');
    return !!(overlay && overlay.classList.contains('active'));
  }

  /** @param {number[]} ids */
  function openBrowseCompare(/** @type {CompareContext} */ compare, ids) {
    if (ids.length < 2) {
      compare.options.showToast('Select at least two photos to compare.', 'error');
      return;
    }
    compare.ids = ids.slice();
    compare.offset = 0;

    var overlay = compare.document.getElementById('browseCompareOverlay');
    if (!overlay) return;
    var alreadyOpen = overlay.classList.contains('active');
    if (alreadyOpen && compare.escToken && compare.keymap) {
      compare.keymap.popEsc(compare.escToken);
      compare.escToken = null;
    }
    if (compare.keymap) {
      compare.escToken = compare.keymap.pushEsc(function() { closeBrowseCompare(compare); });
      if (!alreadyOpen) compare.keymap.lockBodyScroll();
    }
    overlay.classList.add('active');
    overlay.toggleAttribute('data-linked', !!compare.options.syncZoom);
    if (!alreadyOpen) installBrowseCompareZoomHandlers(compare);
    if (!alreadyOpen || !compare.options.preserveZoom) resetBrowseCompareViews(compare);
    return renderBrowseCompare(compare);
  }

  /** @param {Event} [e] */
  function closeBrowseCompare(/** @type {CompareContext} */ compare, e) {
    if (e) {
      e.stopPropagation();
      if (e.target instanceof Element && e.currentTarget && e.target !== e.currentTarget && !e.target.classList.contains('browse-compare-close')) {
        return;
      }
    }
    var overlay = compare.document.getElementById('browseCompareOverlay');
    var wasOpen = overlay && overlay.classList.contains('active');
    if (overlay) overlay.classList.remove('active');
    ++compare.seq;
    compare.pointer = null;
    releaseOriginalProbes(compare);
    compare.listeners.splice(0).forEach(function(remove) { remove(); });
    if (compare.escToken && compare.keymap) {
      compare.keymap.popEsc(compare.escToken);
      compare.escToken = null;
    }
    if (wasOpen && compare.keymap) compare.keymap.unlockBodyScroll();
  }

  /** @param {number} delta */
  function browseCompareStep(/** @type {CompareContext} */ compare, delta) {
    if (!isBrowseCompareOpen(compare)) return;
    var maxOffset = Math.max(0, compare.ids.length - 2);
    var next = Math.max(0, Math.min(maxOffset, compare.offset + delta));
    if (next === compare.offset) return;
    compare.offset = next;
    if (!compare.options.preserveZoom) resetBrowseCompareViews(compare);
    return renderBrowseCompare(compare);
  }

  function fitView() {
    return {zoom: 1, native: false, x: 0, y: 0};
  }

  /** @param {CompareView} view */
  function atFit(view) {
    return !view.native && view.zoom <= 1.001;
  }

  /**
   * The original can be cropped or rotated. Only its decoded dimensions
   * establish 1:1. Use the catalog size to position the preview while waiting.
   * @param {CompareContext} compare @param {ComparePane} prefix
   */
  function paneGeometry(compare, prefix) {
    const {wrap, img, badge} = browseCompareElements(compare.document, prefix);
    if (!wrap || !img) return null;
    const view = compare.views[prefix];
    // clientWidth rounds half-pixel pane widths. At 400% that can shift a
    // detail by dozens of source pixels on a large original.
    const style = getComputedStyle(img);
    const width = parseFloat(style.width) || 1;
    const height = parseFloat(style.height) || 1;
    const loaded = img.dataset.originalLoaded === 'true' && img.complete && img.naturalWidth > 0;
    const dpr = compare.document.defaultView?.devicePixelRatio || 1;
    const longEdge = loaded ? Math.max(img.naturalWidth, img.naturalHeight) : Number(img.dataset.longEdge);
    // Fit never enlarges a small original past actual size on a Retina screen.
    const actual = longEdge ? longEdge / (Math.max(width, height) * dpr) : 2;
    const native = Math.max(1, actual);
    const scale = view.native ? view.zoom * native : view.zoom;
    const pixels = loaded && compare.options.syncZoom;
    const w = pixels ? img.naturalWidth / dpr * (scale / native) : width * scale;
    const h = pixels ? img.naturalHeight / dpr * (scale / native) : height * scale;
    const maxX = Math.max(0, (w - wrap.clientWidth) / 2);
    const maxY = Math.max(0, (h - wrap.clientHeight) / 2);
    return {
      wrap, img, badge, loaded, native, scale, w, h, width, height,
      get panX() { return Math.max(-maxX, Math.min(maxX, view.x * w)); },
      get panY() { return Math.max(-maxY, Math.min(maxY, view.y * h)); },
    };
  }

  /** @typedef {NonNullable<ReturnType<typeof paneGeometry>>} Geometry */

  /** @param {CompareContext} compare @param {ComparePane} prefix @param {Geometry} pane */
  function zoomLabel(compare, prefix, pane) {
    if (atFit(compare.views[prefix])) return 'Fit';
    if (!compare.options.syncZoom) return Math.round(pane.scale * 100) + '%';
    if (pane.img.dataset.originalLoaded === 'failed') return 'Preview only';
    if (!pane.loaded) return 'Loading original…';
    return Math.round(pane.scale / pane.native * 100) + '%';
  }

  /** @param {CompareContext} compare @param {Geometry} pane @param {string} label */
  function updateZoomControls(compare, pane, label) {
    const controls = compare.document.getElementById('browseCompareZoomControls');
    const slider = controls?.querySelector('input');
    if (!controls || !slider) return;
    const view = compare.views.A;
    // Logarithmic travel gives the same space to each doubling of detail.
    const max = pane.native * 4;
    slider.value = String(Math.round(1000 * Math.log(Math.max(1, pane.scale)) / Math.log(max)));
    slider.style.setProperty('--progress', slider.valueAsNumber / 10 + '%');
    slider.setAttribute('aria-valuetext', label);
    controls.querySelectorAll('button[data-zoom]').forEach(button => {
      const stop = Number(button.getAttribute('data-zoom'));
      const pressed = stop ? !atFit(view) && Math.abs(pane.scale / pane.native - stop) < .001 : atFit(view);
      button.setAttribute('aria-pressed', String(pressed));
    });
  }

  /** @param {CompareContext} compare @param {ComparePane} prefix */
  function applyBrowseCompareView(compare, prefix) {
    const pane = paneGeometry(compare, prefix);
    if (!pane) return;
    const {wrap, badge} = pane;
    const label = zoomLabel(compare, prefix, pane);
    transformPhoto(pane);
    wrap.classList.toggle('zoomed', !atFit(compare.views[prefix]));
    if (badge && badge.textContent !== label) badge.textContent = label;
    if (prefix === 'A' && compare.options.syncZoom) updateZoomControls(compare, pane, label);
  }

  /** @param {Geometry} pane */
  function transformPhoto(pane) {
    const {img, panX, panY, w, h, width, height} = pane;
    img.style.transform = `translate(${panX}px, ${panY}px) scale(${w / width}, ${h / height})`;
  }

  /** @param {CompareContext} compare @param {ComparePane} prefix */
  function paintZoom(compare, prefix) {
    applyBrowseCompareView(compare, prefix);
    if (compare.options.syncZoom) applyBrowseCompareView(compare, prefix === 'A' ? 'B' : 'A');
  }

  /** @param {ComparePane} prefix */
  function ensureBrowseCompareOriginal(/** @type {CompareContext} */ compare, prefix) {
    var els = browseCompareElements(compare.document, prefix);
    const image = els.img;
    if (!image || !image.dataset.photoId) return;
    var loadState = image.dataset.originalLoaded;
    if (loadState === 'true' || loadState === 'loading' || loadState === 'failed') return;
    var photoId = image.dataset.photoId;
    var seq = compare.seq;
    image.dataset.originalLoaded = 'loading';
    var original = new compare.window.Image();
    compare.originalProbes[prefix] = original;
    original.onload = function() {
      if (seq !== compare.seq || compare.originalProbes[prefix] !== original || image.dataset.photoId !== photoId || !isBrowseCompareOpen(compare)) return;
      image.dataset.originalLoaded = 'true';
      image.src = original.src;
      delete compare.originalProbes[prefix];
    };
    original.onerror = function() {
      if (seq !== compare.seq || compare.originalProbes[prefix] !== original || image.dataset.photoId !== photoId || !isBrowseCompareOpen(compare)) return;
      image.dataset.originalLoaded = 'failed';
      delete compare.originalProbes[prefix];
      applyBrowseCompareView(compare, prefix);
    };
    original.src = '/photos/' + photoId + '/original';
  }

  /**
   * Share the relative position in the photo. Clamp each rendering
   * separately so a smaller frame can't pull its partner off the detail
   * the photographer is following.
   * @param {CompareContext} compare @param {ComparePane} prefix
   * @param {number} zoom @param {boolean} native @param {MouseEvent} [event]
   */
  function setBrowseCompareZoom(compare, prefix, zoom, native, event) {
    const view = compare.views[prefix];
    const pane = paneGeometry(compare, prefix);
    if (!pane) return;
    if (!native && zoom <= 1.001) {
      Object.assign(view, fitView());
    } else {
      if (event) {
        const scale = native ? zoom * pane.native : zoom;
        const rect = pane.wrap.getBoundingClientRect();
        const dx = event.clientX - (rect.left + rect.width / 2);
        const dy = event.clientY - (rect.top + rect.height / 2);
        // Center a clicked detail even before the original size is known.
        // The wheel keeps the pixel under the cursor stationary.
        const shift = event.type === 'click' ? -1 : pane.scale / scale - 1;
        view.x = (pane.panX + dx * shift) / pane.w;
        view.y = (pane.panY + dy * shift) / pane.h;
      }
      view.zoom = zoom;
      view.native = native;
      ensureBrowseCompareOriginal(compare, prefix);
      if (compare.options.syncZoom) ensureBrowseCompareOriginal(compare, prefix === 'A' ? 'B' : 'A');
    }
    paintZoom(compare, prefix);
  }

  /** @param {CompareContext} compare @param {ComparePane} prefix @param {Geometry} pane
   * @param {number} scale @param {MouseEvent} [event] */
  function continuousZoom(compare, prefix, pane, scale, event) {
    const linked = compare.options.syncZoom;
    const max = linked ? pane.native * 4 : 8;
    scale = Math.max(1, Math.min(max, scale));
    const native = !!linked && scale > 1.001 && (pane.loaded || compare.views[prefix].native || scale === max);
    setBrowseCompareZoom(compare, prefix, native ? scale / pane.native : scale, native, event);
  }

  function resetBrowseCompareViews(/** @type {CompareContext} */ compare) {
    Object.assign(compare.views.A, fitView());
    Object.assign(compare.views.B, fitView());
    applyBrowseCompareView(compare, 'A');
    applyBrowseCompareView(compare, 'B');
  }

  /** @param {Event} e @returns {ComparePane | null} */
  function browseComparePaneFromEvent(e) {
    var wrap = e.target instanceof Element ? e.target.closest('.browse-compare-image-wrap') : null;
    var pane = wrap && wrap.getAttribute('data-pane');
    return pane === 'A' || pane === 'B' ? pane : null;
  }

  /** @param {CompareContext} compare */
  function bindLinkedZoom(compare) {
    const doc = compare.document;
    const controls = doc.getElementById('browseCompareZoomControls');
    const slider = controls?.querySelector('input');
    if (controls && slider) {
      controls.hidden = false;
      listen(compare, controls, 'click', e => {
        const button = e.target instanceof Element && e.target.closest('button[data-zoom]');
        if (!button) return;
        const stop = Number(button.getAttribute('data-zoom'));
        setBrowseCompareZoom(compare, 'A', stop, stop !== 0);
      });
      listen(compare, slider, 'input', () => {
        const pane = paneGeometry(compare, 'A');
        if (pane) continuousZoom(compare, 'A', pane, Math.pow(pane.native * 4, slider.valueAsNumber / 1000));
      });
    }
    for (const prefix of /** @type {const} */ (['A', 'B'])) {
      const {wrap, img} = browseCompareElements(doc, prefix);
      if (!wrap || !img) continue;
      wrap.title = 'Click for 1:1 or Fit. Scroll to zoom, drag to pan both photos.';
      listen(compare, img, 'load', () => {
        const view = compare.views[prefix];
        // A scroll before decode starts as a multiple of Fit. Once we
        // know the original, retain its pixel scale across frames too.
        if (!view.native && !atFit(view)) {
          const pane = paneGeometry(compare, prefix);
          if (pane?.loaded) {
            view.zoom = Math.min(4, pane.scale / pane.native);
            view.native = true;
          }
        }
        paintZoom(compare, prefix);
      });
      listen(compare, wrap, 'click', e => {
        if (compare.dragged || e.button !== 0 || e.ctrlKey || e.metaKey) return;
        // The first click goes straight to 1:1. A second click in a double
        // click goes on to 200%, unless the first click returned to Fit.
        if (e.detail === 2) {
          if (!atFit(compare.views[prefix])) setBrowseCompareZoom(compare, prefix, 2, true);
        } else if (e.detail < 2) {
          setBrowseCompareZoom(compare, prefix, 1, atFit(compare.views[prefix]), e);
        }
      });
    }
  }

  function installBrowseCompareZoomHandlers(/** @type {CompareContext} */ compare) {
    if (compare.options.syncZoom) bindLinkedZoom(compare);
    listen(compare, compare.document, 'wheel', function(e) {
      const prefix = browseComparePaneFromEvent(e);
      if (!prefix) return;
      const pane = paneGeometry(compare, prefix);
      if (!pane) return;
      e.preventDefault();
      const factor = Math.exp(-e.deltaY * (e.ctrlKey ? 0.02 : 0.0015));
      continuousZoom(compare, prefix, pane, pane.scale * factor, e);
    }, { passive: false });

    if (!compare.options.syncZoom) listen(compare, compare.document, 'dblclick', function(e) {
      const prefix = browseComparePaneFromEvent(e);
      if (!prefix) return;
      e.preventDefault();
      setBrowseCompareZoom(compare, prefix, atFit(compare.views[prefix]) ? 2 : 1, false, e);
    });

    listen(compare, compare.document, 'pointerdown', function(e) {
      if (e.button !== 0) return;
      compare.dragged = false;
      const prefix = browseComparePaneFromEvent(e);
      if (!prefix || atFit(compare.views[prefix])) return;
      const pane = paneGeometry(compare, prefix);
      if (!pane) return;
      compare.pointer = {
        pointerId: e.pointerId, prefix, startX: e.clientX, startY: e.clientY,
        x: pane.panX / pane.w, y: pane.panY / pane.h
      };
      if (e.target instanceof Element && e.target.setPointerCapture) e.target.setPointerCapture(e.pointerId);
      e.preventDefault();
    });

    listen(compare, compare.document, 'pointermove', function(e) {
      const drag = compare.pointer;
      if (!drag || drag.pointerId !== e.pointerId) return;
      const dx = e.clientX - drag.startX, dy = e.clientY - drag.startY;
      if (!compare.dragged && Math.hypot(dx, dy) < 3) return;
      compare.dragged = true;
      const pane = paneGeometry(compare, drag.prefix);
      if (!pane) return;
      const view = compare.views[drag.prefix];
      view.x = drag.x + dx / pane.w;
      view.y = drag.y + dy / pane.h;
      // Keep the slider, badges and layout out of the drag loop.
      const peer = compare.options.syncZoom && paneGeometry(compare, drag.prefix === 'A' ? 'B' : 'A');
      transformPhoto(pane);
      if (peer) transformPhoto(peer);
      e.preventDefault();
    });

    /** @param {PointerEvent} e */
    function stopBrowseComparePan(e) {
      if (compare.pointer && (e.pointerId == null || compare.pointer.pointerId === e.pointerId)) {
        compare.pointer = null;
      }
    }
    listen(compare, compare.document, 'pointerup', stopBrowseComparePan);
    listen(compare, compare.document, 'pointercancel', stopBrowseComparePan);
    listen(compare, compare.window, 'resize', function() {
      applyBrowseCompareView(compare, 'A');
      applyBrowseCompareView(compare, 'B');
    });
  }

  /** @param {number} id @returns {Promise<ComparePhoto>} */
  async function getBrowseComparePhoto(/** @type {CompareContext} */ compare, id) {
    var local = compare.options.findPhoto(id);
    if (local) return local;
    try {
      return await compare.options.fetch('/api/photos/' + id, {}, { toast: false });
    } catch(e) {
      return { id: id, filename: 'Photo ' + id };
    }
  }

  /** @param {ComparePane} prefix @param {ComparePhoto} photo */
  function setBrowseComparePane(/** @type {CompareContext} */ compare, prefix, photo) {
    // A user can zoom the outgoing bitmap while the next pair is loading.
    // That probe must lose ownership even if this pane reuses the same id.
    var probe = compare.originalProbes[prefix];
    if (probe) {
      probe.onload = null;
      probe.onerror = null;
      delete compare.originalProbes[prefix];
    }
    const doc = compare.document;
    const name = doc.getElementById('browseCompareName' + prefix);
    const meta = doc.getElementById('browseCompareMeta' + prefix);
    if (name) name.textContent = photo.filename || ('Photo ' + photo.id);
    if (meta) meta.textContent = browseCompareMeta(photo);

    const {img} = browseCompareElements(doc, prefix);
    if (!img) return;
    const zoomed = compare.options.preserveZoom && !atFit(compare.views[prefix]);
    // Keep a sharp reference on screen while advancing through the other frames.
    if (zoomed && img.dataset.photoId === String(photo.id) && img.dataset.originalLoaded === 'true') return;
    img.alt = photo.filename || '';
    img.dataset.photoId = String(photo.id);
    img.dataset.originalLoaded = 'false';
    img.dataset.longEdge = String(Math.max(photo.width || 0, photo.height || 0));
    img.src = '/photos/' + photo.id + '/full';
    if (zoomed) ensureBrowseCompareOriginal(compare, prefix);
    applyBrowseCompareView(compare, prefix);
  }

  async function renderBrowseCompare(/** @type {CompareContext} */ compare) {
    if (!compare.ids.length) return;
    var seq = ++compare.seq;
    compare.pointer = null;
    releaseOriginalProbes(compare);
    var leftId = compare.ids[compare.offset];
    var rightId = compare.ids[compare.offset + 1];
    if (leftId == null || rightId == null) return;

    var count = compare.document.getElementById('browseCompareCount');
    if (count) {
      count.textContent = (compare.offset + 1) + '-' + (compare.offset + 2) + ' of ' + compare.ids.length;
    }
    var prev = /** @type {HTMLButtonElement | null} */ (compare.document.getElementById('browseComparePrev'));
    var next = /** @type {HTMLButtonElement | null} */ (compare.document.getElementById('browseCompareNext'));
    if (prev) prev.disabled = compare.offset <= 0;
    if (next) next.disabled = compare.offset >= compare.ids.length - 2;

    var nameA = compare.document.getElementById('browseCompareNameA');
    var nameB = compare.document.getElementById('browseCompareNameB');
    var metaA = compare.document.getElementById('browseCompareMetaA');
    var metaB = compare.document.getElementById('browseCompareMetaB');
    if (nameA) nameA.textContent = 'Loading...';
    if (nameB) nameB.textContent = 'Loading...';
    if (metaA) metaA.textContent = '';
    if (metaB) metaB.textContent = '';

    var pair = await Promise.all([getBrowseComparePhoto(compare, leftId), getBrowseComparePhoto(compare, rightId)]);
    if (seq !== compare.seq || !isBrowseCompareOpen(compare)) return;
    setBrowseComparePane(compare, 'A', pair[0]);
    setBrowseComparePane(compare, 'B', pair[1]);
  }

  // Update a label after a menu write without resetting either pane's zoom.
  /** @param {CompareContext} compare @param {number} id */
  async function refreshMetadata(compare, id) {
    if (!isBrowseCompareOpen(compare)) return;
    const seq = compare.seq;
    const photo = await getBrowseComparePhoto(compare, id);
    if (seq !== compare.seq) return;
    for (const prefix of ['A', 'B']) {
      const image = compare.document.getElementById('browseCompareImg' + prefix);
      const meta = compare.document.getElementById('browseCompareMeta' + prefix);
      if (meta && Number(image?.dataset.photoId) === id) meta.textContent = browseCompareMeta(photo);
    }
  }

  /** @param {CompareOptions} options @returns {CompareController} */
  function create(options) {
    var window = options.window || root;
    const view = fitView();
    /** @type {CompareContext} */
    var compare = {
      window: window,
      document: window.document,
      keymap: options.keymap || window.Keymap,
      options: options,
      ids: [],
      offset: 0,
      seq: 0,
      escToken: null,
      views: {A: view, B: options.syncZoom ? view : fitView()},
      dragged: false,
      pointer: null,
      listeners: [],
      originalProbes: {}
    };
    return Object.freeze({
      open: openBrowseCompare.bind(null, compare),
      close: closeBrowseCompare.bind(null, compare),
      isOpen: isBrowseCompareOpen.bind(null, compare),
      step: browseCompareStep.bind(null, compare),
      resetViews: resetBrowseCompareViews.bind(null, compare),
      refreshMetadata: refreshMetadata.bind(null, compare),
      destroy: function() { closeBrowseCompare(compare); }
    });
  }

  /**
   * Bind _photo_compare.html's controls (its data-compare-control markup) to
   * the page's comparison. ``getCompare`` returns the page's current
   * comparison, or null before it has one. Clicks inside the toolbar and the
   * stage ("stop") do not close the overlay or reach the document.
   * @param {Document} document
   * @param {() => CompareControls | null | undefined} getCompare
   */
  function bindControls(document, getCompare) {
    var overlay = document.getElementById('browseCompareOverlay');
    if (!overlay) return;
    overlay.addEventListener('click', function(event) {
      var target = event.target instanceof Element ? event.target : null;
      var control = target && target.closest('[data-compare-control]');
      var action = control && control.getAttribute('data-compare-control');
      var compare = getCompare();
      if (compare && action === 'close') compare.close(event);
      else if (compare && action === 'reset') compare.resetViews();
      else if (compare && action === 'prev') compare.step(-1);
      else if (compare && action === 'next') compare.step(1);
      if (target && target.closest('[data-compare-control="stop"]')) event.stopPropagation();
    });
  }

  root.VireoBrowseCompare = Object.freeze({ create: create, bindControls: bindControls });
})(window);
