import {button, dialog, el, node, panelSignal} from './controls.js';
import {photoFullscreen} from './shared.js';
import {matches, plain} from './keyboard.js';

// Fullscreen the dialog's contents. The dialog itself cannot request
// fullscreen and putting the whole document above it would hide the modal.
const surface = el('viewSurface');
/** @type {ReturnType<typeof photoFullscreen>|undefined} */
let presentation;
let fromGrid = false;

export function toggleControls() {
  presentation?.toggle();
}
export function reflectFullscreen() {
  const control = dialog.querySelector('.lv-expand');
  if (control) control.textContent = dialog.classList.contains('lv-fullscreen') ? 'Exit fullscreen' : 'Fullscreen';
}
/** @type {Promise<void>|undefined} */ let exiting;
export function leaveFullscreen() {
  presentation?.stop();
  presentation = undefined;
  fromGrid = false;
  dialog.classList.remove('lv-fullscreen','lv-photo-only');
  reflectFullscreen();
  if (!exiting && document.fullscreenElement === surface) {
    exiting = document.exitFullscreen().catch(() => { /* The page may have left fullscreen already. */ }).finally(() => { exiting = undefined; });
  }
  return exiting;
}
function exitPreview() {
  if (fromGrid && dialog.open) dialog.close();
  return leaveFullscreen();
}

/** @param {boolean} [grid] */
export function fullscreen(grid = false) {
  if (presentation) return exitPreview();
  fromGrid = grid;
  presentation = photoFullscreen(surface, '.lv-stage', visible => {
    dialog.classList.toggle('lv-photo-only', !visible);
    const stage = surface.querySelector('.lv-stage');
    if (!visible && stage instanceof HTMLElement) stage.focus({preventScroll:true});
  });
  dialog.classList.add('lv-fullscreen');
  dialog.scrollTop = 0;
  reflectFullscreen();
  // The viewport layout also works when a webview declines native fullscreen.
  if (!document.fullscreenElement && document.fullscreenEnabled) {
    void surface.requestFullscreen().catch(() => { /* The viewport layout is already applied. */ });
  }
}
surface.addEventListener('fullscreenchange', () => {
  if (document.fullscreenElement !== surface) exitPreview();
  else if (!presentation) leaveFullscreen();
});
dialog.addEventListener('cancel', event => {
  if (!dialog.classList.contains('lv-fullscreen')) return;
  event.preventDefault();
  exitPreview();
});

/** @param {number} offset @param {number} excess */
function clamp(offset, excess) {
  const max = Math.max(0, excess/2);
  return Math.max(-max, Math.min(max, offset));
}

// Store the center as a fraction of the rendered photo. A newly decoded
// preview, a different aspect ratio or a resize can change both dimensions.
function centered() { return {scale:1, actual:false, x:0, y:0}; }
let previous = centered();
dialog.addEventListener('close', () => { previous = centered(); });

function zoomLock() {
  const lock = node('input');
  lock.type = 'checkbox';
  lock.checked = localStorage.getItem('vireo.library.keepZoom') === 'true';
  lock.addEventListener('change', () => localStorage.setItem('vireo.library.keepZoom', String(lock.checked)));
  const label = node('label',' Keep zoom');
  label.prepend(lock);
  return {lock,label};
}

/**
 * @param {HTMLElement} stage
 * @param {HTMLElement} tools
 * @param {()=>void} upgrade
 * @param {()=>boolean} nativeReady
 */
export function inspect(stage, tools, upgrade, nativeReady) {
  const signal = panelSignal();
  const {lock,label} = zoomLock();
  const view = lock.checked ? {...previous} : centered();
  let scale = view.scale, width = 0, height = 0, enlarged = false;
  const fit = button('Fit', () => zoom(1));
  const native = button('1:1', () => zoom(1, true));
  const minus = button('−', () => zoom(scale / 1.4));
  const plus = button('+', () => zoom(scale * 1.4));
  minus.setAttribute('aria-label','Zoom out');
  plus.setAttribute('aria-label','Zoom in');
  const expand = button('Fullscreen', fullscreen, 'lv-expand');
  expand.title = 'Toggle fullscreen photo (F)';
  expand.setAttribute('aria-keyshortcuts','F');
  tools.append(minus, plus, fit, native, label, expand);

  function paint() {
    const image = stage.querySelector('img');
    if (!image?.naturalWidth || !stage.clientWidth || !stage.clientHeight) return;
    // The preview's pixel dimensions would produce a second, temporary zoom.
    // Keep the current transform and the requested center until decode.
    native.setAttribute('aria-pressed', String(view.actual));
    if (view.actual && !nativeReady()) {
      fit.setAttribute('aria-pressed', 'false');
      return;
    }
    const w = stage.clientWidth, h = stage.clientHeight;
    const ratio = Math.min(w / image.naturalWidth, h / image.naturalHeight);
    // A photo smaller than the stage is already enlarged at Fit. Zoom never
    // goes below Fit, so 1:1 cannot show such a photo pixel for pixel.
    enlarged = ratio * window.devicePixelRatio > 1;
    scale = view.actual ? Math.max(1, 1 / (ratio * window.devicePixelRatio)) : view.scale;
    width = image.naturalWidth * ratio * scale;
    height = image.naturalHeight * ratio * scale;
    const x = clamp(view.x * width, width - w), y = clamp(view.y * height, height - h);
    // Preserve the requested center while a thumbnail stands in for 1:1.
    if (!view.actual || scale > 1) {
      view.x = x / width;
      view.y = y / height;
    }
    image.style.transform = 'translate(' + x + 'px,' + y + 'px) scale(' + scale + ')';
    stage.classList.toggle('lv-zoomed', scale > 1);
    fit.setAttribute('aria-pressed', String(scale === 1 && !view.actual));
    minus.disabled = scale <= 1;
    plus.disabled = scale >= 32;
  }
  /** @param {number} amount @param {boolean} [one] @param {MouseEvent} [point] */
  function zoom(amount, one = false, point) {
    view.scale = Math.min(32, Math.max(1, amount));
    view.actual = one;
    if (point && width && height) {
      const bounds = stage.getBoundingClientRect();
      const factor = one ? -1 : scale/view.scale - 1;
      view.x += (point.clientX - bounds.left - bounds.width/2) * factor / width;
      view.y += (point.clientY - bounds.top - bounds.height/2) * factor / height;
    }
    if (!one && view.scale === 1) Object.assign(view, centered());
    upgrade();
  }
  stage.addEventListener('click', event => {
    if (event.pointerType === 'touch') toggleControls();
  });
  stage.addEventListener('dblclick', event => zoom(1, !view.actual && scale === 1, event));
  stage.addEventListener('wheel', event => {
    event.preventDefault();
    const delta = event.deltaY * (event.deltaMode === 1 ? 16 : 1);
    zoom(scale * Math.exp(-delta * 0.002), false, event);
  }, {passive:false});
  /** @type {PointerEvent|undefined} */ let drag;
  stage.addEventListener('pointerdown', event => {
    if (event.button !== 0 || scale <= 1 || !event.isPrimary) return;
    stage.setPointerCapture(event.pointerId);
    drag = event;
  });
  stage.addEventListener('pointermove', event => {
    if (drag?.pointerId !== event.pointerId) return;
    view.x += (event.clientX - drag.clientX) / width;
    view.y += (event.clientY - drag.clientY) / height;
    drag = event;
    paint();
  });
  stage.addEventListener('lostpointercapture', () => { drag = undefined; });
  const observer = new ResizeObserver(upgrade);
  observer.observe(stage);
  signal.addEventListener('abort', () => {
    observer.disconnect();
    previous = lock.checked ? view : centered();
  }, {once:true});
  /** @param {KeyboardEvent} event */
  function key(event) {
    if (matches(event,'zoom')) { if (!event.repeat) zoom(1, !view.actual && scale === 1); }
    else if (!plain(event)) return false;
    else if (event.key === '+' || event.key === '=') zoom(scale * 1.4);
    else if (event.key === '-' || event.key === '_') zoom(scale / 1.4);
    else if (event.key === '0') zoom(1);
    else return false;
    return true;
  }
  return {paint, key, factor:() => view.actual ? Infinity : scale, enlarged:() => view.actual && enlarged};
}
