import { photoFullscreen } from '../photo-viewer/fullscreen.js';
import { closeContextMenu } from '../navbar-report-context-menu.js';
import { safeFetch } from '../navbar-shared-helpers.js';
import { lbState } from './shared-state.js';
import {
  _lbEditRecipeByPhoto, _lbPhotoDataByPhoto, vireoLightboxSession, vireoLightboxViewport,
} from './state.js';
import {
  _lbCurrentRecipeHasOrientation, _lbTransformBoxByRecipe, _lbTransformPointByRecipe,
  _vireoPairKnownByPhoto, _vireoPairSource,
} from './edits.js';
import { _lbApplyFlag, _lbDisplayedFlagFor, _lbNormalizeFlag } from './flags.js';

export function _lbStoredBool(/** @type {string} */ key, /** @type {boolean} */ fallback) {
  try {
    var value = localStorage.getItem(key);
    if (value === '0') return false;
    if (value === '1') return true;
  } catch (e) { /* Storage can be disabled; the default applies. */ }
  return fallback;
}

export function _lbPersistBool(/** @type {string} */ key, /** @type {boolean} */ value) {
  try { localStorage.setItem(key, value ? '1' : '0'); } catch (e) { /* Storage can be disabled; the choice still applies to this page. */ }
}

export const lbOverlays = {
  boxesVisible: _lbStoredBool('vireo.lb.boxesVisible', false),
  masksVisible: _lbStoredBool('vireo.lb.masksVisible', false),
  eyeVisible: _lbStoredBool('vireo.lb.eyeVisible', false),
  trackEyeEnabled: _lbStoredBool('vireo.lb.trackEye', false),
  infoVisible: _lbStoredBool('vireo.lb.infoVisible', true),
  chromeVisible: _lbStoredBool('vireo.lb.chromeVisible', true),
  /** @type {string | null} */
  maskCurrentUrl: null,
};

function _lbRecipeHasCrop(/** @type {LightboxRecipe | null | undefined} */ recipe) {
  return !!(recipe && recipe.crop && Number(recipe.crop.w) > 0 && Number(recipe.crop.h) > 0);
}

export function _lbRecipeHasGeometricEdit(/** @type {LightboxRecipe | null | undefined} */ recipe) {
  if (!recipe || typeof recipe !== 'object') return false;
  if (_lbRecipeHasCrop(recipe)) return true;
  if (Number(recipe.rotation || 0)) return true;
  if (Math.abs(Number(recipe.straighten || 0)) > 1e-9) return true;
  var flip = recipe.flip || {};
  return !!(flip.horizontal || flip.vertical);
}

export function _lbMetadataOrientation(/** @type {unknown} */ metadata) {
  if (!metadata || typeof metadata !== 'object') return null;
  var groups = ['EXIF', 'IFD0', 'TIFF', 'File'];
  for (var i = 0; i < groups.length; i++) {
    var key = groups[i]; if (!key) continue;
    var group = /** @type {Record<string, unknown>} */ (metadata)[key];
    if (group && typeof group === 'object' && 'Orientation' in group) {
      return group.Orientation;
    }
  }
  if (Object.prototype.hasOwnProperty.call(metadata, 'Orientation')) {
    return /** @type {Record<string, unknown>} */ (metadata).Orientation;
  }
  return null;
}

export function _lbOrientationSwapsAxes(/** @type {unknown} */ orientation) {
  if (orientation == null || typeof orientation === 'boolean') return false;
  if (typeof orientation === 'number') {
    return [5, 6, 7, 8].indexOf(Math.round(orientation)) !== -1;
  }
  var text = String(orientation).trim().toLowerCase();
  if (!text) return false;
  var parsed = Number(text);
  if (Number.isFinite(parsed)) return [5, 6, 7, 8].indexOf(Math.round(parsed)) !== -1;
  return text.indexOf('90') !== -1 || text.indexOf('270') !== -1;
}

export function _lbSourceOverlaysAvailable() {
  var pairUsesJpeg = (
    vireoLightboxSession.requestedPhotoId() != null &&
    _vireoPairKnownByPhoto[String(vireoLightboxSession.requestedPhotoId())] &&
    _vireoPairSource(vireoLightboxSession.requestedPhotoId()) === 'jpeg'
  );
  return !pairUsesJpeg && !_lbRecipeHasGeometricEdit(lbState.currentEditRecipe);
}

export function _lbApplyBoxesVisibility() {
  const container = document.getElementById('lightboxDetections');
  var available = _lbSourceOverlaysAvailable();
  document.getElementById('lightboxPins')?.classList.toggle('unavailable', !available);
  if (container) container.style.display = (lbOverlays.boxesVisible && available) ? '' : 'none';
  var input = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxToggleBoxes'));
  if (input) {
    input.disabled = !available;
    input.checked = lbOverlays.boxesVisible;
  }
  const sidebar = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxSubjectBoxes'));
  if (sidebar) { sidebar.disabled = !available; sidebar.checked = lbOverlays.boxesVisible; }
  var note = document.getElementById('lightboxBoxesNote');
  if (note) note.textContent = available ? '' : 'unavailable for edited photos';
}

export function toggleLightboxBoxes() {
  lbOverlays.boxesVisible = !lbOverlays.boxesVisible;
  _lbPersistBool('vireo.lb.boxesVisible', lbOverlays.boxesVisible);
  _lbApplyBoxesVisibility();
}

export function _lbApplyInfoVisibility() {
  var overlay = document.getElementById('lightboxOverlay');
  if (overlay) overlay.classList.toggle('lb-hide-info', !lbOverlays.infoVisible);
  var input = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxToggleInfo'));
  if (input) input.checked = lbOverlays.infoVisible;
}

export function toggleLightboxInfo() {
  lbOverlays.infoVisible = !lbOverlays.infoVisible;
  if (!lbOverlays.infoVisible) vireoLightboxViewport.setPopoverOpen(false);
  _lbPersistBool('vireo.lb.infoVisible', lbOverlays.infoVisible);
  _lbApplyInfoVisibility();
}

export function _lbApplyChromeVisibility() {
  var overlay = document.getElementById('lightboxOverlay');
  if (overlay) overlay.classList.toggle('lb-hide-chrome', !lbOverlays.chromeVisible);
  var input = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxToggleChrome'));
  if (input) input.checked = lbOverlays.chromeVisible;
}

// Both the sidebar and photo-only mode change the fit scale. Keep the same
// image point centered and keep actual size at 1:1 across the layout change.
export function resizeLightboxLayout(/** @type {() => void} */ change) {
  const viewport = vireoLightboxViewport;
  const view = !lbState.visualTransitionPending && !viewport.pendingOneToOne()
    ? viewport.currentView() : null;
  change();
  if (view) {
    viewport.recomputeNativeZoom();
    viewport.applyView(view);
  }
}

/** @param {boolean} visible */
function setChrome(visible) {
  lbOverlays.chromeVisible = visible;
  if (!lbOverlays.chromeVisible) {
    closeContextMenu();
    toggleLightboxViewMenu(false);
    vireoLightboxViewport.setPopoverOpen(false);
  }
  resizeLightboxLayout(_lbApplyChromeVisibility);
}

// Fullscreen temporarily overrides the user's normal Inspect layout.
export function beginPhotoFullscreen(/** @type {HTMLElement} */ overlay) {
  const previous = lbOverlays.chromeVisible;
  const presentation = photoFullscreen(overlay, '#lightboxWrap', visible => {
    setChrome(visible);
    if (!visible) document.getElementById('lightboxImg')?.focus({preventScroll:true});
  });
  activePresentation = presentation;
  return () => {
    presentation.stop();
    activePresentation = undefined;
    setChrome(previous);
  };
}

/** @type {ReturnType<typeof photoFullscreen>|undefined} */
let activePresentation;

export function toggleLightboxChrome() {
  if (activePresentation) return activePresentation.toggle();
  setChrome(!lbOverlays.chromeVisible);
  _lbPersistBool('vireo.lb.chromeVisible', lbOverlays.chromeVisible);
}

function _lbPositionViewPanel() {
  var panel = document.getElementById('lightboxViewPanel');
  var btn = document.getElementById('lightboxViewBtn');
  if (!panel || !btn || !panel.classList.contains('open')) return;
  // Keep the panel attached to View when the toolbar changes size.
  var gutter = 8;
  var btnRect = btn.getBoundingClientRect();
  var maxLeft = Math.max(gutter, window.innerWidth - panel.offsetWidth - gutter);
  var desiredBottom = window.innerHeight - btnRect.bottom - panel.offsetHeight - gutter;
  panel.style.left = Math.max(gutter, Math.min(btnRect.left, maxLeft)) + 'px';
  panel.style.bottom = Math.max(gutter, desiredBottom) + 'px';
}

/** @type {number | null} */ var _lbViewPanelPositionFrame = null;
function _lbScheduleViewPanelPosition() {
  if (_lbViewPanelPositionFrame !== null) return;
  _lbViewPanelPositionFrame = requestAnimationFrame(function() {
    _lbViewPanelPositionFrame = null;
    _lbPositionViewPanel();
  });
}

export function toggleLightboxViewMenu(/** @type {boolean | undefined} */ force = undefined) {
  var panel = document.getElementById('lightboxViewPanel');
  var btn = document.getElementById('lightboxViewBtn');
  if (!panel || !btn) return;
  var open = typeof force === 'boolean' ? force : !panel.classList.contains('open');
  panel.classList.toggle('open', open);
  btn.setAttribute('aria-expanded', open ? 'true' : 'false');
  if (!open) return;
  // Refresh every row so the menu reflects the current photo's state.
  _lbApplyBoxesVisibility();
  _lbApplyMaskToggleButton();
  _lbApplyEyeVisibility();
  _lbApplyTrackEyeState();
  _lbApplyInfoVisibility();
  _lbApplyChromeVisibility();
  // The overlay is position:fixed inset:0, so viewport coords map directly.
  _lbPositionViewPanel();
}

var actions = document.querySelector('.lightbox-topline');
var viewBtn = document.getElementById('lightboxViewBtn');
window.addEventListener('resize', _lbScheduleViewPanelPosition);
document.addEventListener('fullscreenchange', _lbScheduleViewPanelPosition);
document.addEventListener('webkitfullscreenchange', _lbScheduleViewPanelPosition);
if (window.ResizeObserver) {
  var viewLayoutObserver = new ResizeObserver(_lbScheduleViewPanelPosition);
  if (actions) viewLayoutObserver.observe(actions);
  if (viewBtn) viewLayoutObserver.observe(viewBtn);
}
if (window.MutationObserver && actions) {
  var viewLayoutMutationObserver = new MutationObserver(_lbScheduleViewPanelPosition);
  viewLayoutMutationObserver.observe(actions, {
    attributes: true,
    childList: true,
    characterData: true,
    subtree: true
  });
}

export function lightboxSetFlagAction(/** @type {LightboxFlag} */ flag) {
  var pid = vireoLightboxSession.requestedPhotoId(); if (pid == null) return;
  // Clicking the button for the photo's current state clears it, so the pair
  // covers flag/reject/unflag without a third button. Match against the
  // *displayed* flag (which includes provisional edits, e.g. Group Review
  // stages picks/rejects before Apply) so a second click on an already-lit
  // button clears the shown state instead of re-applying the same edit.
  var current = _lbNormalizeFlag(_lbDisplayedFlagFor(pid)) || 'none';
  var target = (current === flag) ? 'none' : flag;
  _lbApplyFlag(pid, target);
}

export function _lbApplyEyeVisibility() {
  var container = document.getElementById('lightboxEye');
  var available = _lbSourceOverlaysAvailable();
  if (container) {
    container.style.display =
      (lbOverlays.eyeVisible && available && container.childElementCount > 0) ? 'block' : 'none';
  }
  var input = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxToggleEye'));
  if (input) {
    input.disabled = !available;
    input.checked = lbOverlays.eyeVisible;
  }
  const sidebar = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxAnalysisEye'));
  if (sidebar) { sidebar.disabled = !available; sidebar.checked = lbOverlays.eyeVisible; }
  var note = document.getElementById('lightboxEyeNote');
  if (note) note.textContent = available ? '' : 'unavailable for edited photos';
}

export function toggleLightboxEye() {
  lbOverlays.eyeVisible = !lbOverlays.eyeVisible;
  _lbPersistBool('vireo.lb.eyeVisible', lbOverlays.eyeVisible);
  _lbApplyEyeVisibility();
}

export function _lbPhotoData(/** @type {LightboxPhotoId | null} */ photoId) {
  if (photoId == null) return null;
  var cached = _lbPhotoDataByPhoto[String(photoId)];
  if (cached) return cached;
  return lbState.photoList.find(function(photo) {
    return String(photo.id) === String(photoId);
  }) || null;
}

export function _lbPhotoEyePoint(/** @type {number | null} */ photoId, /** @type {LightboxPhoto | null | undefined} */ photo) {
  photo = photo || _lbPhotoData(photoId);
  if (!photo || photo.eye_x == null || photo.eye_y == null) return null;
  var x = Number(photo.eye_x);
  var y = Number(photo.eye_y);
  if (!Number.isFinite(x) || !Number.isFinite(y)) return null;
  return _lbTransformPointByRecipe(
    x,
    y,
    _lbEditRecipeByPhoto[String(photoId)] || photo.edit_recipe
  );
}

export function _lbApplyTrackEyeState() {
  var input = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxTrackEye'));
  if (!input) return;
  var photo = _lbPhotoData(vireoLightboxSession.requestedPhotoId());
  var eyeKnown = !!(
    photo && Object.prototype.hasOwnProperty.call(photo, 'eye_x')
  );
  var hasEye = !!_lbPhotoEyePoint(vireoLightboxSession.requestedPhotoId(), photo);
  var available = hasEye && _lbSourceOverlaysAvailable();
  for (const id of ['lightboxInspectEye', 'lightboxSubjectEye']) {
    const button = /** @type {HTMLButtonElement | null} */ (document.getElementById(id));
    if (!button) continue;
    button.disabled = !available;
    button.title = available ? 'Center on the eye at actual size and follow it between photos'
      : 'No eye position available for this view';
  }
  input.checked = lbOverlays.trackEyeEnabled;
  var note = document.getElementById('lightboxTrackEyeNote');
  if (note) {
    if (lbOverlays.trackEyeEnabled && !available) {
      note.textContent = eyeKnown ? 'paused for this photo' : 'waiting for eye';
    } else {
      note.textContent = '';
    }
  }
  var row = /** @type {HTMLElement | null} */ (input.closest('.lb-view-row'));
  if (row) {
    if (lbOverlays.trackEyeEnabled && !available) {
      row.title = eyeKnown
        ? 'Eye tracking is on but unavailable for this photo'
        : 'Eye tracking is on; waiting for this photo\'s eye metadata';
    } else if (!lbOverlays.trackEyeEnabled && !available) {
      row.title = 'Turn on eye tracking; it will start when a usable eye keypoint is available';
    } else {
      row.title = 'Keep the detected eye in the same screen position while navigating';
    }
  }
}

export function toggleLightboxTrackEye() {
  lbOverlays.trackEyeEnabled = !lbOverlays.trackEyeEnabled;
  _lbPersistBool('vireo.lb.trackEye', lbOverlays.trackEyeEnabled);
  vireoLightboxViewport.clearEyeTracking();
  if (lbOverlays.trackEyeEnabled) vireoLightboxViewport.captureEyeAnchor();
  _lbApplyTrackEyeState();
}

/* Species color palette for lightbox bounding boxes */
/** @type {Record<string, string>} */ var _lbSpeciesColors = {};
var _lbColorPalette = [
  '#24E5CA', '#f0c040', '#e74c3c', '#3498db', '#9b59b6',
  '#1abc9c', '#e67e22', '#2ecc71', '#e84393', '#00cec9'
];
var _lbNextColorIdx = 0;

function _lbGetSpeciesColor(/** @type {string} */ species) {
  if (!_lbSpeciesColors[species]) {
    _lbSpeciesColors[species] = (_lbColorPalette[_lbNextColorIdx % _lbColorPalette.length] || '#24E5CA');
    _lbNextColorIdx++;
  }
  return _lbSpeciesColors[species];
}

export function _lbRenderEyeCrosshair(/** @type {LightboxPhoto | null | undefined} */ photo) {
  // Draws a crosshair at the detected eye keypoint on the current lightbox
  // photo. eye_x / eye_y are stored normalized 0-1 against the oriented
  // (EXIF-transposed) image, same as detection boxes, so we can map
  // directly to percentage without touching photo.width/photo.height
  // (which come from the un-oriented sensor tag and would swap axes on
  // orientation 6/8 rotations).
  var container = document.getElementById('lightboxEye');
  if (!container) return;
  container.innerHTML = '';
  if (!photo || photo.eye_x == null || photo.eye_y == null) {
    _lbApplyTrackEyeState();
    container.style.display = 'none';
    return;
  }
  var point = _lbTransformPointByRecipe(
    Number(photo.eye_x),
    Number(photo.eye_y),
    _lbEditRecipeByPhoto[String(photo.id || vireoLightboxSession.requestedPhotoId())]
  );
  var xPct = point.x * 100;
  var yPct = point.y * 100;
  var marker = document.createElement('div');
  marker.className = 'lb-eye-crosshair';
  marker.style.left = xPct.toFixed(3) + '%';
  marker.style.top = yPct.toFixed(3) + '%';
  if (photo.eye_conf != null && Number.isFinite(photo.eye_conf)) {
    var label = document.createElement('span');
    label.textContent = 'eye score ' + photo.eye_conf.toFixed(3);
    label.title = 'Raw keypoint model score; not a probability. Scores may exceed one.';
    marker.appendChild(label);
  }
  container.appendChild(marker);
  _lbApplyEyeVisibility();
  _lbApplyTrackEyeState();
}

// A source switch can request boxes again for the same photo before the first response.
let detectionRequest = 0;
export function _lbLoadDetections(/** @type {number} */ photoId) {
  const request = ++detectionRequest;
  const container = document.getElementById('lightboxDetections');
  if (!container) return;
  container.innerHTML = '';
  if (!_lbSourceOverlaysAvailable()) {
    _lbApplyBoxesVisibility();
    return;
  }
  /** @type {Promise<LightboxDetection[]>} */ (safeFetch('/api/detections/' + photoId, {}, {toast: lbOverlays.boxesVisible}))
    .then(function(detections) {
      if (!detections || detections.length === 0) return;
      if (request !== detectionRequest || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      if (!_lbSourceOverlaysAvailable()) {
        container.innerHTML = '';
        _lbApplyBoxesVisibility();
        return;
      }
      var recipe = _lbEditRecipeByPhoto[String(photoId)] || lbState.currentEditRecipe;
      detections.forEach(function(det) {
        if (det.box_x == null || det.box_y == null) return;
        var color = _lbGetSpeciesColor(det.category || 'animal');
        var transformed = _lbTransformBoxByRecipe({
          x: det.box_x,
          y: det.box_y,
          w: det.box_w,
          h: det.box_h,
        }, recipe);
        var box = document.createElement('div');
        box.className = 'lb-detection-box';
        box.style.cssText = 'left:' + (transformed.x * 100).toFixed(2) + '%;top:' + (transformed.y * 100).toFixed(2) + '%;width:' + (transformed.w * 100).toFixed(2) + '%;height:' + (transformed.h * 100).toFixed(2) + '%;border-color:' + color + ';';
        var conf = det.detector_model === 'reviewer-selected' ? 'Reviewer-selected'
          : det.detector_confidence ? Math.round(det.detector_confidence * 100) + '%' : '';
        if (conf) {
          box.innerHTML = '<span class="lb-detection-label" style="background:' + color + ';color:#0A1F2E;">' + conf + '</span>';
        }
        container.appendChild(box);
      });
    })
    .catch(function() { /* safeFetch shows the error while the boxes are on. */ });
}

/* ---- SAM mask overlay ---------------------------------------------------
 * The lightbox lets the user A/B-compare SAM mask variants without
 * changing which one drives downstream scoring. The dropdown defaults
 * to "active" (whatever photos.active_mask_variant points at) and lists
 * one option per variant the photo has under photo_masks. Selecting a
 * variant only swaps the overlay src; it never POSTs back to the server.
 *
 * Pages that don't surface masks at all (e.g. browse before the pipeline
 * has run) still get the lightbox — the dropdown stays hidden until at
 * least one variant comes back from /api/photos/<id>/masks, mirroring
 * how the detection-box toggle stays present but inert when there are
 * no detections.
 */
/** @type {string | null} */ var _lbMaskActiveVariant = null;     // name of the photo's currently-active variant
/** @type {LightboxMaskVariant[]} */ var _lbMaskAvailable = [];           // [{variant, url, created_at}, ...]
var _lbMaskLoadSeq = 0;

export function _lbResetMaskOverlay() {
  const img = /** @type {HTMLImageElement | null} */ (document.getElementById('lightboxMaskOverlay'));
  _lbMaskLoadSeq++;
  if (img) {
    img.classList.remove('show');
    img.onload = null;
    img.onerror = null;
    img.removeAttribute('src');
  }
  const ctrls = document.getElementById('lightboxMaskControls');
  if (ctrls) ctrls.classList.remove('has-variants');
  const sel = /** @type {HTMLSelectElement | null} */ (document.getElementById('lightboxMaskSelect'));
  if (sel) sel.innerHTML = '';
  _lbMaskActiveVariant = null;
  _lbMaskAvailable = [];
  lbOverlays.maskCurrentUrl = null;
  _lbApplyMaskToggleButton();
}

export function _lbApplyMaskVisibility() {
  const img = /** @type {HTMLImageElement | null} */ (document.getElementById('lightboxMaskOverlay'));
  if (!img) return;
  _lbApplyMaskToggleButton();
  if (!_lbSourceOverlaysAvailable()) {
    const ctrls = document.getElementById('lightboxMaskControls');
    if (ctrls) ctrls.classList.remove('has-variants');
  }
  if (!_lbSourceOverlaysAvailable() || !lbOverlays.masksVisible || !lbOverlays.maskCurrentUrl) {
    img.classList.remove('show');
    // A previous call may have assigned onload to re-add `show` once
    // the mask image finished loading. If the user toggles masks off
    // while that request is still in flight, the pending callback
    // would override the hide as soon as it fires. Clear both handlers
    // so an in-flight load can't resurrect the overlay.
    _lbMaskLoadSeq++;
    img.onload = null;
    img.onerror = null;
    // Detach the decoded mask image while hidden. The class normally
    // controls display, but removing src avoids stale blended pixels in
    // WebView/compositor edge cases and forces a clean reload on show.
    img.removeAttribute('src');
    return;
  }
  var expectedUrl = lbOverlays.maskCurrentUrl;
  var seq = ++_lbMaskLoadSeq;
  // onerror guards against the file being deleted out from under us
  // between the /api/photos/<id>/masks call and the GET. The DB row
  // exists but the file is gone → silently hide instead of leaving a
  // broken-image icon over the photo.
  img.onerror = function() {
    if (seq === _lbMaskLoadSeq && lbOverlays.maskCurrentUrl === expectedUrl) {
      img.classList.remove('show');
    }
  };
  img.onload = function() {
    // Re-check the toggle: the user may have hidden masks between
    // src assignment and the load resolving. Also re-check the visual
    // transition: while the outgoing bitmap is still frozen on screen,
    // painting the incoming photo's mask would show it over the previous
    // image. handleInitialImageLoad re-runs _lbApplyMaskVisibility once
    // the transition clears, so the mask surfaces as soon as it is safe.
    if (
      seq === _lbMaskLoadSeq
      && lbOverlays.masksVisible
      && lbOverlays.maskCurrentUrl === expectedUrl
      && !lbState.visualTransitionPending
    ) {
      img.classList.add('show');
    }
  };
  if (img.getAttribute('src') !== expectedUrl) {
    img.classList.remove('show');
    img.src = expectedUrl;
  } else if (img.naturalWidth > 0 && !lbState.visualTransitionPending) {
    // Same URL and we know it loaded successfully — safe to re-show
    // without re-fetching, once the visual transition has cleared.
    img.classList.add('show');
  }
  // If src matches but naturalWidth is 0, the previous load either failed
  // (onerror already hid the overlay; re-adding `show` would surface a
  // broken-image icon) or is still in flight (the onload assigned above
  // will add `show` when the request resolves). Either way, don't add
  // `show` here.
}

function _lbApplyMaskUrl(/** @type {string | null} */ url) {
  // Set the selected overlay URL. Visibility is controlled separately so
  // users can keep their mask preference across photos and sessions.
  const img = /** @type {HTMLImageElement | null} */ (document.getElementById('lightboxMaskOverlay'));
  lbOverlays.maskCurrentUrl = url || null;
  if (!url && img) img.removeAttribute('src');
  _lbApplyMaskVisibility();
}

export function _lbApplyMaskToggleButton() {
  var input = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxToggleMasks'));
  if (!input) return;
  var available = _lbSourceOverlaysAvailable();
  input.disabled = !available;
  input.checked = lbOverlays.masksVisible;
  var note = document.getElementById('lightboxMasksNote');
  if (note) note.textContent = available ? '' : 'unavailable for edited photos';
}

export function toggleLightboxMasks() {
  lbOverlays.masksVisible = !lbOverlays.masksVisible;
  _lbPersistBool('vireo.lb.masksVisible', lbOverlays.masksVisible);
  _lbApplyMaskToggleButton();
  _lbApplyMaskVisibility();
}

export function _lbOnMaskVariantChange() {
  const sel = /** @type {HTMLSelectElement | null} */ (document.getElementById('lightboxMaskSelect'));
  if (!sel) return;
  if (_lbCurrentRecipeHasOrientation()) {
    _lbApplyMaskUrl(null);
    return;
  }
  var choice = sel.value;
  if (choice === '__active__') {
    if (!_lbMaskActiveVariant) {
      // No active variant → nothing to overlay.
      _lbApplyMaskUrl(null);
      return;
    }
    var match = _lbMaskAvailable.find(function(v) {
      return v.variant === _lbMaskActiveVariant;
    });
    _lbApplyMaskUrl(match ? match.url : null);
    return;
  }
  var picked = _lbMaskAvailable.find(function(v) { return v.variant === choice; });
  _lbApplyMaskUrl(picked ? picked.url : null);
}

export function _lbLoadMaskVariants(/** @type {number} */ photoId) {
  // Fetch the photo's available mask variants and populate the
  // dropdown. Defaults the selection to "active" (which displays the
  // photo's active_mask_variant overlay if one exists).
  const sel = /** @type {HTMLSelectElement | null} */ (document.getElementById('lightboxMaskSelect'));
  const ctrls = document.getElementById('lightboxMaskControls');
  if (!sel || !ctrls) return;
  // Reset before the async fetch resolves so a fast nav doesn't show
  // stale options for the previous photo.
  _lbResetMaskOverlay();

  fetch('/api/photos/' + photoId + '/masks')
    .then(function(r) { return r.ok ? r.json() : null; })
    .then(function(/** @type {{active?: string, variants?: LightboxMaskVariant[]} | null} */ data) {
      // Bail if the user navigated to a different photo while the
      // request was in flight.
      if (!data || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      if (!_lbSourceOverlaysAvailable()) return;
      _lbMaskActiveVariant = data.active || null;
      _lbMaskAvailable = data.variants || [];
      if (_lbCurrentRecipeHasOrientation()) {
        _lbApplyMaskUrl(null);
        return;
      }
      if (_lbMaskAvailable.length === 0) {
        // No masks for this photo — keep the control hidden.
        return;
      }
      // Build options: "active" first, then one per variant. Variant
      // names come from library config and must be treated as
      // untrusted — render via DOM APIs so a name containing HTML
      // can't escape into the page as stored DOM XSS.
      var activeLabel = _lbMaskActiveVariant
        ? 'active (' + _lbMaskActiveVariant + ')'
        : 'active (n/a)';
      sel.textContent = '';
      var activeOpt = document.createElement('option');
      activeOpt.value = '__active__';
      activeOpt.textContent = activeLabel;
      sel.appendChild(activeOpt);
      _lbMaskAvailable.forEach(function(v) {
        var opt = document.createElement('option');
        opt.value = v.variant;
        opt.textContent = v.variant;
        sel.appendChild(opt);
      });
      sel.value = '__active__';
      ctrls.classList.add('has-variants');
      // Apply the default ("active") overlay so the user sees something
      // the moment masks become available.
      _lbOnMaskVariantChange();
    })
    .catch(function() { /* network error → leave control hidden */ });
}

export function _lbFlushDeferredOverlayApply() {
  // Called from handleInitialImageLoad and the terminal handleInitialImageError
  // branch, i.e. wherever _lbVisualTransitionPending flips back to false. The
  // metadata callback stashes the detection/eye render here so overlays don't
  // paint against the still-frozen outgoing transform. Re-apply the mask
  // overlay too because _lbApplyMaskVisibility only adds the `show` class when
  // the transition is clear, so an in-flight mask load could have been gated.
  var pending = lbState.deferredOverlayApply;
  lbState.deferredOverlayApply = null;
  if (typeof pending === 'function') {
    try { pending(); } catch (error) { console.error('Could not draw the lightbox overlays', error); }
  }
  _lbApplyMaskVisibility();
}
