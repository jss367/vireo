import { lbState } from './shared-state.js';
import { buildPhotoMenu } from '../navbar-photo-menu.js';
import { closeContextMenu, openContextMenu } from '../navbar-report-context-menu.js';
import {
  _lbApplyReadOnlyState, _lbPhotoDataByPhoto, _lbSetPhotoTransitionPending,
  vireoLightboxSession, vireoLightboxViewport,
} from './state.js';
import { buildSpeciesHighlightMenuItems, buildSpeciesRepresentativeMenuItems } from './curation.js';
import { _lbSetFlagStatus } from './flags.js';
import { exitLightboxFullscreen } from './navigation.js';
import { applyLightboxRating } from './ratings.js';
import {
  _lbResetMaskOverlay, lbOverlays, toggleLightboxBoxes, toggleLightboxChrome, toggleLightboxEye,
  toggleLightboxInfo, toggleLightboxMasks, toggleLightboxTrackEye, toggleLightboxViewMenu,
} from './overlays.js';
import { lightboxDelete, lightboxToggleWildlifeExcluded } from './delete.js';
import { _lbResetDetailStatus } from './source-loading.js';
import { findSimilar } from '../navbar-similar-photos.js';
import { openPipeline } from '../navbar-pipeline-inspector.js';
import {
  buildOpenInEditorMenuItems, restoreOverlayFocus,
} from '../navbar-shared-helpers.js';

export function toggleLightboxZoomPopover() { return vireoLightboxViewport.togglePopover(); }
export function setLightboxZoomFromSlider(/** @type {number | string} */ value) { return vireoLightboxViewport.setFromSlider(value); }
export function stepLightboxZoom(/** @type {number} */ value) { return vireoLightboxViewport.stepZoom(value); }
export function setLightboxZoomToFit() { return vireoLightboxViewport.fit(); }
export function setLightboxZoomToOneToOne(/** @type {Pick<MouseEvent, "clientX" | "clientY"> | undefined} */ value = undefined) { return vireoLightboxViewport.oneToOne(value); }
export function toggleLightboxZoom(/** @type {Pick<MouseEvent, "clientX" | "clientY">} */ value) { return vireoLightboxViewport.toggleZoom(value); }

export function beginLightboxInteraction() {
  lbState.returnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  Keymap.lockBodyScroll();
}

// Sibling dialogs cannot appear above a fullscreen lightbox.
function leaveFullscreenForDialog() {
  const fullscreen = document.fullscreenElement || document.webkitFullscreenElement;
  if (fullscreen?.id === 'lightboxOverlay') exitLightboxFullscreen();
}

export function closeLightbox(/** @type {Event | undefined} */ e = undefined) {
  if (e && e.target instanceof Element && e.target.tagName === 'IMG') return;
  exitLightboxFullscreen();
  var ownedFocus = document.getElementById('lightboxOverlay')?.contains(document.activeElement);
  var returnFocus = lbState.returnFocus;
  lbState.returnFocus = null;
  if (vireoLightboxSession.requestedPhotoId() != null) vireoLightboxViewport.save(vireoLightboxSession.requestedPhotoId());
  var wasOpen = !!lbState.escToken;
  if (wasOpen) { Keymap.popEsc(lbState.escToken); lbState.escToken = null; }
  // The wrap's click-to-zoom latch (set by a mouseup that zoomed out) must not
  // carry into the next session, or it would swallow its first click-to-zoom.
  lbState.zoomHandled = false;
  vireoLightboxViewport.close();
  lbState.visualTransitionPending = false;
  _lbSetPhotoTransitionPending(false);
  lbState.deferredOverlayApply = null;
  lbState.desiredSrcKey = null;
  lbState.initialDecodePending = false;
  _lbResetDetailStatus();
  toggleLightboxViewMenu(false);
  vireoLightboxViewport.applyTransform();
  document.getElementById('lightboxOverlay')?.classList.remove('active');
  // The session returns the bitmap's identity, even if navigation was pending.
  var closedPhotoId = vireoLightboxSession.close();
  var image = /** @type {HTMLImageElement | null} */ (document.getElementById('lightboxImg'));
  if (image) { image.src = ''; image.onload = null; image.onerror = null; }
  lbState.readOnly = false;
  lbState.marksEditable = false;
  lbState.readOnlyMessage = 'This lightbox is read-only';
  _lbApplyReadOnlyState();
  document.dispatchEvent(new CustomEvent('lightbox:closed', {
    detail: { photoId: closedPhotoId }
  }));
  _lbSetFlagStatus(undefined);
  var detContainer = document.getElementById('lightboxDetections');
  if (detContainer) detContainer.innerHTML = '';
  // Drop the mask overlay too — otherwise reopening on a photo with
  // no masks would leave the previous photo's mask painted across it.
  _lbResetMaskOverlay();
  if (wasOpen) Keymap.unlockBodyScroll();
  if (wasOpen && ownedFocus) restoreOverlayFocus(returnFocus);
}

// The menu can outlive a navigation. Resolve the displayed photo again at
// activation, before an action closes the lightbox and clears the session.
export function buildLightboxContextMenu(/** @type {number} */ pid, compact = false) {
  const readOnlyHint = lbState.readOnly ? lbState.readOnlyMessage : undefined;
  const edit = /** @type {HTMLButtonElement | null} */ (document.getElementById('lightboxEditPhoto'));
  /** @type {LightboxMenuItem[]} */
  const items = buildPhotoMenu([pid], {
    here: 'lightbox', hasToolbarActions: compact,
    closePreview: () => leaveFullscreenForDialog(),
    rate: value => applyLightboxRating(value),
    readOnlyHint: () => lbState.readOnly ? lbState.readOnlyMessage : undefined,
    marksEditable: () => lbState.marksEditable,
    currentId: () => vireoLightboxSession.displayedPhotoId() ?? vireoLightboxSession.requestedPhotoId(),
    editHint: edit?.disabled ? edit.title : undefined,
    edit: edit ? () => edit.click() : undefined,
    similar: () => openTool(findSimilar, 'similarOverlay'),
  });
  return items.concat(
    [{separator: true}, {label: 'Show processing steps', onClick: () => openTool(openPipeline, 'pipelineOverlay')}],
    buildOpenInEditorMenuItems([pid]),
    speciesMenuItems(pid),
    [{separator: true}],
    compact ? [] : viewToggleMenuItems(readOnlyHint || null).concat([{separator: true}]),
    [{label: 'Delete photo…', danger: true, disabled: !!readOnlyHint, disabledHint: readOnlyHint, onClick: () => {
      // Browse holds a stack selection across the dialog only on confirmation.
      if (lightboxDelete()) closeLightbox();
    }}],
    compact ? [] : [{label: 'Close lightbox', onClick: () => closeLightbox()}]
  );
}

/**
 * The View toggles, each labeled with its current state.
 * @param {string | null} readOnlyHint @returns {LightboxMenuItem[]}
 */
function viewToggleMenuItems(readOnlyHint) {
  var toggleItem = function(/** @type {string} */ label, /** @type {boolean} */ visible, /** @type {() => unknown} */ onClick, /** @type {string | null | undefined} */ disabledHint = undefined) {
    return {
      label: label + ': ' + (visible ? 'On' : 'Off'),
      disabled: !!disabledHint,
      disabledHint: disabledHint || undefined,
      onClick: onClick,
    };
  };
  return [
    toggleItem('Detection boxes', lbOverlays.boxesVisible, toggleLightboxBoxes),
    toggleItem('Mask overlay', lbOverlays.masksVisible, toggleLightboxMasks),
    toggleItem('Eye marker', lbOverlays.eyeVisible, toggleLightboxEye),
    toggleItem('Track eye', lbOverlays.trackEyeEnabled, toggleLightboxTrackEye),
    toggleItem('Filename and counter', lbOverlays.infoVisible, toggleLightboxInfo),
    toggleItem('Lightbox controls', lbOverlays.chromeVisible, toggleLightboxChrome),
    toggleItem('Wildlife classification', !lbState.currentWildlifeExcluded,
      lightboxToggleWildlifeExcluded, readOnlyHint),
  ];
}

// Highlights supplies its own folder-aware actions.
function speciesMenuItems(/** @type {number} */ pid) {
  if (lbState.readOnly || Vireo.pageHook('updateHighlightsLightboxControls')) return [];
  return buildSpeciesHighlightMenuItems([pid], {
    photoById: _lbPhotoDataByPhoto, showFetchFallback: true,
  }).concat(buildSpeciesRepresentativeMenuItems([pid], {photoById: _lbPhotoDataByPhoto}));
}

/** @param {(photoId: number) => unknown} tool @param {string} overlayId */
function openTool(tool, overlayId) {
  const id = vireoLightboxSession.displayedPhotoId() ?? vireoLightboxSession.requestedPhotoId();
  if (id == null) return;
  closeLightbox();
  tool(id);
  document.getElementById(overlayId)?.querySelector('button')?.focus();
}

/** @param {KeyboardEvent} e */
function openLightboxKeyboardMenu(e) {
  if (e.key !== 'ContextMenu' && !(e.shiftKey && e.key === 'F10')) return;
  e.preventDefault();
  e.stopPropagation();
  var img = document.getElementById('lightboxImg');
  if (!img) return;
  var rect = img.getBoundingClientRect();
  var wrap = document.getElementById('lightboxWrap')?.getBoundingClientRect();
  // A zoomed, panned image can have its midpoint outside the viewport.
  var left = Math.max(rect.left, wrap?.left ?? 0, 0);
  var right = Math.min(rect.right, wrap?.right ?? window.innerWidth, window.innerWidth);
  var top = Math.max(rect.top, wrap?.top ?? 0, 0);
  var bottom = Math.min(rect.bottom, wrap?.bottom ?? window.innerHeight, window.innerHeight);
  if (right <= left || bottom <= top) return;
  img.dispatchEvent(new MouseEvent('contextmenu', {
    bubbles: true, cancelable: true,
    clientX: (left + right) / 2, clientY: (top + bottom) / 2,
  }));
  /** @type {HTMLElement | null} */ (document.querySelector(
    '.vireo-ctx-menu [role="menuitem"]:not([aria-disabled="true"])'))?.focus();
}

(function() {
  var img = document.getElementById('lightboxImg');
  if (!img) return;
  img.addEventListener('keydown', openLightboxKeyboardMenu);
  img.addEventListener('contextmenu', function(e) {
    // Stop the event before the browser's native menu or the wrap's
    // mousedown pan handler can react. (contextmenu fires after mousedown
    // in Chromium; stopPropagation + preventDefault together keep our
    // handler in full control.)
    e.preventDefault();
    e.stopPropagation();
    if (lbState.visualTransitionPending) return;
    var pid = vireoLightboxSession.requestedPhotoId();
    if (!pid) return;
    openContextMenu(e, buildLightboxContextMenu(pid));
  });
})();

// Use the same keyboard navigation, dismissal and focus return as right-click.
export function showLightboxMore(/** @type {MouseEvent} */ event) {
  const id = vireoLightboxSession.displayedPhotoId();
  const button = document.getElementById('lightboxMore');
  if (!button || id == null || lbState.visualTransitionPending) return;
  button.focus();
  const rect = button.getBoundingClientRect();
  const lifetime = new AbortController();
  const menu = openContextMenu(event, buildLightboxContextMenu(id, true), {
    onDismiss: () => {
      lifetime.abort();
      button.setAttribute('aria-expanded', 'false');
    },
  });
  // Keep the trigger exposed, with Delete clear of the opening click.
  menu.classList.add('lb-more-menu');
  menu.style.inset = 'auto ' + (window.innerWidth - rect.right) + 'px ' +
    (window.innerHeight - rect.top + 6) + 'px auto';
  menu.style.maxHeight = Math.max(0, rect.top - 12) + 'px';
  button.setAttribute('aria-expanded', 'true');
  // Some actions (external editors and species) capture the opening photo.
  const options = {signal: lifetime.signal};
  for (const name of ['lightbox:subjectreset', 'lightbox:readonlychanged', 'lightbox:closed']) {
    document.addEventListener(name, closeContextMenu, options);
  }
  window.addEventListener('resize', closeContextMenu, options);
  /** @type {HTMLElement | null} */ (menu.querySelector('[role="menuitem"]:not([aria-disabled="true"])'))?.focus();
}
