// The navbar's classic bridge: the one module of the navbar and lightbox
// that writes to `window`. The navbar and lightbox are ES modules and share
// nothing through globals, but classic pages, inline handlers in page
// templates, and the remaining classic shared scripts (tauri-bridge.js,
// vireo-color-labels.js, vireo-page-find.js) still call some of their
// functions by global name. This module publishes exactly those names, and
// nothing else: a name a page stops using comes off this list.
//
// Module pages reach this bridge through their shared.js adapters.
//
// navbar-boot.js imports this module last, so every name below is defined by
// the time it is published. Classic page scripts are deferred behind
// navbar-boot.js (see _navbar.html), so they see these globals while they run,
// as they did when the navbar was classic. The page-hook registry
// (vireo-page-hooks.js) is a separate classic script because pages register
// with it while they parse.

import { buildPhotoMenu } from './navbar-photo-menu.js';
import { requestRemoval } from './navbar-offline-removal.js';
import { navbarState } from './navbar-state.js';
import { vireoSetNumberedNavigationMode } from './navbar-command-palette-open.js';
import { vireoEditNav } from './navbar-edit-nav.js';
import {
  closeContextMenu, coerceSelectionOnContext, openContextMenu, openInBrowse,
} from './navbar-report-context-menu.js';
import { vireoRefreshNavigationHrefs } from './navbar-tabs.js';
import { openSubjectBox } from './lightbox/subject-box.js';
import { lbState } from './lightbox/shared-state.js';
import { setLightboxReadOnlyMode, vireoLightboxSession } from './lightbox/state.js';
import { buildSpeciesHighlightMenuItems, buildSpeciesRepresentativeMenuItems } from './lightbox/curation.js';
import {
  _vireoPairSource, vireoPhotoHasOrientationEdit, vireoPhotoIsRawJpegPair,
  vireoPreviewUrl, vireoRememberPhotoEditRecipe, vireoRememberPhotoPair, vireoThumbnailUrl,
  vireoTogglePairSource, vireoUpdatePairSourceControls,
} from './lightbox/edits.js';
import { clearLightboxProvisionalFlags, setLightboxProvisionalFlag } from './lightbox/flags.js';
import { _lbRecipeHasGeometricEdit } from './lightbox/overlays.js';
import {
  lightboxNav, openLightbox, requestLightboxFullscreen,
  vireoRefreshEditRecipeCache,
} from './lightbox/navigation.js';
import { closeLightbox } from './lightbox/controls.js';
import { refreshLightboxCounter } from './lightbox/open-image.js';
import { showDeleteDialog } from './lightbox/delete.js';
import { closeInatModal, submitToInat } from './lightbox/inat.js';
import { defaultsFor } from './shortcuts/labels.js';
import { formatShortcut, matchesShortcut, parseShortcut } from './lightbox/keyboard.js';
import {
  buildOpenInEditorMenuItems, doRedo, doUndo, formatDuration, formatJobType,
  getThemeList, handleNativeMenuCommand, invalidateEditorsCache, isAdvancedMode,
  nativeMenuActivePhotoIds, openExternalLink, preferredScrollBehavior, renderHistoryControls,
  safeEventSource, setTheme, showRevealFeedback, showToast, vireoHistoryBusy,
} from './navbar-shared-helpers.js';
/* ---------- Helpers every page uses ---------- */
Object.assign(window, {
  requestRemoval: requestRemoval,
  safeEventSource: safeEventSource,
  showToast: showToast,
  preferredScrollBehavior: preferredScrollBehavior,
  formatJobType: formatJobType,
  formatDuration: formatDuration,
  isAdvancedMode: isAdvancedMode,
  getThemeList: getThemeList,
  setTheme: setTheme,
  openExternalLink: openExternalLink,
  showRevealFeedback: showRevealFeedback,
  invalidateEditorsCache: invalidateEditorsCache,
  buildOpenInEditorMenuItems: buildOpenInEditorMenuItems,
});

/* ---------- Navigation, menus and the native menu ---------- */
Object.assign(window, {
  handleNativeMenuCommand: handleNativeMenuCommand,
  nativeMenuActivePhotoIds: nativeMenuActivePhotoIds,
  vireoSetNumberedNavigationMode: vireoSetNumberedNavigationMode,
  vireoRefreshNavigationHrefs: vireoRefreshNavigationHrefs,
  vireoEditNav: vireoEditNav,
  openContextMenu: openContextMenu,
  buildPhotoMenu: buildPhotoMenu,
  closeContextMenu: closeContextMenu,
  coerceSelectionOnContext: coerceSelectionOnContext,
  openInBrowse: openInBrowse,
});

/* ---------- Undo/redo ---------- */
Object.assign(window, {
  doUndo: doUndo,
  doRedo: doRedo,
  vireoHistoryBusy: vireoHistoryBusy,
  renderHistoryControls: renderHistoryControls,
});

/* ---------- Keyboard shortcuts ---------- */
Object.assign(window, {
  vireoShortcutDefaults: defaultsFor,
  matchesShortcut: matchesShortcut,
  parseShortcut: parseShortcut,
  formatShortcut: formatShortcut,
});

/* ---------- Lightbox ---------- */
Object.assign(window, {
  openLightbox: openLightbox,
  openVireoSubjectBox: openSubjectBox,
  closeLightbox: closeLightbox,
  lightboxNav: lightboxNav,
  refreshLightboxCounter: refreshLightboxCounter,
  requestLightboxFullscreen: requestLightboxFullscreen,
  setLightboxReadOnlyMode: setLightboxReadOnlyMode,
  setLightboxProvisionalFlag: setLightboxProvisionalFlag,
  clearLightboxProvisionalFlags: clearLightboxProvisionalFlags,
  showDeleteDialog: showDeleteDialog,
  closeInatModal: closeInatModal,
  submitToInat: submitToInat,
  buildSpeciesHighlightMenuItems: buildSpeciesHighlightMenuItems,
  buildSpeciesRepresentativeMenuItems: buildSpeciesRepresentativeMenuItems,
  _lbRecipeHasGeometricEdit: _lbRecipeHasGeometricEdit,
});

/* ---------- Photo renders and RAW+JPEG pairs ---------- */
Object.assign(window, {
  vireoThumbnailUrl: vireoThumbnailUrl,
  vireoPreviewUrl: vireoPreviewUrl,
  vireoRefreshEditRecipeCache: vireoRefreshEditRecipeCache,
  vireoRememberPhotoEditRecipe: vireoRememberPhotoEditRecipe,
  vireoPhotoHasOrientationEdit: vireoPhotoHasOrientationEdit,
  vireoRememberPhotoPair: vireoRememberPhotoPair,
  vireoPhotoIsRawJpegPair: vireoPhotoIsRawJpegPair,
  vireoUpdatePairSourceControls: vireoUpdatePairSourceControls,
  vireoTogglePairSource: vireoTogglePairSource,
  _vireoPairSource: _vireoPairSource,
});

/* ---------- Live state, as read-only accessors ---------- */
/** @param {string} name @param {() => unknown} get */
function publishReadOnly(name, get) {
  Object.defineProperty(window, name, {get: get, configurable: true, enumerable: true});
}
// Pages read the current lightbox session and its navigation list.
publishReadOnly('vireoLightboxSession', function() { return vireoLightboxSession; });
publishReadOnly('_lightboxPhotoList', function() { return lbState.photoList; });

/* ---------- Shared state pages also write ---------- */
/**
 * @template {keyof typeof navbarState} K
 * @param {string} name @param {K} key
 */
function publishReadWrite(name, key) {
  // A classic script that ran before this module may already have set it.
  var early = /** @type {Record<string, unknown>} */ (/** @type {unknown} */ (window))[name];
  if (early !== undefined) navbarState[key] = /** @type {typeof navbarState[K]} */ (early);
  Object.defineProperty(window, name, {
    get: function() { return navbarState[key]; },
    set: function(value) { navbarState[key] = value; },
    configurable: true,
    enumerable: true,
  });
}
publishReadWrite('_vireoShortcuts', 'shortcuts');
publishReadWrite('_vireoNativeMenuPhotoIdsOverride', 'nativeMenuPhotoIdsOverride');
