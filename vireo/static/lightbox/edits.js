import { lbState } from './shared-state.js';
import {
  _lbEditRecipeByPhoto, _lbEditRecipeKnownByPhoto, _lbEditRecipeWriteSeqByPhoto,
  _lbPageDetailPhotoId, _lbPhotoDataByPhoto,
  _lbRawEditRecipeByPhoto, _lbRenderKeyByPhoto, _lbRenderVersionByPhoto, vireoLightboxSession,
  vireoLightboxViewport,
} from './state.js';
import {
  _lbApplyBoxesVisibility, _lbApplyEyeVisibility, _lbApplyMaskVisibility, _lbLoadDetections,
  _lbLoadMaskVariants, _lbRecipeHasGeometricEdit, _lbRenderEyeCrosshair,
} from './overlays.js';
import { _lbRenderDetailStatus, _lbSetPreviewLoading, _lbSrcUrl } from './source-loading.js';
import { showToast } from '../navbar-shared-helpers.js';

/** @type {Record<string, string>} */ export var _lbEditVersionByPhoto = {};
export var _lbEditWritePending = false;

export function _vireoUrlWithQueryParam(/** @type {string} */ url, /** @type {string} */ key, /** @type {string | number | boolean | null} */ value) {
  if (!url || !key || value == null || value === '') return url;
  var hash = '';
  var hashIdx = url.indexOf('#');
  if (hashIdx !== -1) {
    hash = url.slice(hashIdx);
    url = url.slice(0, hashIdx);
  }
  var joiner = url.indexOf('?') === -1 ? '?' : '&';
  return url + joiner + encodeURIComponent(key) + '=' + encodeURIComponent(value) + hash;
}

export function _vireoUrlWithRenderVersion(/** @type {string} */ url, /** @type {LightboxPhotoId | null} */ photoId) {
  if (!url || photoId == null) return url;
  var version = _lbRenderVersionByPhoto[String(photoId)];
  if (!version) return url;
  return _vireoUrlWithQueryParam(url, 'rv', version);
}

function _vireoUrlWithPhotoSource(/** @type {string} */ url, /** @type {string | null} */ source) {
  // Source is a mutable choice, unlike cache-bust params. Remove any prior
  // value before appending so toggling JPEG -> RAW cannot leave Flask reading
  // the first of two conflicting ``source`` query parameters.
  url = String(url || '')
    .replace(/([?&])source=[^&]*(&?)/, function(match, prefix, suffix) {
      return suffix ? prefix : '';
    })
    .replace(/[?&]$/, '');
  return source ? _vireoUrlWithQueryParam(url, 'source', source) : url;
}

function _vireoCleanRenderSearch(/** @type {string} */ search) {
  if (!search) return '';
  try {
    var params = new URLSearchParams(search);
    params.delete('rv');
    params.delete('er');
    params.delete('editv');
    params.delete('v');
    var qs = params.toString();
    return qs ? '?' + qs : '';
  } catch (_) {
    return String(search)
      .replace(/([?&])(rv|er|editv|v)=[^&]*&?/g, '$1')
      .replace(/\?&/, '?')
      .replace(/[?&]$/, '');
  }
}

export function _vireoBaseRenderedUrl(/** @type {string} */ src) {
  if (!src) return '';
  try {
    var parsed = new URL(src, window.location.origin);
    return parsed.pathname + _vireoCleanRenderSearch(parsed.search);
  } catch (_) {
    return String(src)
      .replace(/([?&])(rv|er|editv|v)=[^&]*&?/g, '$1')
      .replace(/\?&/, '?')
      .replace(/[?&]$/, '');
  }
}

export function _vireoBumpRenderVersion(/** @type {LightboxPhotoId | null} */ photoId) {
  if (photoId == null) return null;
  var version = Date.now() + '-' + Math.floor(Math.random() * 1000000);
  _lbRenderVersionByPhoto[String(photoId)] = version;
  return version;
}

// A RAW+JPEG pair stays one logical photo, but the user can choose which
// physical file supplies the displayed pixels. A newly discovered pair starts
// on JPEG because that file is commonly the photographer's developed result.
/** @type {Record<string, boolean>} */ export var _vireoPairKnownByPhoto = {};
/** @type {Record<string, string>} */ var _vireoPairSourceByPhoto = {};
/** @type {Record<string, string>} */ export var _vireoPairPendingSourceByPhoto = {};

/** @type {LightboxApi['vireoPhotoIsRawJpegPair']} */ export function vireoPhotoIsRawJpegPair(photo) {
  if (!photo || !photo.companion_path) return false;
  /** @type {Record<string, boolean>} */ var rawExtensions = {
    '.nef': true,
    '.cr2': true,
    '.cr3': true,
    '.arw': true,
    '.raf': true,
    '.dng': true,
    '.rw2': true,
    '.orf': true
  };
  var primaryName = photo.filename || '';
  var primaryMatch = String(primaryName).toLowerCase().match(/(\.[^./\\]+)$/);
  var primaryExt = primaryMatch ? primaryMatch[1] : '';
  if (!primaryExt) {
    primaryExt = String(photo.extension || '').toLowerCase();
    if (primaryExt && primaryExt.charAt(0) !== '.') primaryExt = '.' + primaryExt;
  }
  var companionMatch = String(photo.companion_path).toLowerCase().match(/(\.[^./\\]+)$/);
  var companionExt = companionMatch ? companionMatch[1] || '' : '';
  return !!rawExtensions[primaryExt] && (companionExt === '.jpg' || companionExt === '.jpeg');
}

/** @type {LightboxApi['vireoRememberPhotoPair']} */ export function vireoRememberPhotoPair(photo) {
  if (!photo || photo.id == null) return;
  var key = String(photo.id);
  if (vireoPhotoIsRawJpegPair(photo)) {
    _vireoPairKnownByPhoto[key] = true;
    if (!_vireoPairSourceByPhoto[key]) _vireoPairSourceByPhoto[key] = 'jpeg';
  } else if (Object.prototype.hasOwnProperty.call(photo, 'companion_path')) {
    delete _vireoPairKnownByPhoto[key];
    delete _vireoPairSourceByPhoto[key];
  }
}

export function _vireoPairSource(/** @type {LightboxPhotoId | null} */ photoId) {
  return _vireoPairSourceByPhoto[String(photoId)] || null;
}

/** @type {LightboxApi['vireoUpdatePairSourceControls']} */ export function vireoUpdatePairSourceControls(photoId) {
  if (photoId == null) return;
  var key = String(photoId);
  var paired = !!_vireoPairKnownByPhoto[key];
  var source = _vireoPairSourceByPhoto[key] || 'jpeg';
  var pending = _vireoPairPendingSourceByPhoto[key] || null;
  var text = pending
    ? 'Viewing ' + source.toUpperCase() + ' · Loading ' + pending.toUpperCase() + '…'
    : (source === 'jpeg'
      ? 'Viewing JPEG · Show RAW'
      : 'Viewing RAW · Show JPEG');

  var lightboxControl = /** @type {HTMLButtonElement | null} */ (document.getElementById('lightboxSourceControl'));
  if (lightboxControl && String(vireoLightboxSession.requestedPhotoId()) === key) {
    lightboxControl.style.display = paired ? '' : 'none';
    lightboxControl.textContent = text;
    lightboxControl.disabled = !!pending;
  }
  var detailControl = /** @type {HTMLButtonElement | null} */ (document.getElementById('detailSourceControl'));
  if (detailControl && String(_lbPageDetailPhotoId()) === key) {
    detailControl.style.display = paired ? 'block' : 'none';
    detailControl.textContent = paired
      ? 'RAW + JPEG pair · ' + text
      : '';
    detailControl.disabled = !!pending;
  }
  document.querySelectorAll('[data-pair-source-id="' + key + '"]').forEach(function(badge) {
    badge.textContent = source === 'jpeg'
      ? 'JPEG · RAW pair'
      : 'RAW · JPEG pair';
  });
}

// Queued grid images display blob URLs; retain the canonical URL for edits
// and RAW/JPEG switches, and send replacements through the same bounded queue.
export function _vireoRenderedImageSource(/** @type {HTMLImageElement} */ img) {
  return img.getAttribute('data-thumbnail-src') || img.getAttribute('src') || '';
}

export function _vireoSetRenderedImageSource(/** @type {HTMLImageElement} */ img, /** @type {string} */ url) {
  if (img.hasAttribute('data-thumbnail-src')) img.setAttribute('data-thumbnail-src', url);
  else img.src = url;
}

function _vireoPairAnchorImage(/** @type {LightboxPhotoId | null} */ photoId) {
  var key = String(photoId);
  if (String(vireoLightboxSession.requestedPhotoId()) === key) {
    return /** @type {HTMLImageElement | null} */ (document.getElementById('lightboxImg'));
  }
  if (String(_lbPageDetailPhotoId()) === key) {
    return /** @type {HTMLImageElement | null} */ (document.getElementById('detailImg'));
  }
  return /** @type {HTMLImageElement | null} */ (document.querySelector('.grid-card[data-id="' + key + '"] img'));
}

function _vireoPairAnchorStillCurrent(/** @type {HTMLImageElement | null} */ anchor, /** @type {LightboxPhotoId | null} */ photoId) {
  if (!anchor) return false;
  var key = String(photoId);
  if (anchor.id === 'lightboxImg') return String(vireoLightboxSession.requestedPhotoId()) === key;
  if (anchor.id === 'detailImg') return String(_lbPageDetailPhotoId()) === key;
  if (anchor.hasAttribute('data-thumbnail-src')) {
    // A source probe can finish after the user scrolls away. The queue will
    // not load that offscreen anchor, so do not wait for its load event while
    // leaving the source control permanently pending.
    var root = document.getElementById('gridContainer');
    var rect = anchor.getBoundingClientRect();
    var bounds = root && root.getBoundingClientRect();
    if (!bounds || !rect.width || !rect.height ||
        rect.bottom <= bounds.top || rect.top >= bounds.bottom) return false;
  }
  var card = anchor.closest ? anchor.closest('.grid-card') : null;
  return !card || String(card.getAttribute('data-id')) === key;
}

function _vireoCancelPairSourceChange(/** @type {LightboxPhotoId | null} */ photoId, /** @type {string} */ requested) {
  var key = String(photoId);
  if (_vireoPairPendingSourceByPhoto[key] !== requested) return;
  delete _vireoPairPendingSourceByPhoto[key];
  vireoUpdatePairSourceControls(photoId);
}

function _vireoPairSourceLoadFailed(/** @type {LightboxPhotoId | null} */ photoId, /** @type {string} */ requested, /** @type {HTMLImageElement | null} */ anchor, /** @type {string} */ oldSrc) {
  var key = String(photoId);
  if (_vireoPairPendingSourceByPhoto[key] !== requested) return;
  var anchorStillCurrent = (
    anchor && anchor.isConnected &&
    _vireoPairAnchorStillCurrent(anchor, photoId)
  );
  delete _vireoPairPendingSourceByPhoto[key];
  vireoUpdatePairSourceControls(photoId);
  if (anchorStillCurrent && anchor && oldSrc) {
    // A RAW edit may have finished saving while the target was loading.
    // Restore the selected source with its current recipe/render version,
    // rather than the stale URL captured before that save.
    _vireoSetRenderedImageSource(anchor, vireoRenderedUrl(
      _vireoBaseRenderedUrl(oldSrc), photoId
    ));
  }
  if (anchorStillCurrent && typeof showToast === 'function') {
    showToast('Could not load the ' + requested.toUpperCase() + ' source', 'error');
  }
}

export function _vireoPairSourceImageLoaded(/** @type {number} */ photoId, /** @type {string} */ requested, /** @type {HTMLImageElement | null} */ anchor) {
  var key = String(photoId);
  if (
    !anchor || anchor.id !== 'lightboxImg' ||
    String(vireoLightboxSession.requestedPhotoId()) !== key
  ) return;
  lbState.fullLongEdge = lbState.currentSrcKey === 'full'
    ? (Math.max(anchor.naturalWidth || 0, anchor.naturalHeight || 0) || null)
    : null;
  vireoLightboxViewport.invalidateGeometry();
  vireoLightboxViewport.recomputeNativeZoom();
  vireoLightboxViewport.applyTransform();
  if (requested === 'raw') {
    _lbLoadDetections(photoId);
    _lbRenderEyeCrosshair(_lbPhotoDataByPhoto[key]);
    _lbLoadMaskVariants(photoId);
  }
  _lbApplyBoxesVisibility();
  _lbApplyEyeVisibility();
  _lbApplyMaskVisibility();
}

function _vireoCommitPairSource(/** @type {number} */ photoId, /** @type {string} */ requested, /** @type {HTMLImageElement | null} */ anchor) {
  var key = String(photoId);
  if (_vireoPairPendingSourceByPhoto[key] !== requested) return;
  _vireoPairSourceByPhoto[key] = requested;
  delete _vireoPairPendingSourceByPhoto[key];
  vireoUpdatePairSourceControls(photoId);
  _vireoPairSourceImageLoaded(photoId, requested, anchor);
  if (typeof vireoRefreshPhotoRenders === 'function') {
    vireoRefreshPhotoRenders([photoId]);
  }
}

/** @type {LightboxApi['vireoTogglePairSource']} */ export function vireoTogglePairSource(photoId) {
  if (photoId == null || !_vireoPairKnownByPhoto[String(photoId)]) return;
  var key = String(photoId);
  if (_vireoPairPendingSourceByPhoto[key]) return;
  var requested = _vireoPairSourceByPhoto[key] === 'raw'
    ? 'jpeg'
    : 'raw';
  const anchor = _vireoPairAnchorImage(photoId);
  var oldSrc = anchor ? _vireoRenderedImageSource(anchor) : '';
  var base = oldSrc ? _vireoBaseRenderedUrl(oldSrc) : '/thumbnails/' + key + '.jpg';
  _vireoBumpRenderVersion(photoId);
  var targetUrl = vireoRenderedUrl(base, photoId, requested);
  _vireoPairPendingSourceByPhoto[key] = requested;
  vireoUpdatePairSourceControls(photoId);

  // Validate the target without disturbing the currently displayed pixels.
  // Once it is decoded, swap the visible anchor and commit the label/state only
  // from that image's load event. A failed request leaves the old source intact.
  var probe = new Image();
  probe.onload = function() {
    if (_vireoPairPendingSourceByPhoto[key] !== requested) return;
    if (
      !anchor || !anchor.isConnected ||
      !_vireoPairAnchorStillCurrent(anchor, photoId)
    ) {
      _vireoCancelPairSourceChange(photoId, requested);
      return;
    }
    function cleanup() { if (!anchor) return;
      anchor.removeEventListener('load', loaded);
      anchor.removeEventListener('error', failed);
      anchor.removeEventListener('vireo:thumbnail-cancelled', cancelled);
    }
    function loaded() {
      cleanup();
      if (!_vireoPairAnchorStillCurrent(anchor, photoId)) {
        _vireoCancelPairSourceChange(photoId, requested);
        return;
      }
      _vireoCommitPairSource(photoId, requested, anchor);
    }
    function cancelled() {
      cleanup();
      _vireoCancelPairSourceChange(photoId, requested);
      if (anchor) _vireoSetRenderedImageSource(anchor, oldSrc);
    }
    function failed() {
      cleanup();
      _vireoPairSourceLoadFailed(photoId, requested, anchor, oldSrc);
    }
    anchor.addEventListener('load', loaded);
    anchor.addEventListener('error', failed);
    anchor.addEventListener('vireo:thumbnail-cancelled', cancelled);
    if (_vireoPairAnchorStillCurrent(anchor, photoId)) {
      _vireoSetRenderedImageSource(anchor, targetUrl);
    } else {
      cleanup();
      _vireoCancelPairSourceChange(photoId, requested);
    }
  };
  probe.onerror = function() {
    _vireoPairSourceLoadFailed(photoId, requested, anchor, oldSrc);
  };
  probe.src = targetUrl;
}

/** @type {LightboxApi['vireoRefreshPhotoRenders']} */ export function vireoRefreshPhotoRenders(photoIds) {
  if (!Array.isArray(photoIds)) photoIds = [photoIds];
  /** @type {Record<string, boolean>} */ var idSet = {};
  photoIds.forEach(function(id) {
    if (id == null) return;
    idSet[String(id)] = true;
  });
  if (!Object.keys(idSet).length) return;
  var imgs = /** @type {NodeListOf<HTMLImageElement>} */ (document.querySelectorAll('img[src], img[data-thumbnail-src]'));
  imgs.forEach(function(img) {
    var attr = _vireoRenderedImageSource(img);
    var base = _vireoBaseRenderedUrl(attr);
    Object.keys(idSet).forEach(function(id) {
      if (
        base.indexOf('/thumbnails/' + id + '.jpg') === 0 ||
        base.indexOf('/photos/' + id + '/full') === 0 ||
        base.indexOf('/photos/' + id + '/original') === 0 ||
        base.indexOf('/photos/' + id + '/preview?') === 0
      ) {
        _vireoSetRenderedImageSource(img, vireoRenderedUrl
          ? vireoRenderedUrl(base, id)
          : _vireoUrlWithRenderVersion(base, id));
      }
    });
  });
  try {
    document.dispatchEvent(new CustomEvent('lightbox:renderchanged', {
      detail: { photoIds: Object.keys(idSet).map(function(id) { return parseInt(id, 10); }) },
    }));
  } catch (_) {}
}

/** @type {LightboxApi['vireoRenderedUrl']} */ export function vireoRenderedUrl(url, photoId, sourceOverride) {
  var source = sourceOverride || (photoId == null ? null : _vireoPairSource(photoId));
  if (source) url = _vireoUrlWithPhotoSource(url, source);
  var recipeKey = _vireoPhotoRenderKey(photoId);
  if (recipeKey) url = _vireoUrlWithQueryParam(url, 'er', recipeKey);
  return _vireoUrlWithRenderVersion(url, photoId);
}

// The `er` fingerprint for a photo: the server's key when the payload carried
// one, otherwise a fingerprint of the recipe we hold. Both exist because they
// go stale at different moments — the server key is authoritative on page load
// and after a refetch, while a recipe this page just wrote is newer than any
// key the last payload carried.
function _vireoPhotoRenderKey(/** @type {LightboxPhotoId | null} */ photoId) {
  if (photoId == null) return '';
  var serverKey = _lbRenderKeyByPhoto[String(photoId)];
  if (serverKey) return serverKey;
  var recipe = _lbRawEditRecipeByPhoto[String(photoId)];
  if (recipe === undefined) recipe = _lbEditRecipeByPhoto[String(photoId)];
  return _vireoEditRecipeCacheKey(recipe);
}

/** @returns {string} */ export function vireoThumbnailUrl(/** @type {LightboxPhoto | LightboxPhotoId | null} */ photoOrId) {
  var photo = photoOrId && typeof photoOrId === 'object' ? photoOrId : null;
  var photoId = photo ? (photo.photo_id != null ? photo.photo_id : photo.id) : (typeof photoOrId === 'object' ? null : photoOrId);
  if (photoId == null) return '';
  if (photo && typeof vireoRememberPhotoPair === 'function') {
    vireoRememberPhotoPair(photo);
  }
  if (
    photo &&
    Object.prototype.hasOwnProperty.call(photo, 'edit_recipe') &&
    typeof photo.edit_recipe !== 'undefined' &&
    typeof vireoRememberPhotoEditRecipe === 'function'
  ) {
    vireoRememberPhotoEditRecipe(photoId, photo.edit_recipe, {
      skipIfLocallyWritten: true
    });
  }
  if (
    photo &&
    Object.prototype.hasOwnProperty.call(photo, 'render_key') &&
    typeof vireoRememberPhotoRenderKey === 'function'
  ) {
    vireoRememberPhotoRenderKey(photoId, photo.render_key, {
      skipIfLocallyWritten: true
    });
  }
  var url = '/thumbnails/' + photoId + '.jpg';
  return vireoRenderedUrl
    ? vireoRenderedUrl(url, photoId)
    : _vireoUrlWithRenderVersion(url, photoId);
}

export function vireoCacheBustedPhotoUrl(/** @type {LightboxPhotoId | null} */ photoId, /** @type {string} */ url) {
  url = String(url || '')
    .replace(/([?&])editv=[^&]*(&?)/, function(match, prefix, suffix) {
      return suffix ? prefix : '';
    })
    .replace(/([?&])v=[^&]*(&?)/, function(match, prefix, suffix) {
      return suffix ? prefix : '';
    })
    .replace(/[?&]$/, '');
  url = vireoRenderedUrl
    ? vireoRenderedUrl(url, photoId)
    : _vireoUrlWithRenderVersion(url, photoId);
  var version = _lbEditVersionByPhoto[String(photoId)];
  if (version) url = _vireoUrlWithQueryParam(url, 'editv', version);
  return url;
}

export function vireoPreviewUrl(/** @type {LightboxPhotoId | null} */ photoId, /** @type {number | undefined} */ size = undefined) {
  return vireoCacheBustedPhotoUrl(photoId, '/photos/' + photoId + '/preview?size=' + (size || 1920));
}


/** @returns {LightboxRecipe} */ export function _lbCloneEditRecipe(/** @type {LightboxRecipe | null | undefined} */ recipe) {
  if (!recipe || typeof recipe !== 'object') return {};
  /** @type {LightboxRecipe} */ var out = {};
  if (recipe.rotation) out.rotation = recipe.rotation;
  if (Math.abs(Number(recipe.straighten || 0)) > 1e-9) {
    out.straighten = Number(recipe.straighten);
  }
  if (recipe.flip && typeof recipe.flip === 'object') {
    out.flip = {};
    if (recipe.flip.horizontal) out.flip.horizontal = true;
    if (recipe.flip.vertical) out.flip.vertical = true;
    if (!Object.keys(out.flip).length) delete out.flip;
  }
  if (recipe.crop && typeof recipe.crop === 'object') {
    out.crop = {
      x: recipe.crop.x,
      y: recipe.crop.y,
      w: recipe.crop.w,
      h: recipe.crop.h,
    };
  }
  if (recipe.adjustments && typeof recipe.adjustments === 'object') {
    out.adjustments = Object.assign({}, recipe.adjustments);
  }
  return out;
}

function _vireoHashString(/** @type {string} */ s) {
  var hash = 5381;
  for (var i = 0; i < s.length; i++) {
    hash = ((hash << 5) + hash) ^ s.charCodeAt(i);
  }
  return (hash >>> 0).toString(36);
}

// Must equal image_edits.EDIT_MATH_VERSION. Folded into the `er` query
// param below so a math bump invalidates the browser cache for every
// edited render — server-side purges alone are not enough because the
// thumbnail response is `Cache-Control: public, max-age=86400`, so a user
// who viewed an edited photo before the deploy would otherwise keep
// seeing the old bytes from their own browser cache until they expire.
// test_edit_math_version_template_constant_matches_python locks the two
// constants together.
var _VIREO_EDIT_MATH_VERSION = 15;

// Stable stringify: sort object keys at every depth so a fingerprint tracks
// the recipe's *content*. Two payloads can serialize the same recipe with
// different property order, and JSON.stringify would hash them differently —
// which costs a needless refetch of an image that did not change.
/** @returns {string} */ function _vireoCanonicalRecipeJson(/** @type {unknown} */ value) {
  if (Array.isArray(value)) {
    return '[' + value.map(_vireoCanonicalRecipeJson).join(',') + ']';
  }
  if (value && typeof value === 'object') {
    return '{' + Object.keys(value).sort().map(function(key) {
      return JSON.stringify(key) + ':' + _vireoCanonicalRecipeJson(/** @type {Record<string, unknown>} */ (value)[key]);
    }).join(',') + '}';
  }
  return JSON.stringify(value === undefined ? null : value);
}

// Fingerprint the *whole* recipe, including sections the lightbox does not model.
// ``_lbCloneEditRecipe(recipe)`` models only
// rotation/straighten/flip/crop/adjustments, so hashing it would fingerprint
// a recipe whose only edit lives in the ``local`` section identically to no
// edit at all, and the grid would keep serving the pre-edit thumbnail out of
// the browser cache for the full 24h max-age. Prefer ``render_key`` from the server (see
// ``_vireoPhotoRenderKey``); this is the fallback for payloads that predate
// it and for recipes this page wrote itself.
export function _vireoEditRecipeCacheKey(/** @type {LightboxRecipe | null | undefined} */ recipe) {
  if (!_lbRecipeHasEdits(recipe)) return '';
  return _vireoHashString(_vireoCanonicalRecipeJson(recipe))
    + '.m' + _VIREO_EDIT_MATH_VERSION;
}

export function _lbRecipeHasEdits(/** @type {LightboxRecipe | null | undefined} */ recipe) {
  return !!(recipe && typeof recipe === 'object' && Object.keys(recipe).some(function(k) {
    return k !== 'version';
  }));
}

function _lbRecipeHasOrientation(/** @type {LightboxRecipe | null | undefined} */ recipe) {
  return !!(
    recipe &&
    typeof recipe === 'object' &&
    (recipe.rotation || (recipe.flip && (recipe.flip.horizontal || recipe.flip.vertical)))
  );
}

export function _lbCurrentRecipeHasOrientation() {
  if (vireoLightboxSession.requestedPhotoId() == null) return false;
  return _lbRecipeHasOrientation(_lbEditRecipeByPhoto[String(vireoLightboxSession.requestedPhotoId())]);
}

/** @type {LightboxApi['vireoPhotoHasOrientationEdit']} */ export function vireoPhotoHasOrientationEdit(photoId) {
  if (photoId == null) return false;
  return _lbRecipeHasGeometricEdit(_lbEditRecipeByPhoto[String(photoId)]);
}

/** @type {LightboxApi['vireoRememberPhotoEditRecipe']} */ export function vireoRememberPhotoEditRecipe(photoId, recipe, options) {
  if (options && options.skipIfLocallyWritten && _lbEditRecipeWriteSeqFor(photoId)) return;
  _lbRememberEditRecipe(photoId, recipe);
}

// Record the server's render key for a photo. Call this *after* remembering
// the recipe it belongs to: ``_lbRememberEditRecipe`` drops any key it holds,
// because every other caller of it is a local write whose recipe is newer than
// the key the last payload carried.
/** @type {LightboxApi['vireoRememberPhotoRenderKey']} */
export function vireoRememberPhotoRenderKey(photoId, renderKey, options) {
  if (photoId == null) return;
  if (options && options.skipIfLocallyWritten && _lbEditRecipeWriteSeqFor(photoId)) return;
  if (renderKey) _lbRenderKeyByPhoto[String(photoId)] = String(renderKey);
  else delete _lbRenderKeyByPhoto[String(photoId)];
}

export function _lbRememberEditRecipe(/** @type {LightboxPhotoId | null} */ photoId, /** @type {LightboxRecipe | null | undefined} */ recipe) {
  if (photoId == null) return;
  var numericId = Number(photoId);
  // Keep the unclipped recipe for fingerprinting, and drop any server render
  // key we were holding: this recipe is the newer of the two.
  _lbRawEditRecipeByPhoto[String(photoId)] = recipe || null;
  delete _lbRenderKeyByPhoto[String(photoId)];
  var storedRecipe = _lbCloneEditRecipe(recipe);
  var currentRecipe = _lbRecipeHasEdits(storedRecipe) ? storedRecipe : null;
  _lbEditRecipeByPhoto[String(photoId)] = storedRecipe;
  _lbEditRecipeKnownByPhoto[String(photoId)] = true;
  // The list entry is re-read as the photo's recipe on the next open, so give
  // it the unclipped recipe. The clipped clone drops ``version`` and ``local``;
  // fingerprinting it against the server's copy reports an edit that never
  // happened, and that reload resets a 1:1 view to fit on arrow navigation.
  var p = lbState.photoList.find(function(x) { return x.id === numericId; });
  if (p) p.edit_recipe = _lbRecipeHasEdits(recipe) ? recipe : null;
  if (vireoLightboxSession.requestedPhotoId() === numericId) {
    lbState.currentEditRecipe = currentRecipe;
  }
  _lbApplyEditButtonState();
}

// The recipe held for a photo with every section intact, or null when it has no
// edits. The layout copy in ``_lbEditRecipeByPhoto`` holds only the
// sections the lightbox models.
/** @returns {LightboxRecipe | null} */
export function _lbHeldEditRecipe(/** @type {LightboxPhotoId | null} */ photoId) {
  var recipe = _lbRawEditRecipeByPhoto[String(photoId)];
  if (recipe === undefined) recipe = _lbEditRecipeByPhoto[String(photoId)];
  return _lbRecipeHasEdits(recipe) ? _lbCloneRecipe(recipe) : null;
}

export function _lbEditRecipeWriteSeqFor(/** @type {LightboxPhotoId | null} */ photoId) {
  if (photoId == null) return 0;
  return _lbEditRecipeWriteSeqByPhoto[String(photoId)] || 0;
}

export function _lbMarkEditRecipeWrite(/** @type {LightboxPhotoId | null} */ photoId) {
  if (photoId == null) return;
  lbState.editRecipeWriteSeq += 1;
  _lbEditRecipeWriteSeqByPhoto[String(photoId)] = lbState.editRecipeWriteSeq;
}

function _lbCurrentEditRecipeClone() {
  if (vireoLightboxSession.requestedPhotoId() == null) return {};
  return _lbCloneEditRecipe(_lbEditRecipeByPhoto[String(vireoLightboxSession.requestedPhotoId())]);
}


export function _lbApplyEditButtonState() {
  var recipe = _lbCurrentEditRecipeClone();
  var hasOrientation = _lbRecipeHasOrientation(recipe);
  var known = vireoLightboxSession.requestedPhotoId() != null && !!_lbEditRecipeKnownByPhoto[String(vireoLightboxSession.requestedPhotoId())];
  var ids = [
    'lightboxRotateLeft',
    'lightboxRotateRight',
    'lightboxFlipHorizontal',
    'lightboxFlipVertical',
    'lightboxResetEdit',
  ];
  ids.forEach(function(id) {
    var btn = /** @type {HTMLButtonElement | null} */ (document.getElementById(id));
    if (!btn) return;
    btn.disabled = _lbEditWritePending || vireoLightboxSession.requestedPhotoId() == null || !known || (id === 'lightboxResetEdit' && !hasOrientation);
  });
}

export function _lbSetEditBusy(/** @type {boolean} */ busy) {
  _lbEditWritePending = !!busy;
  _lbApplyEditButtonState();
}

export function _lbReloadCurrentRenderAfterEdit(/** @type {number} */ photoId) {
  if (vireoLightboxSession.requestedPhotoId() !== photoId) return;
  vireoLightboxSession.cancelOriginal();
  const img = /** @type {HTMLImageElement | null} */ (document.getElementById('lightboxImg'));
  var wrap = document.getElementById('lightboxWrap');
  if (!img) return;
  vireoLightboxViewport.resetForEdit();
  lbState.currentSrcKey = 'full';
  lbState.fullLongEdge = null;
  lbState.originalUnavailable = false;
  vireoLightboxSession.cancelSwap();
  lbState.desiredSrcKey = null;
  lbState.progressiveTargetKey = null;
  // Cancelling the scheduled swap and clearing the desired key makes the old
  // preloader callbacks return as stale, so nothing else will ever turn this
  // off. Left set, the phase stays 'sharpening' with no request behind it.
  _lbSetPreviewLoading(false);
  if (wrap) wrap.classList.remove('zoomed');
  vireoLightboxViewport.applyTransform();
  // Replacing img.onload/onerror orphans handleInitialImageLoad when the
  // metadata fetch beats the initial image, so this reload inherits the job of
  // ending that photo's initial load -- otherwise nothing ever clears the
  // pending decode and the chip stays on Loading indefinitely. The flag is
  // cleared on completion, not here: the reload is itself a load in flight.
  img.onload = function() {
    img.onload = null;
    img.onerror = null;
    if (vireoLightboxSession.requestedPhotoId() !== photoId) return;
    lbState.initialDecodePending = false;
    if (img.naturalWidth) {
      lbState.fullLongEdge = Math.max(img.naturalWidth, img.naturalHeight);
    }
    vireoLightboxViewport.recomputeNativeZoom();
    vireoLightboxViewport.applyTransform();
    // Settle the load this reload displaced. It schedules the neighbours and
    // renders the status itself, so only do that work when there was nothing
    // pending, as when applying a subject suggestion after opening.
    if (!vireoLightboxSession.finishInitialLoad()) {
      _lbRenderDetailStatus();
      vireoLightboxSession.scheduleOriginal(photoId);
    }
  };
  img.onerror = function() {
    img.onload = null;
    img.onerror = null;
    if (vireoLightboxSession.requestedPhotoId() !== photoId) return;
    lbState.initialDecodePending = false;
    // Nothing is going to render. Hand the displaced load its failure path,
    // which commits the incoming photo's identity before bringing the controls
    // back -- unfreezing without that hands the user live controls against the
    // outgoing photo's filename and counter.
    if (!vireoLightboxSession.abandonInitialLoad()) _lbRenderDetailStatus();
    if (typeof showToast === 'function') {
      showToast('Could not reload edited photo', 'error');
    }
  };
  img.src = _lbSrcUrl(photoId, 'full');
  _lbLoadDetections(photoId);
  _lbRenderEyeCrosshair(_lbPhotoDataByPhoto[String(photoId)]);
  _lbApplyMaskVisibility();
  _lbLoadMaskVariants(photoId);
}


export function _lbTransformPointByRecipe(/** @type {number} */ x, /** @type {number} */ y, /** @type {LightboxRecipe | null | undefined} */ recipe) {
  recipe = recipe || {};
  var rotation = Number(recipe.rotation) || 0;
  var nx = x;
  var ny = y;
  if (rotation === 90) {
    nx = 1 - y;
    ny = x;
  } else if (rotation === 180) {
    nx = 1 - x;
    ny = 1 - y;
  } else if (rotation === 270) {
    nx = y;
    ny = 1 - x;
  }
  var flip = recipe.flip || {};
  if (flip.horizontal) nx = 1 - nx;
  if (flip.vertical) ny = 1 - ny;
  return {
    x: Math.max(0, Math.min(1, nx)),
    y: Math.max(0, Math.min(1, ny)),
  };
}

export function _lbTransformBoxByRecipe(/** @type {LightboxCrop} */ box, /** @type {LightboxRecipe | null | undefined} */ recipe) {
  recipe = recipe || {};
  var x = Number(box.x);
  var y = Number(box.y);
  var w = Number(box.w);
  var h = Number(box.h);
  if (!Number.isFinite(x) || !Number.isFinite(y) || !Number.isFinite(w) || !Number.isFinite(h)) return box;
  var rotation = Number(recipe.rotation) || 0;
  var nx = x;
  var ny = y;
  var nw = w;
  var nh = h;
  if (rotation === 90) {
    nx = 1 - (y + h);
    ny = x;
    nw = h;
    nh = w;
  } else if (rotation === 180) {
    nx = 1 - (x + w);
    ny = 1 - (y + h);
  } else if (rotation === 270) {
    nx = y;
    ny = 1 - (x + w);
    nw = h;
    nh = w;
  }
  var flip = recipe.flip || {};
  if (flip.horizontal) nx = 1 - (nx + nw);
  if (flip.vertical) ny = 1 - (ny + nh);
  nx = Math.max(0, Math.min(1, nx));
  ny = Math.max(0, Math.min(1, ny));
  nw = Math.max(0, Math.min(1 - nx, nw));
  nh = Math.max(0, Math.min(1 - ny, nh));
  return { x: nx, y: ny, w: nw, h: nh };
}

/** @param {LightboxRecipe | null | undefined} recipe @returns {LightboxRecipe} */ export function _lbCloneRecipe(recipe) {
  if (!recipe) return {};
  try {
    return JSON.parse(JSON.stringify(recipe));
  } catch (_) {
    return {};
  }
}
