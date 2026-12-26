// URL deep links (?model=, ?labels_fingerprint=, ?photo_id=) and their filter pills.
// ES module.

import { renderAll } from './controls.js';
import { loadPredictions } from './loading.js';
import { escapeHtml } from './shared.js';
import { state } from './state.js';

/** Opened from the Library on its whole, unfiltered library (no collection). */
export function isWholeLibraryLink() {
  var qs = new URLSearchParams(window.location.search);
  return qs.get('from') === 'library' && !qs.get('collection_id');
}

export function applyReviewQueryParams() {
  var qs = new URLSearchParams(window.location.search);
  const collection = qs.get('collection_id');
  if (collection) {
    if (!/^[1-9][0-9]*$/.test(collection)) throw new Error('Invalid review collection');
    state.currentCollection = collection;
    state.currentPhotoIdFilter = null;
  } else if (isWholeLibraryLink()) {
    // The Library's Identify tab promises the whole library, so a collection
    // or photo remembered from an earlier visit must not narrow it.
    state.currentCollection = 'all';
    state.currentPhotoIdFilter = null;
  }
  var qsModel = qs.get('model');
  var qsFp = qs.get('labels_fingerprint');
  if (qsModel) state.currentModel = qsModel;
  if (qsFp) state.currentLabelsFingerprint = qsFp;
  // Browse's prediction panel sends ambiguous predictions here rather than
  // offering a bare Accept it can't honour. Landing on the full workspace
  // queue would make the user hunt for the photo they just clicked, so the
  // deep link narrows Review to it.
  var qsPhoto = parseInt(qs.get('photo_id') || '', 10);
  if (!isNaN(qsPhoto)) state.currentPhotoIdFilter = qsPhoto;
}

// Filter pills go in #reviewFilterPills, the row under the action bar. Pills
// that land at the end of <body> sit behind the bottom-panel toggle, where
// "show all ×" can't be clicked and the user is stuck in the narrowed view.
// The body fallback must stay an *append into* the body, never a sibling of it (a
// sibling of <body> never renders): a silent no-op is exactly the failure mode
// these pills exist to prevent.
/** @param {HTMLElement} pill */ function insertFilterPill(pill) {
  var row = /** @type {HTMLElement} */ (document.getElementById('reviewFilterPills'));
  (row || document.body).appendChild(pill);
}

export function renderFingerprintFilterPill() {
  var existing = /** @type {HTMLElement} */ (document.getElementById('fpFilterPill'));
  if (existing) existing.remove();
  if (!state.currentLabelsFingerprint) return;
  var pill = document.createElement('div');
  pill.id = 'fpFilterPill';
  pill.style.cssText = 'display:inline-flex;align-items:center;gap:6px;padding:3px 10px;' +
    'border-radius:12px;background:color-mix(in srgb,var(--accent) 15%,transparent);' +
    'color:var(--accent);font-size:12px;margin:6px 0;';
  pill.innerHTML = 'Filtered to fingerprint <code>' +
    escapeHtml(state.currentLabelsFingerprint.substring(0, 12)) +
    '</code> <a href="#" id="fpFilterClear" style="color:inherit;text-decoration:none;">×</a>';
  insertFilterPill(pill);
  /** @type {HTMLElement} */ (document.getElementById('fpFilterClear')).addEventListener('click', function(e) {
    e.preventDefault();
    state.currentLabelsFingerprint = null;
    var url = new URL(window.location.href);
    url.searchParams.delete('labels_fingerprint');
    window.history.replaceState({}, '', url.toString());
    pill.remove();
    renderAll();
  });
}

export function renderPhotoFilterPill() {
  var existing = /** @type {HTMLElement} */ (document.getElementById('photoFilterPill'));
  if (existing) existing.remove();
  if (state.currentPhotoIdFilter == null) return;
  // Without this pill a one-photo queue reads as "Review is empty" — the
  // narrowing came from a deep link the user may not have noticed making.
  var pill = document.createElement('div');
  pill.id = 'photoFilterPill';
  pill.style.cssText = 'display:inline-flex;align-items:center;gap:6px;padding:3px 10px;' +
    'border-radius:12px;background:color-mix(in srgb,var(--accent) 15%,transparent);' +
    'color:var(--accent);font-size:12px;margin:6px 0;';
  pill.innerHTML = 'Showing one photo from Browse ' +
    '<a href="#" id="photoFilterClear" style="color:inherit;text-decoration:none;">' +
    'show all ×</a>';
  insertFilterPill(pill);
  /** @type {HTMLElement} */ (document.getElementById('photoFilterClear')).addEventListener('click', function(e) {
    e.preventDefault();
    state.currentPhotoIdFilter = null;
    var url = new URL(window.location.href);
    url.searchParams.delete('photo_id');
    window.history.replaceState({}, '', url.toString());
    pill.remove();
    loadPredictions();
  });
}
