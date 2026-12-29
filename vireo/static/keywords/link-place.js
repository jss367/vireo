// The link-to-Google-place flow: the modal, submitLinkPlace, the per-row Link
// button, and the modal's close controls.

import { normalizeGooglePlaceForSubmit, placeAutocomplete } from './google-places.js';
import { state } from './state.js';
import { loadKeywords } from './loading.js';
import { keywordErrorMessage } from './merge-helpers.js';
import { showToast } from './shared.js';

// -- Link-to-Google-place flow ---------------------------------------------

/** @param {string} msg */ export function _showLinkError(msg) {
  const el = /** @type {HTMLElement} */ (document.getElementById('linkPlaceError'));
  if (!el) return;
  el.textContent = msg;
  el.style.display = 'block';
}

export function _hideLinkError() {
  const el = /** @type {HTMLElement} */ (document.getElementById('linkPlaceError'));
  if (el) el.style.display = 'none';
}

/** @param {number} keywordId @param {string} currentName */ export async function openLinkPlaceModal(keywordId, currentName) {
  const modal = /** @type {HTMLElement} */ (document.getElementById('linkPlaceModal'));
  const input = /** @type {HTMLInputElement} */ (document.getElementById('linkPlaceInput'));
  if (!modal || !input) return;

  _hideLinkError();
  state.activeLinkKeywordId = keywordId;
  input.value = currentName || '';
  modal.classList.add('open');
  // Defer focus so the modal is laid out first.
  setTimeout(function() { input.focus(); input.select(); }, 0);

  try {
    // Google cannot detach an instance from the field, so the listener of an
    // earlier one ignores its event.
    const autocomplete = await placeAutocomplete(input);
    state.activeLinkAutocomplete = autocomplete;
    autocomplete.addListener('place_changed', function() {
      if (state.activeLinkAutocomplete !== autocomplete) return;
      const place = autocomplete.getPlace();
      if (place && place.place_id && state.activeLinkKeywordId) {
        submitLinkPlace(
          state.activeLinkKeywordId,
          place.place_id,
          normalizeGooglePlaceForSubmit(place)
        );
      }
    });
  } catch(err) {
    _showLinkError(keywordErrorMessage(err));
  }
}

export function closeLinkPlaceModal() {
  const modal = /** @type {HTMLElement} */ (document.getElementById('linkPlaceModal'));
  if (modal) modal.classList.remove('open');
  state.activeLinkKeywordId = null;
  state.activeLinkAutocomplete = null;
  _hideLinkError();
}

/** @param {number} keywordId @param {string} placeId @param {KeywordPlaceSubmission|null} [placeDetails] */ export async function submitLinkPlace(keywordId, placeId, placeDetails) {
  _hideLinkError();
  /** @type {{place_id:string;place?:KeywordPlaceSubmission}} */ const body = {place_id: placeId};
  if (placeDetails) body.place = placeDetails;
  let resp;
  try {
    resp = await fetch('/api/keywords/' + keywordId + '/link-place', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    });
  } catch(err) {
    _showLinkError('Network error: ' + keywordErrorMessage(err));
    return;
  }
  if (!resp.ok) {
    /** @type {KeywordMutation} */ let body = {};
    try { body = await resp.json(); } catch(e) { /* The message below then names the HTTP status. */ }
    _showLinkError(body.message || body.error || ('Failed (HTTP ' + resp.status + ')'));
    return;
  }
  /** @type {KeywordMutation} */ let data = {};
  try { data = await resp.json(); } catch(e) { /* The link is saved; the message below uses a general name. */ }

  closeLinkPlaceModal();

  if (data.merged && typeof showToast === 'function') {
    const mergedName = (data.keyword && data.keyword.name) || 'existing keyword';
    showToast('Merged into existing "' + mergedName + '"', 'success');
  } else if (typeof showToast === 'function') {
    const linkedName = (data.keyword && data.keyword.name) || 'place';
    showToast('Linked to ' + linkedName, 'success');
  }

  // Re-fetch to pick up new place_id / coords / parent_id, and so the
  // unlinked-locations chip count updates.
  await loadKeywords();
}

// Per-row "Link..." button click handler. Bound on the body via delegation
// because rows are re-rendered by render().
export function bindLinkPlaceControls() {
  /** @type {HTMLElement} */ (document.getElementById('kwBody')).addEventListener('click', function(e) {
    if (!(e.target instanceof Element)) return; const btn = e.target.closest(/** @type {'button'} */ ('.kw-link-btn'));
    if (!btn) return;
    e.stopPropagation();
    const kwId = parseInt(btn.dataset.linkId || '', 10);
    if (!kwId) return;
    const kw = state.allKeywords.find(k => k.id === kwId);
    openLinkPlaceModal(kwId, kw ? kw.name : '');
  });

  // Modal: cancel button + click-on-overlay + Escape key.
  /** @type {HTMLButtonElement} */ (document.getElementById('linkPlaceCancel')).addEventListener(
    'click', closeLinkPlaceModal
  );
  /** @type {HTMLElement} */ (document.getElementById('linkPlaceModal')).addEventListener('click', function(e) {
    // Click on the overlay (outside .modal) closes it.
    if (e.target === this) closeLinkPlaceModal();
  });
  document.addEventListener('keydown', function(e) {
    if (e.key === 'Escape') {
      const modal = /** @type {HTMLElement} */ (document.getElementById('linkPlaceModal'));
      if (modal && modal.classList.contains('open')) closeLinkPlaceModal();
    }
  });
}
