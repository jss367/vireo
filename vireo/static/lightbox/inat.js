import { _lbGuardReadOnly, _lbPageBrowseDisabledHint } from './state.js';
import {bindCoordinates, bindPreview, bindTags, chooseObservation, choosePhoto, directFields, photoPreview, validRadius} from './inat-review.js';
import {addCopies, copySettings, showCopies} from './inat-copies.js';
import {refreshDuplicateChecks, startDuplicateChecks, stopDuplicateChecks} from './inat-duplicates.js';
import {bindViews, orderedViews} from './inat-views.js';
import { editInatReview, takeInatReview } from '../navbar-edit-nav.js';
import { bindExternalLinks, safeEventSource, safeFetch, showToast } from '../navbar-shared-helpers.js';

const { postOperation } = window.vireoOperations;

/* ---------- iNat Submission ---------- */
/** @type {number | null} */ var _inatEscToken = null;

/** @type {InatQueueItem[]} */ export var inatQueue = [];
var _inatSubmitOwner = 0;
var _inatSubmitting = false;  // true while inatDoSubmit's loop is running
var _inatCancelled = false;   // set by closeInatModal to stop the loop gracefully
/** @type {InatPreparationFailure[]} */ var _inatQuickFailures = [];
var _inatModalGeneration = 0;
let preparationRequest = 0;
/** @type {EventSource | null} */ export var _inatExportStream = null;

function _closeInatExportStream() {
  if (!_inatExportStream) return;
  try { _inatExportStream.close(); } catch(e) { /* The stream is closed already. */ }
  _inatExportStream = null;
}

/** The name iNaturalist receives for one species option. @param {InatSpeciesOption} option */
function _inatOptionTaxon(option) {
  return option.scientific_name || option.species || '';
}

/** @returns {InatQueueItem} */
function _inatQueueItem(/** @type {number} */ photoId, /** @type {InatPreparedPhoto} */ data) {
  var options = (data.species_options || []).filter(function(option) { return !!_inatOptionTaxon(option); });
  // The single-valued fields stay the default; a photo with only a
  // confirmed keyword (no prediction) starts from that keyword instead of
  // an empty taxon.
  var first = options[0];
  var taxon = data.scientific_name || data.species || (first ? _inatOptionTaxon(first) : '');
  return {
    photo_id: photoId,
    cardIndex: 0,
    tags: [...new Set(data.tag_options || [])].map(name => ({name, included: false})),
    oauth_login: data.oauth_login,
    taxon_name: taxon,
    species_options: options,
    location_pick: data.location_pick || null,
    observed_on: data.timestamp ? data.timestamp.substring(0, 10) : '',
    latitude: data.latitude != null ? data.latitude : '',
    longitude: data.longitude != null ? data.longitude : '',
    positional_accuracy: data.positional_accuracy,
    description: '',
    geoprivacy: 'open',
    filename: data.filename,
    folder_id: data.folder_id,
    additional_photo_ids: [],
    edit_recipe: data.edit_recipe,
    publication_recipe: data.publication_recipe,
    publication_token: data.publication_token,
    saved_token: data.saved_token,
    publication_warning: data.publication_warning,
    already_submitted: data.already_submitted,
    existing_url: data.existing_observation_url,
    upload_url: data.upload_url,
  };
}

/**
 * Why the species the dialog will send is not the classifier's
 * highest-scored guess for its subject: a nearby-species list chose it. The
 * server writes the sentence (nearby_species.explain_pick), for the
 * prefilled taxon and for each species option. ``item.location_pick`` holds
 * the sentence of the species now chosen, so the note follows the picker.
 *
 * @param {InatQueueItem} item @param {number} idx
 */
function _inatLocationPickHtml(item, idx) {
  return '<p id="inatLocationPick' + idx + '" class="inat-location-pick" style="font-size:12px;color:var(--text-secondary);margin:6px 0 0;"' +
    (item.location_pick ? '' : ' hidden') + '>' + escapeHtml(_inatLocationPickText(item)) + '</p>';
}

/** @param {InatQueueItem} item */
function _inatLocationPickText(item) {
  return item.location_pick ? 'By location: ' + item.location_pick : '';
}

/** Show the chosen species' sentence, or hide the note when no list chose it. @param {number} idx */
function _inatShowLocationPick(idx) {
  var note = document.getElementById('inatLocationPick' + idx);
  var item = inatQueue.find(entry => entry.cardIndex === idx);
  if (!note || !item) return;
  note.textContent = _inatLocationPickText(item);
  note.hidden = !item.location_pick;
}

/** @param {InatSpeciesOption} option */
function _inatOptionLabel(option) {
  var name = option.species || option.scientific_name || '';
  if (option.scientific_name && option.scientific_name !== name) name += ' (' + option.scientific_name + ')';
  var source = option.source === 'confirmed' ? 'confirmed'
    : Math.round(100 * (option.confidence || 0)) + '% prediction';
  return name + ' · ' + source;
}

/**
 * A multi-species photo can be submitted with one identification or none.
 * Keep an explicit omission when switching from quick to direct submission.
 *
 * @param {InatQueueItem} item @param {number} idx
 */
function _inatSpeciesChoiceHtml(item, idx) {
  var options = item.species_options || [];
  if (options.length < 2) return '';
  var current = options.findIndex(function(option) { return _inatOptionTaxon(option) === item.taxon_name; });
  if (item.taxon_name && current < 0) current = options.findIndex(function(option) { return option.primary; });
  var names = options.map(function(option) { return option.species || option.scientific_name; }).join(', ');
  return '<div class="inat-species-choice">' +
    '<p id="inatSpeciesNote' + idx + '">This photo has ' + options.length + ' species: ' + escapeHtml(names) +
      '. Choose one species to send or select “No species” to leave the identification blank.</p>' +
    '<select id="inatSpecies' + idx + '" data-inat-species="' + idx + '" aria-label="Species to send to iNaturalist">' +
    options.map(function(option, oi) {
      return '<option value="' + oi + '"' + (oi === current ? ' selected' : '') + '>' + escapeHtml(_inatOptionLabel(option)) + '</option>';
    }).join('') +
    '<option value=""' + (item.taxon_name ? '' : ' selected') + '>No species</option>' +
    '</select></div>';
}

/**
 * Bind each species picker in ``root``: choosing a species updates the
 * queued taxon and calls ``onChange`` with the card index and taxon.
 *
 * @param {HTMLElement} root @param {(idx: number, taxon: string) => void} onChange
 */
function _inatBindSpeciesChoices(root, onChange) {
  root.querySelectorAll('select[data-inat-species]').forEach(function(node) {
    var select = /** @type {HTMLSelectElement} */ (node);
    var idx = Number(select.getAttribute('data-inat-species'));
    const item = inatQueue.find(entry => entry.cardIndex === idx);
    if (!item) return;
    const options = item.species_options || [];
    select.addEventListener('change', function() {
      const option = select.value === '' ? null : options[Number(select.value)];
      item.taxon_name = option ? _inatOptionTaxon(option) : '';
      item.location_pick = option?.location_pick || null;
      _inatShowLocationPick(idx);
      onChange(idx, item.taxon_name);
    });
    // A typed identification can also clear or replace the selection.
    const input = /** @type {HTMLInputElement | null} */ (root.querySelector('#inatTaxon' + idx));
    input?.addEventListener('input', function() {
      item.taxon_name = input.value.trim();
      const match = options.findIndex(option => _inatOptionTaxon(option) === item.taxon_name);
      select.value = item.taxon_name ? String(match) : '';
      item.location_pick = options[match]?.location_pick || null;
      _inatShowLocationPick(idx);
    });
  });
}

/** Quick mode: the taxon line follows the picked species. @param {number} idx @param {string} taxon */
function _inatQuickSpeciesChanged(idx, taxon) {
  var text = document.getElementById('inatTaxonText' + idx);
  if (text) text.textContent = taxon || 'No species';
  const include = /** @type {HTMLInputElement} */ (document.getElementById('inatIncludeTaxon' + idx));
  if (!taxon || include.disabled) include.checked = !!taxon;
  include.disabled = !taxon;
}

/** Direct mode: the editable taxon field takes the picked species. @param {number} idx @param {string} taxon */
function _inatDirectSpeciesChanged(idx, taxon) {
  var input = /** @type {HTMLInputElement | null} */ (document.getElementById('inatTaxon' + idx));
  if (input) input.value = taxon;
}

/** @param {{latitude: string|number|null, longitude: string|number|null}} location */
function usableInatCoordinates({latitude, longitude}) {
  return latitude != null && longitude != null && String(latitude).trim() !== '' && String(longitude).trim() !== '' &&
    Math.abs(Number(latitude)) <= 90 && Math.abs(Number(longitude)) <= 180;
}

/** The quick dialog's "Include with this photo" choices. @param {InatQueueItem} item @param {number} idx */
function _inatQuickOptions(item, idx) {
  var hasTaxon = !!item.taxon_name;
  var hasDate = !!item.observed_on;
  var hasLocation = usableInatCoordinates(item);
  var taxonText = hasTaxon ? item.taxon_name : 'No detected taxon';
  var dateText = hasDate ? item.observed_on : 'No observation date';
  var locationText = hasLocation
    ? String(item.latitude) + ', ' + String(item.longitude) + (item.positional_accuracy ? ' · ±' + item.positional_accuracy + ' m' : '')
    : 'No location';
  return `<fieldset class="inat-quick">
    <legend>Include with this photo</legend>
    <label><input id="inatIncludeTaxon${idx}" type="checkbox"${hasTaxon ? ' checked' : ' disabled'}>
      Taxon <span id="inatTaxonText${idx}">${escapeHtml(taxonText)}</span></label>
    <label><input id="inatIncludeDate${idx}" type="checkbox"${hasDate ? ' checked' : ' disabled'}>
      Date <span>${escapeHtml(dateText)}</span></label>
    <label><input id="inatIncludeLocation${idx}" type="checkbox"${hasLocation ? ' checked' : ' disabled'}>
      Location (JPEG and upload link) <span>${escapeHtml(locationText)}</span></label>
    <label><input id="inatIncludeDescription${idx}" type="checkbox"> Description</label>
    <textarea id="inatQuickDescription${idx}" aria-label="Description" placeholder="Optional" rows="2"></textarea>
  </fieldset>
  <div class="inat-tags"></div>
  <div class="inat-links">
    <a href="${escapeAttr(item.upload_url || 'https://www.inaturalist.org/observations/upload')}" target="_blank" rel="noopener"
      data-inat-upload="${idx}">Open Upload Page</a>
    <button type="button" class="inat-secondary" data-inat-copy-url="${idx}">Copy URL</button>
  </div>`;
}

async function _inatOpenUrl(/** @type {string} */ url) {
  try {
    if (typeof openExternal === 'function') {
      return await openExternal(url);
    }
  } catch(e) { /* The caller shows the failure. */ }
  return false;
}

function _inatQuickUploadUrl(/** @type {number} */ idx) {
  var item = inatQueue.find(entry => entry.cardIndex === idx); if (!item) return 'https://www.inaturalist.org/observations/upload';
  var base = (item && item.upload_url) || 'https://www.inaturalist.org/observations/upload';
  base = base.split('?')[0] || base;
  var params = [];
  var taxon = /** @type {HTMLInputElement} */ (document.getElementById('inatIncludeTaxon' + idx));
  var date = /** @type {HTMLInputElement} */ (document.getElementById('inatIncludeDate' + idx));
  var location = /** @type {HTMLInputElement} */ (document.getElementById('inatIncludeLocation' + idx));
  if (taxon && taxon.checked && item.taxon_name) {
    params.push('taxon_name=' + encodeURIComponent(item.taxon_name));
  }
  if (date && date.checked && item.observed_on) {
    params.push('observed_on=' + encodeURIComponent(item.observed_on));
  }
  if (location && location.checked && usableInatCoordinates(item)) {
    params.push('lat=' + encodeURIComponent(String(item.latitude)));
    params.push('lng=' + encodeURIComponent(String(item.longitude)));
  }
  return base + (params.length ? '?' + params.join('&') : '');
}

async function _openInatQuickUploadNative(/** @type {string} */ url) {
  if (await _inatOpenUrl(url)) {
    showToast('Opened iNaturalist in your browser.', 'success');
    return;
  }
  if (typeof showExternalOpenFailure === 'function') {
    showExternalOpenFailure(
      url,
      'Vireo could not open iNaturalist. Retry or copy the upload URL below.'
    );
  }
}

function openInatQuickUpload(/** @type {MouseEvent | undefined} */ event, /** @type {number} */ idx) {
  var url = _inatQuickUploadUrl(idx);
  var link = event && event.currentTarget;
  if (link instanceof HTMLAnchorElement) link.href = url;

  if (typeof isVireoDesktop === 'function' && isVireoDesktop()) {
    if (event) event.preventDefault();
    _openInatQuickUploadNative(url);
    return false;
  }

  // The loopback page can occasionally load without Tauri's IPC globals.
  // Preserve a real link in that case: a normal browser opens a new tab, and
  // the native shell's on_new_window hook sends the URL to the OS browser.
  // Stop propagation so the delegated external-link handler does not replace
  // this fallback with the unavailable IPC path.
  if (event) event.stopPropagation();
  return true;
}

function copyInatQuickUploadUrl(/** @type {number} */ idx) {
  return copyExternalUrl(_inatQuickUploadUrl(idx));
}

// Only observation fields belong to the draft. The manual token lives in
// the separate account form and must never travel with the photos.
function reviewFields() {
  return document.querySelectorAll(/** @type {'input'} */ ('#inatPrepareBatch, #inatCards input[id], #inatCards select[id], #inatCards textarea[id]'));
}

/** @param {InatQueueItem} item @param {boolean} quick @param {InatPreparationFailure[]} failures */
function editInatPhoto(item, quick, failures) {
  const index = inatQueue.indexOf(item);
  if (index < 0 || _inatSubmitting || _lbGuardReadOnly()) return;
  const hint = _lbPageBrowseDisabledHint(item.photo_id);
  if (hint) return showToast(hint, 'warning');
  if (document.querySelector('#inatQuickExportBtn:disabled, #inatQuickTokenBtn:disabled')) {
    return showToast('Wait for the current action to finish before editing.', 'warning');
  }
  // Cards are renumbered in queue order when the review reopens, so store
  // each field under its observation's queue position.
  const position = new Map(inatQueue.map((entry, i) => [String(entry.cardIndex), i]));
  /** @type {Record<string,string|boolean>} */
  const fields = {};
  reviewFields().forEach(field => {
    if (field.id === 'inatPrepareBatch') {
      fields[field.id] = field.checked;
      return;
    }
    const match = /^(.*?)(\d+)$/.exec(field.id);
    const at = match && position.get(/** @type {string} */ (match[2]));
    if (!match || at == null) return;
    fields[/** @type {string} */ (match[1]) + at] = field.type === 'checkbox' ? field.checked : field.value;
  });
  try {
    editInatReview({index, quick, failures, items:inatQueue, fields});
  } catch {
    showToast('Could not keep this observation open while editing. Free up browser storage and try again.', 'error');
  }
}

/** @param {string} key */
async function resumeInatReview(key) {
  const review = takeInatReview(key);
  const item = review?.items[review.index];
  if (!review || !item) return;
  const current = ++preparationRequest;
  showInatPreparation();
  try {
    /** @type {InatPreparedPhoto} */
    const saved = await safeFetch('/api/inat/prepare/' + item.photo_id, {}, {toast:false});
    if (current !== preparationRequest) return;
    // A save supersedes the signed suggestion. Discarding the draft leaves
    // the original suggestion available to accept or decline as before.
    item.saved_token = saved.saved_token;
    if (saved.edit_recipe) {
      item.edit_recipe = saved.edit_recipe;
      delete item.publication_recipe;
      delete item.publication_token;
      if (item.comparison) delete item.comparison.preparation;
    }
    inatQueue = review.items;
    if (review.quick) openInatQuickModal(inatQueue, review.failures);
    else openInatModal(review.failures);
    reviewFields().forEach(field => {
      const value = review.fields[field.id];
      if (typeof value === 'boolean') {
        if (field.checked === value) return;
        field.checked = value;
        field.dispatchEvent(new Event('change'));
      } else if (typeof value === 'string') field.value = value;
    });
    // Recompute each card's location hint after restoring all privacy choices.
    document.querySelectorAll('#inatCards input[id^="inatIncludeLocation"]').forEach(box => {
      box.dispatchEvent(new Event('input'));
      box.dispatchEvent(new Event('change'));
    });
    const reopened = inatQueue[review.index];
    if (reopened) selectObservation(reopened.cardIndex);
  } catch (error) {
    if (current !== preparationRequest) return;
    closeInatModal();
    showToast('Could not reopen the observation. ' + _inatErrorMessage(error), 'error');
  }
}

export function bindInatReviewReturn() {
  // Library rebuilds its own history state during startup. Capture the key
  // before that happens, including when the browser restores a cached page.
  const initial = history.state?.inatReview;
  window.addEventListener('pageshow', event => {
    const key = event.persisted ? history.state?.inatReview : initial;
    if (!key) return;
    const {inatReview, ...rest} = history.state || {};
    if (inatReview === key) history.replaceState(rest, '');
    // Let the page finish restoring its controls and closing old overlays.
    setTimeout(() => resumeInatReview(key), 0);
  });
}

/** @param {InatQueueItem} item @param {number} idx */
function previewToken(item, idx) {
  const choice = /** @type {HTMLInputElement | null} */ (document.getElementById('inatAuto' + idx));
  return choice && !choice.checked ? item.saved_token : item.publication_token || item.saved_token;
}

/** @param {string} title @param {string} [sendLabel] */
function showInatDialog(title, sendLabel = '') {
  _inatModalGeneration++;
  stopDuplicateChecks();
  _closeInatExportStream();
  if (_inatEscToken) Keymap.popEsc(_inatEscToken);
  _inatEscToken = Keymap.pushEsc(() => {
    if (document.getElementById('inatPicker')) document.getElementById('inatAdd')?.click();
    else closeInatModal();
  });

  document.getElementById('inatTokenSetup')?.remove();
  document.getElementById('inatPicker')?.remove();
  document.getElementById('inatCopies')?.remove();
  document.getElementById('inatAccount')?.remove();
  const cards = /** @type {HTMLElement} */ (document.getElementById('inatCards'));
  cards.replaceChildren();
  const strip = /** @type {HTMLElement} */ (document.getElementById('inatStrip'));
  strip.replaceChildren();
  strip.hidden = true;
  const add = /** @type {HTMLButtonElement} */ (document.getElementById('inatAdd'));
  add.hidden = true;
  add.disabled = false;
  add.onclick = null;
  add.textContent = 'Add observation';
  cards.scrollTop = 0;
  /** @type {HTMLElement} */ (document.getElementById('inatModalTitle')).textContent = title;
  /** @type {HTMLElement} */ (document.getElementById('inatProgress')).style.display = 'none';
  const submit = /** @type {HTMLButtonElement} */ (document.getElementById('inatSubmitBtn'));
  document.getElementById('inatReviewBtn')?.remove();
  document.getElementById('inatSingleOptions')?.remove();
  submit.classList.add('modal-btn-primary');
  submit.hidden = submit.disabled = !sendLabel;
  submit.textContent = sendLabel;
  const cancel = document.querySelector('#inatActions .modal-btn-cancel');
  if (cancel) cancel.textContent = sendLabel ? 'Cancel' : 'Close';
  document.getElementById('inatModal')?.classList.add('open');
  return cards;
}

function showInatPreparation() {
  const cards = showInatDialog('Send to iNaturalist');
  const status = document.createElement('p');
  status.setAttribute('role', 'status');
  status.textContent = 'Preparing photo for review…';
  cards.append(status);
  return status;
}

/** @param {number} photoId @param {InatQueueItem['comparison']} [comparison] */
export async function submitToInat(photoId, comparison) {
  if (_lbGuardReadOnly()) return false;
  const current = ++preparationRequest;
  showInatPreparation();
  try {
    var data = await /** @type {Promise<InatPreparedPhoto>} */ (safeFetch('/api/inat/prepare/' + photoId,
      {headers: {'X-Vireo-Publication': comparison?.preparation || 'auto'}}, { toast: false }));
    if (current !== preparationRequest) return;
    if (data.error) throw new Error(data.error);

    const item = _inatQueueItem(photoId, data);
    if (comparison) {
      item.comparison = comparison;
      item.taxon_name = comparison.name;
      item.additional_photo_ids = comparison.additionalPhotoIds?.slice() || [];
    }
    if (data.mode === 'quick') {
      await openInatQuickModal([item], []);
      return;
    }

    // Direct mode: open modal
    inatQueue = [item];
    openInatModal([]);
  } catch(e) {
    if (current !== preparationRequest) return;
    closeInatModal();
    showToast('iNaturalist error: ' + _inatErrorMessage(e), 'error');
  }
}

export async function submitToInatBatch(/** @type {number[]} */ photoIds) {
  if (_lbGuardReadOnly()) return false;
  const current = ++preparationRequest;
  const status = showInatPreparation();
  /** @type {InatQueueItem[]} */ const direct = [];
  /** @type {InatQueueItem[]} */ var quickQueue = [];
  /** @type {InatPreparationFailure[]} */ var failures = [];
  for (var i = 0; i < photoIds.length; i++) {
    const photoId = photoIds[i]; if (photoId == null) continue;
    status.textContent = 'Preparing photo ' + (i + 1) + ' of ' + photoIds.length + ' for review…';
    try {
      var data = await /** @type {Promise<InatPreparedPhoto>} */ (safeFetch('/api/inat/prepare/' + photoId,
        {headers: {'X-Vireo-Publication': 'auto'}}, { toast: false }));
      if (current !== preparationRequest) return;
      if (data.error) {
        failures.push({photo_id: photoId, error: data.error});
        continue;
      }
      var item = _inatQueueItem(photoId, data);
      if (data.mode === 'quick') quickQueue.push(item);
      else direct.push(item);
    } catch(e) {
      if (current !== preparationRequest) return;
      failures.push({photo_id: photoId, error: _inatErrorMessage(e) || 'Could not prepare iNaturalist upload'});
    }
  }
  if (current !== preparationRequest) return;
  inatQueue = direct;
  if (quickQueue.length) {
    await openInatQuickModal(quickQueue, failures);
    return;
  }
  if (inatQueue.length === 0) {
    closeInatModal();
    var msg = failures.length
      ? 'No photos could be prepared for iNaturalist.'
      : 'No photos to submit.';
    showToast(msg, failures.length ? 'error' : 'warning');
    return;
  }
  openInatModal(failures);
}

function _inatAlreadySubmittedWarning(/** @type {InatQueueItem} */ item) {
  if (!item.already_submitted) return '';
  var linkOrText = item.existing_url
    ? '<a href="' + escapeAttr(item.existing_url || '') + '" target="_blank" rel="noopener" data-external-link style="color:var(--warning);">' + escapeHtml(item.existing_url || '') + '</a>'
    : 'no observation URL recorded';
  return '<div class="inat-card-status warning">&#9888; Already submitted to iNaturalist · ' + linkOrText + '. Sending again will create a duplicate observation.</div>';
}

/**
 * The token field in the dialog's action row. ``introHtml`` says why a token
 * is needed; ``onSaved`` runs once the pasted token is validated and saved.
 *
 * @param {string} introHtml @param {string} hint @param {() => void} onSaved
 */
function showInatTokenSetup(introHtml, hint, onSaved) {
  document.getElementById('inatTokenSetup')?.remove();
  const form = document.createElement('form');
  form.id = 'inatTokenSetup';
  form.innerHTML =
    '<div>' + introHtml + ' ' +
      '<a href="/settings?category=integrations#inat-account">Connect once in Settings</a> for automatic renewal.</div>' +
    '<div class="inat-card-status"><a href="https://www.inaturalist.org/users/api_token" target="_blank" rel="noopener" data-external-link>Get a token</a> ' +
      '<span id="inatQuickTokenStatus" role="status">' + escapeHtml(hint) + '</span></div>' +
    '<div class="inat-token-controls">' +
      '<input id="inatQuickToken" type="password" autocomplete="off" aria-label="iNaturalist token" ' +
        'aria-describedby="inatQuickTokenStatus" placeholder="Paste iNaturalist token">' +
      '<button type="submit" class="modal-btn modal-btn-primary" id="inatQuickTokenBtn">Validate &amp; Save</button>' +
    '</div>';
  bindExternalLinks(form);
  form.addEventListener('submit', event => {
    event.preventDefault();
    validateAndSaveInatToken(onSaved);
  });
  document.getElementById('inatActions')?.prepend(form);
  return form;
}

/**
 * The saved manual token cannot send the observation (expired, or for
 * another account than the one the observation is for): ask for a new token
 * in place, so the fields already filled in are kept.
 *
 * @param {string} message @param {string | undefined} login
 */
function showInatTokenRetry(message, login) {
  const hint = login
    ? 'while signed in to iNaturalist as ' + login + '. It lasts 24 hours.'
    : 'while signed in to iNaturalist. It lasts 24 hours.';
  const form = showInatTokenSetup(escapeHtml(message), hint, () => {
    form.remove();
    reopenInatSubmission();
  });
  /** @type {HTMLInputElement | null} */ (form.querySelector('#inatQuickToken'))?.focus();
}

/** Let the observations not yet sent be edited and sent again. */
function reopenInatSubmission() {
  const btn = /** @type {HTMLButtonElement} */ (document.getElementById('inatSubmitBtn'));
  const pending = inatQueue.filter(item => !item.submitted).length;
  inatQueue.forEach(item => {
    if (item.submitted) return;
    const idx = item.cardIndex;
    document.querySelectorAll(/** @type {'input'} */ (
      '#inatCard' + idx + ' input, #inatCard' + idx + ' select, #inatCard' + idx + ' textarea, #inatCard' + idx + ' button'))
      .forEach(control => { control.disabled = false; });
    const status = document.getElementById('inatStatus' + idx);
    if (status) { status.className = 'inat-card-status'; status.textContent = ''; }
  });
  /** @type {HTMLElement} */ (document.getElementById('inatProgress')).style.display = 'none';
  document.querySelectorAll('#inatCopies input, #inatCopies select, #inatCopies button, #inatOpenAfter')
    .forEach(control => control.removeAttribute('disabled'));
  // An export started before the token was replaced keeps its controls locked.
  const exportBtn = /** @type {HTMLButtonElement | null} */ (document.getElementById('inatQuickExportBtn'));
  if (exportBtn && exportBtn.ariaBusy !== 'true') {
    exportBtn.disabled = false;
    lockObservationList(false);
  }
  btn.disabled = false;
  updateInatReview();
  btn.textContent = inatQueue.length === 1 ? 'Publish now'
    : pending === 1 ? 'Send to iNaturalist' : 'Send ' + pending + ' observations';
  const cancel = document.querySelector('#inatActions .modal-btn-cancel'); if (cancel) cancel.textContent = 'Cancel';
}

export async function openInatQuickModal(/** @type {InatQueueItem[]} */ items, /** @type {InatPreparationFailure[]} */ failures) {
  // Callers outside this module may build items without the views list.
  items.forEach(item => { item.additional_photo_ids ??= []; });
  inatQueue = items.slice();
  _inatQuickFailures = (failures || []).slice();
  const cards = showInatDialog('Send to iNaturalist');
  showInatTokenSetup('Direct submission needs an iNaturalist token.', 'for 24 hours of manual access.', () => {
    _inatApplyQuickChoicesToQueue();
    openInatModal(_inatQuickFailures);
  });
  const handoff = document.createElement('div');
  handoff.className = 'inat-handoff';
  handoff.innerHTML = `<div><strong>Upload through your browser</strong>
    <p>Export the selected details and tags with each JPEG. Group views of one individual into one observation on the upload page.</p>
    <label><input type="checkbox" id="inatPrepareBatch"> Prepare a batch with scientific filenames and a local checklist</label>
    <p>For a batch, include a linked species for every photo. Upload only the JPEGs and check each identification before submitting.</p></div>
    <button type="button" class="modal-btn modal-btn-primary" id="inatQuickExportBtn"></button>
    <div class="inat-card-status" id="inatQuickExportStatus"></div>`;
  handoff.querySelector('button')?.addEventListener('click', exportInatQuickPhotos);
  cards.append(handoff);
  reviewObservations(cards, true, failures);
}

async function validateAndSaveInatToken(/** @type {() => void} */ onSaved) {
  var input = /** @type {HTMLInputElement} */ (document.getElementById('inatQuickToken'));
  var status = /** @type {HTMLElement} */ (document.getElementById('inatQuickTokenStatus'));
  var button = /** @type {HTMLButtonElement} */ (document.getElementById('inatQuickTokenBtn'));
  var generation = _inatModalGeneration;
  if (button.disabled) return;
  var token = input.value.trim();
  if (!token) {
    status.className = 'inat-card-status error';
    status.textContent = 'Paste a token first.';
    input.focus();
    return;
  }
  input.disabled = button.disabled = true;
  lockObservationList(true);
  button.textContent = 'Validating\u2026';
  status.className = 'inat-card-status';
  status.textContent = 'Checking with iNaturalist\u2026';
  try {
    var data = await /** @type {Promise<{login?: string}>} */ (safeFetch('/api/inat/token', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({token: token}),
    }, { toast: false }));
    if (
      generation !== _inatModalGeneration ||
      !/** @type {HTMLElement} */ (document.getElementById('inatModal')).classList.contains('open') ||
      /** @type {HTMLInputElement} */ (document.getElementById('inatQuickToken')) !== input
    ) return;
    status.className = 'inat-card-status success';
    status.textContent = '\u2713 Valid token' + (data.login ? ' for ' + data.login : '') + '.';
    onSaved();
  } catch(e) { const failure = /** @type {Error & {body?: {partial?: boolean, observation_url?: string}}} */ (e instanceof Error ? e : new Error(String(e)));
    if (generation !== _inatModalGeneration) return;
    status.className = 'inat-card-status error';
    status.textContent = '\u2717 ' + failure.message;
    input.disabled = button.disabled = false;
    lockObservationList(false);
    button.textContent = 'Validate & Save';
    input.focus();
  }
}

function validInatTags() {
  const problem = document.querySelector('#inatCards .inat-tags [role=alert]:not(:empty)');
  if (!problem) return true;
  const card = problem.closest('.inat-card');
  selectObservation(Number(card?.id.slice('inatCard'.length)));
  card?.querySelector('input[aria-label="New tag"]')?.scrollIntoView({block: 'center'});
  return false;
}

function _inatQuickExportSubmissions() {
  return inatQueue.map(function(item) {
    const idx = item.cardIndex;
    var description = /** @type {HTMLTextAreaElement} */ (document.getElementById('inatQuickDescription' + idx));
    return {
      photo_id: item.photo_id,
      tags: item.tags.filter(tag => tag.included).map(tag => tag.name),
      publication_token: previewToken(item, idx),
      taxon_name: item.taxon_name || '',
      observed_on: item.observed_on || '',
      latitude: item.latitude,
      longitude: item.longitude,
      positional_accuracy: item.positional_accuracy,
      include_taxon: !!(/** @type {HTMLInputElement | null} */ (document.getElementById('inatIncludeTaxon' + idx)) || {checked: false}).checked,
      include_date: !!(/** @type {HTMLInputElement | null} */ (document.getElementById('inatIncludeDate' + idx)) || {checked: false}).checked,
      include_location: !!(/** @type {HTMLInputElement | null} */ (document.getElementById('inatIncludeLocation' + idx)) || {checked: false}).checked,
      include_description: !!(/** @type {HTMLInputElement | null} */ (document.getElementById('inatIncludeDescription' + idx)) || {checked: false}).checked,
      description: description ? description.value.trim() : '',
    };
  });
}

function _inatApplyQuickChoicesToQueue() {
  var choices = _inatQuickExportSubmissions();
  choices.forEach(function(choice, idx) {
    var item = inatQueue[idx];
    if (!item) return;
    if (choice.publication_token !== item.publication_token) {
      item.publication_token = undefined;
      item.publication_recipe = undefined;
    }
    if (!choice.include_taxon) {
      item.taxon_name = '';
      item.location_pick = null;
    }
    if (!choice.include_date) item.observed_on = '';
    if (!choice.include_location) {
      item.latitude = '';
      item.longitude = '';
      item.positional_accuracy = null;
    }
    item.description = choice.include_description ? choice.description : '';
  });
}

/** @typedef {{status: HTMLElement, button: HTMLButtonElement, label: string, generation: number, itemCount: number}} InatExportRun */

/** @param {unknown} e */ function _inatErrorMessage(e) {
  return e instanceof Error ? e.message : String(e);
}

function releaseExport(/** @type {InatExportRun} */ run) {
  lockObservationList(false);
  run.button.disabled = false;
  run.button.ariaBusy = null;
  run.button.textContent = run.label;
}

function _inatExportFailed(/** @type {InatExportRun} */ run, /** @type {string} */ message) {
  run.status.className = 'inat-card-status error';
  run.status.textContent = '✗ ' + message;
  releaseExport(run);
}

async function _inatPickExportFolder() {
  if (typeof pickDirectory === 'function' && typeof isVireoDesktop === 'function' && isVireoDesktop()) {
    return await pickDirectory('Export for iNaturalist');
  }
  return await Vireo.prompt({
    title: 'Export for iNaturalist', label: 'Export folder path', confirmLabel: 'Export',
  });
}

function _inatReportExportResult(/** @type {InatExportRun} */ run, /** @type {InatExportCompletion} */ done) {
  var status = run.status;
  var result = done.result || {};
  var count = (result.exported || []).length;
  var failed = (result.errors || []).length;
  if (done.status === 'cancelled') {
    status.className = 'inat-card-status warning';
    status.textContent = 'Export cancelled after ' + count + ' JPEG' + (count === 1 ? '' : 's') + '.';
  } else if (result.manifest) {
    status.className = 'inat-card-status success';
    status.textContent = 'Prepared ' + count + ' JPEG' + (count === 1 ? '' : 's') +
      ' in ' + result.destination + '. The checklist is in manifest.json alongside the photos folder. Nothing was posted.';
  } else if (!count) {
    status.className = 'inat-card-status error';
    status.textContent = '✗ ' + (
      failed ? (result.errors?.[0]?.error || 'Export failed') : 'No photos were exported.'
    );
  } else {
    status.className = failed ? 'inat-card-status warning' : 'inat-card-status success';
    status.textContent = '✓ Exported ' + count + ' JPEG' + (count === 1 ? '' : 's') +
      (failed ? '. ' + failed + ' failed. ' + (result.errors?.[0]?.error || 'Check Jobs for errors.') : '.') +
      (result.manifest === null ? ' Batch incomplete. No checklist was created.' : '') +
      (result.revealed ? ' Revealed in the file manager.' : '');
  }
  releaseExport(run);
}

// Follow the export job's progress in the modal that started it. A stream the
// modal has since replaced or closed reports nothing.
function _inatWatchExport(/** @type {InatExportRun} */ run, /** @type {number} */ jobId) {
  _closeInatExportStream();
  var exportStream = safeEventSource('/api/jobs/' + jobId + '/stream', {
    onProgress: function(/** @type {InatExportProgress} */ progress) {
      if (
        run.generation !== _inatModalGeneration ||
        _inatExportStream !== exportStream
      ) return;
      var current = progress.current || 0;
      var total = progress.total || run.itemCount;
      run.status.textContent = 'Exporting ' + current + ' of ' + total + '…';
    },
    onComplete: function(/** @type {InatExportCompletion} */ done) {
      var isCurrentStream = _inatExportStream === exportStream;
      if (!isCurrentStream || run.generation !== _inatModalGeneration) return;
      try { exportStream.close(); } catch(e) { /* The stream is closed already. */ }
      _inatExportStream = null;
      _inatReportExportResult(run, done);
    },
    onError: function() {
      var isCurrentStream = _inatExportStream === exportStream;
      if (!isCurrentStream || run.generation !== _inatModalGeneration) return;
      try { exportStream.close(); } catch(e) { /* The stream is closed already. */ }
      _inatExportStream = null;
      _inatExportFailed(run, 'Lost the export progress connection.');
    },
  });
  _inatExportStream = exportStream;
}

function readyViews() {
  const missing = inatQueue.find(item => !item.submitted &&
    item.additional_photo_ids.some(id => !item.viewDetails?.[id]));
  if (!missing) return true;
  selectObservation(missing.cardIndex);
  showToast('Check the previews of all views before continuing.', 'warning');
  return false;
}

export async function exportInatQuickPhotos() {
  var status = /** @type {HTMLElement} */ (document.getElementById('inatQuickExportStatus'));
  var button = /** @type {HTMLButtonElement} */ (document.getElementById('inatQuickExportBtn'));
  if (!button || button.disabled || !validInatTags() || !readyViews()) return;
  var queue = inatQueue;
  const choices = button.dataset.manual ? inatQueue.map(manualExportFields) : _inatQuickExportSubmissions();
  var submissions = choices.flatMap((choice, i) => {
    const item = queue[i];
    if (!item || item.submitted) return [];
    return orderedViews(item).map(id => ({...choice, photo_id:id,
      publication_token:id === item.photo_id ? choice.publication_token : item.viewDetails?.[id]?.publication_token || item.viewDetails?.[id]?.saved_token}));
  });
  const prepareBatch = !!document.querySelector('#inatPrepareBatch:checked');
  if (prepareBatch && submissions.some(choice => !choice.include_taxon || !choice.taxon_name)) {
    showToast('Include a species for every photo or turn off scientific filenames.', 'warning');
    return;
  }
  var itemCount = submissions.length;
  /** @type {InatExportRun} */ var run = {
    status: status, button: button, generation: _inatModalGeneration, itemCount: itemCount,
    label: button.textContent || 'Export JPEG…',
  };

  var destination;
  button.disabled = true;
  button.ariaBusy = 'true';
  lockObservationList(true);
  button.textContent = 'Choosing folder…';
  try {
    destination = await _inatPickExportFolder();
  } catch(e) {
    if (run.generation !== _inatModalGeneration) return;
    _inatExportFailed(run, 'Could not open the folder picker: ' + _inatErrorMessage(e));
    return;
  }
  if (!destination) {
    if (run.generation === _inatModalGeneration && inatQueue === queue) releaseExport(run);
    return;
  }
  if (
    run.generation !== _inatModalGeneration ||
    inatQueue !== queue ||
    !/** @type {HTMLElement} */ (document.getElementById('inatModal')).classList.contains('open')
  ) return;
  button.textContent = 'Exporting…';
  status.className = 'inat-card-status';
  status.textContent = 'Rendering edited JPEG' + (itemCount === 1 ? '' : 's') + ' and writing metadata…';
  try {
    var started = await /** @type {Promise<{job_id: number}>} */ (safeFetch('/api/inat/export', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        destination: destination,
        submissions: submissions,
        prepare_batch: prepareBatch,
        reveal: typeof isVireoDesktop === 'function' && isVireoDesktop(),
      }),
    }, { toast: false }));
    if (run.generation !== _inatModalGeneration || inatQueue !== queue) return;
    _inatWatchExport(run, started.job_id);
  } catch(e) {
    if (run.generation !== _inatModalGeneration) return;
    _inatExportFailed(run, _inatErrorMessage(e));
  }
}

function openInatModal(/** @type {InatPreparationFailure[]} */ failures) {
  const cards = showInatDialog('Submit to iNaturalist', 'Publish now');
  if (!inatQueue[0]?.oauth_login) {
    const account = document.createElement('span');
    account.id = 'inatAccount';
    account.innerHTML = 'Manual token · <a href="/settings?category=integrations#inat-account">Set up automatic renewal</a>';
    document.getElementById('inatActions')?.prepend(account);
  }
  addDeliveryActions();
  void addCopies(_inatPickExportFolder);
  reviewObservations(cards, false, failures);
  // Tags, views, coordinates and geoprivacy decide whether review is possible.
  if (!cards.dataset.inatReviewBound) {
    cards.dataset.inatReviewBound = 'true';
    for (const type of ['input', 'change', 'click', 'submit']) cards.addEventListener(type, updateInatReview);
  }
  updateInatReview();
}

/**
 * Pick another photo of the same animal for ``item``'s observation, starting
 * from the photo's own folder at the frames around it.
 * @param {InatQueueItem} item @param {() => void} redraw
 */
function addView(item, redraw) {
  const add = /** @type {HTMLButtonElement} */ (document.getElementById('inatAdd'));
  const used = new Set(inatQueue.flatMap(entry => [entry.photo_id, ...entry.additional_photo_ids]));
  const button = () => /** @type {HTMLElement | null} */ (
    document.querySelector('#inatCard' + item.cardIndex + ' [data-inat-add-view]'));
  choosePhoto(add, {
    used,
    prompt: 'Choose another photo of the animal in ' + item.filename + '. It joins the same observation.',
    folderId: item.folder_id,
    focusId: item.photo_id,
    returnFocus: button,
  }, async photoId => photoId, photoId => {
    item.additional_photo_ids = [...item.additional_photo_ids, photoId];
    redraw();
    updateInatReview();
    button()?.focus();
  });
}

/** @param {InatQueueItem} item @param {boolean} quick @param {InatPreparationFailure[]} failures */
function observationCard(item, quick, failures) {
  const idx = item.cardIndex;
  const card = document.createElement('section');
  card.className = 'inat-card';
  card.id = 'inatCard' + idx;
  card.hidden = true;
  card.innerHTML = `<div class="inat-card-status" id="inatStatus${idx}" role="status"></div>
    ${photoPreview(item)}
    <div class="inat-card-fields">
      ${_inatAlreadySubmittedWarning(item)}
      <div class="inat-duplicates" id="inatDuplicates${idx}" role="status"></div>
      ${_inatSpeciesChoiceHtml(item, idx)}
      ${_inatLocationPickHtml(item, idx)}
      ${quick ? _inatQuickOptions(item, idx) : directFields(item)}
    </div>`;
  bindExternalLinks(card);
  bindPreview(card, item, entry => editInatPhoto(entry, quick, failures));
  bindViews(card, item, inatQueue, addView, () => {
    if (quick) {
      const button = document.getElementById('inatQuickExportBtn');
      const count = inatQueue.reduce((n, entry) => n + orderedViews(entry).length, 0);
      if (button) button.textContent = count === 1 ? 'Export JPEG…' : 'Export ' + count + ' JPEGs…';
    } else updateInatReview();
    refreshDuplicateChecks();
  });
  bindTags(card, item, quick);
  bindCoordinates(card, item, quick);
  _inatBindSpeciesChoices(card, quick ? _inatQuickSpeciesChanged : _inatDirectSpeciesChanged);
  card.querySelector('a[data-inat-upload]')?.addEventListener('click', event => {
    openInatQuickUpload(/** @type {MouseEvent} */ (event), idx);
  });
  card.querySelector('[data-inat-copy-url]')?.addEventListener('click', () => copyInatQuickUploadUrl(idx));
  return card;
}

/** Keep field IDs stable when an observation is removed. @param {number} idx */
function selectObservation(idx) {
  const cards = /** @type {HTMLElement} */ (document.getElementById('inatCards'));
  cards.querySelectorAll('.inat-card').forEach(card => card.toggleAttribute('hidden', card.id !== 'inatCard' + idx));
  document.getElementById('inatCard' + idx)?.dispatchEvent(new Event('inat:visible'));
  cards.scrollTop = 0;
  const strip = /** @type {HTMLElement} */ (document.getElementById('inatStrip'));
  strip.querySelector('[aria-current]')?.removeAttribute('aria-current');
  const tab = document.getElementById('inatTab' + idx);
  tab?.setAttribute('aria-current', 'true');
  tab?.scrollIntoView({block: 'nearest', inline: 'nearest'});
}

/** @param {boolean} busy */
function lockObservationList(busy) {
  for (const id of ['inatAdd', 'inatRemove', 'inatPrepareBatch']) {
    document.getElementById(id)?.toggleAttribute('disabled', busy);
  }
}

/** @param {boolean} quick @param {number} current */
function refreshObservations(quick, current) {
  const count = inatQueue.length;
  const exportStatus = document.getElementById('inatQuickExportStatus');
  if (exportStatus) exportStatus.textContent = '';
  const login = inatQueue[0]?.oauth_login;
  const title = quick ? 'Send to iNaturalist' : 'Submit to iNaturalist';
  const heading = /** @type {HTMLElement} */ (document.getElementById('inatModalTitle'));
  heading.textContent = login ? title + ' as ' + login : title;
  const button = /** @type {HTMLButtonElement} */ (document.getElementById(quick ? 'inatQuickExportBtn' : 'inatSubmitBtn'));
  button.textContent = quick ? (count === 1 ? 'Export JPEG…' : 'Export ' + count + ' JPEGs…')
    : count === 1 ? 'Publish now' : 'Send ' + count + ' observations';
  if (!quick) updateInatReview();
  else if (inatQueue.some(item => item.additional_photo_ids.length)) {
    button.textContent = 'Export ' + inatQueue.reduce((n, item) => n + orderedViews(item).length, 0) + ' JPEGs…';
  }
  const strip = /** @type {HTMLElement} */ (document.getElementById('inatStrip'));
  strip.hidden = count < 2;
  strip.replaceChildren();
  if (count > 1) {
    const tabs = document.createElement('div');
    tabs.className = 'inat-tabs';
    inatQueue.forEach((item, i) => {
      const tab = document.createElement('button');
      tab.type = 'button';
      tab.id = 'inatTab' + item.cardIndex;
      tab.setAttribute('aria-label', 'Observation ' + (i + 1) + ', ' + item.filename);
      tab.setAttribute('aria-controls', 'inatCard' + item.cardIndex);
      tab.innerHTML = `<img loading="lazy" src="/thumbnails/${item.photo_id}.jpg" alt=""><span>${i + 1}</span>`;
      tab.addEventListener('click', () => selectObservation(item.cardIndex));
      tabs.append(tab);
    });
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.id = 'inatRemove';
    remove.className = 'inat-secondary';
    remove.textContent = 'Remove observation';
    remove.onclick = () => {
      const index = inatQueue.findIndex(item => document.getElementById('inatTab' + item.cardIndex)?.hasAttribute('aria-current'));
      const item = inatQueue[index];
      if (!item) return;
      document.getElementById('inatCard' + item.cardIndex)?.remove();
      inatQueue.splice(index, 1);
      refreshObservations(quick, inatQueue[Math.min(index, inatQueue.length - 1)]?.cardIndex ?? 0);
    };
    strip.append(tabs, remove);
  }
  selectObservation(current);
  refreshDuplicateChecks();
}

/** What the dialog now says about one observation. @param {InatQueueItem} item */
function duplicateDetails(item) {
  const quick = !document.getElementById('inatTaxon' + item.cardIndex);
  const {taxon_name, taxon_id, observed_on, latitude, longitude, positional_accuracy} = quick
    ? {...item, taxon_id: undefined} : readInatSubmission(item);
  // Coordinates left out of the submission still help here. The search sends
  // iNaturalist only the account and the date.
  const located = usableInatCoordinates({latitude, longitude});
  return {photo_id: item.photo_id, additional_photo_ids: [...item.additional_photo_ids], taxon_name, taxon_id, observed_on,
    latitude: located ? Number(latitude) : null, longitude: located ? Number(longitude) : null,
    positional_accuracy: located ? positional_accuracy : undefined};
}

/** @param {HTMLElement} cards @param {boolean} quick @param {InatPreparationFailure[]} failures */
function reviewObservations(cards, quick, failures) {
  if (failures?.length) {
    const note = document.createElement('p');
    note.className = 'inat-card-status error';
    note.textContent = failures.length + ' photo' + (failures.length === 1 ? '' : 's') + ' could not be prepared.';
    cards.prepend(note);
  }
  let nextIndex = 0;
  /** @param {InatQueueItem} item */
  function render(item) {
    item.cardIndex = nextIndex++;
    item.tags ??= [];
    cards.insertBefore(observationCard(item, quick, failures || []), cards.querySelector('.inat-handoff'));
  }
  inatQueue.forEach(render);
  refreshObservations(quick, 0);
  startDuplicateChecks(() => inatQueue.filter(item => !item.submitted), duplicateDetails);
  if (!cards.dataset.inatDuplicatesBound) {
    cards.dataset.inatDuplicatesBound = 'true';
    for (const type of ['input', 'change']) cards.addEventListener(type, refreshDuplicateChecks);
  }
  const add = /** @type {HTMLButtonElement} */ (document.getElementById('inatAdd'));
  add.hidden = false;
  add.onclick = () => chooseObservation(add, inatQueue, async photoId => {
    const data = await /** @type {Promise<InatPreparedPhoto>} */ (safeFetch('/api/inat/prepare/' + photoId,
      {headers: {'X-Vireo-Publication': 'auto'}}, {toast: false}));
    if (data.error) throw new Error(data.error);
    if ((data.mode === 'quick') !== quick || data.oauth_login !== inatQueue[0]?.oauth_login) {
      throw new Error('The iNaturalist account changed. Reopen the dialog to review these photos.');
    }
    return _inatQueueItem(photoId, data);
  }, item => {
    inatQueue.push(item);
    render(item);
    refreshObservations(quick, item.cardIndex);
  });
}

export function closeInatModal() {
  preparationRequest++;
  stopDuplicateChecks();
  _inatModalGeneration++;
  document.getElementById('inatTokenSetup')?.remove();
  document.getElementById('inatPicker')?.remove();
  document.getElementById('inatAccount')?.remove();
  const add = /** @type {HTMLButtonElement} */ (document.getElementById('inatAdd'));
  add.onclick = null;
  _closeInatExportStream();
  if (_inatEscToken) { Keymap.popEsc(_inatEscToken); _inatEscToken = null; }
  /** @type {HTMLElement} */ (document.getElementById('inatModal')).classList.remove('open');
  if (_inatSubmitting) {
    // Cancel/Esc during an in-flight submit: don't clear the queue out from
    // under the loop — flag it so it stops after the current item and
    // reports a partial result.
    _inatCancelled = true;
  } else {
    inatQueue = [];
    _inatQuickFailures = [];
  }
}

/** @param {InatQueueItem} item */
function readInatSubmission(item) {
  const i = item.cardIndex;
  const field = (/** @type {string} */ prefix) =>
    /** @type {HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement} */ (document.getElementById(prefix + i)).value;
  const taxon = field('inatTaxon').trim();
  const include = /** @type {HTMLInputElement} */ (document.getElementById('inatIncludeLocation' + i)).checked;
  const lat = include ? field('inatLat').trim() : '';
  const lng = include ? field('inatLng').trim() : '';
  const radius = lat && lng ? field('inatRadius').trim() : '';
  return {
    photo_id: item.photo_id,
    oauth_login: item.oauth_login,
    publication_token: previewToken(item, i),
    taxon_name: taxon,
    taxon_id: item.comparison?.name === taxon ? item.comparison.id : undefined,
    expected_login: item.comparison?.login,
    additional_photo_ids: item.additional_photo_ids,
    ...copySettings(),
    view_order: orderedViews(item),
    view_tokens: Object.fromEntries(item.additional_photo_ids.map(id => [id, item.viewDetails?.[id]?.publication_token || item.viewDetails?.[id]?.saved_token])),
    observed_on: field('inatDate'),
    latitude: lat === '' ? null : Number(lat),
    longitude: lng === '' ? null : Number(lng),
    positional_accuracy: radius ? Number(radius) : undefined,
    description: field('inatDesc').trim(),
    tags: item.tags.filter(tag => tag.included).map(tag => tag.name),
    geoprivacy: lat && lng ? field('inatGeo') : 'open',
  };
}

// The dialog generation whose review upload is in flight, or -1. A later
// dialog opened while an old upload finishes must still check eligibility.
let reviewingGeneration = -1;

/** The browser uploader cannot carry geoprivacy. Keep exact coordinates out of manual copies.
 * @param {InatQueueItem} item */
function manualExportFields(item) {
  const {taxon_name, observed_on, tags, description, publication_token} = readInatSubmission(item);
  return {taxon_name, observed_on, tags, description, publication_token, include_taxon:!!taxon_name,
    include_date:!!observed_on, include_description:!!description, include_location:false};
}

/** Browser exports work for batches. Reviewing a new observation on the site takes one photo. */
function addDeliveryActions() {
  const submit = /** @type {HTMLButtonElement} */ (document.getElementById('inatSubmitBtn'));
  const options = document.createElement('div');
  options.id = 'inatSingleOptions';
  options.innerHTML = '<p id="inatReviewHint" aria-live="polite"></p>' +
    '<div id="inatBrowserExport" hidden><button type="button" class="inat-link" data-manual="true" id="inatQuickExportBtn">' +
    'Export JPEGs…</button> without GPS for <a href="https://www.inaturalist.org/observations/upload" ' +
    'target="_blank" rel="noopener" data-external-link>browser upload</a>. Group views of one individual together.' +
    '<label><input type="checkbox" id="inatPrepareBatch"> Prepare a batch with scientific filenames and a local checklist</label></div>' +
    '<label><input type="checkbox" id="inatOpenAfter"> Open after publishing</label>' +
    '<div id="inatQuickExportStatus" role="status"></div>';
  options.querySelector('button')?.addEventListener('click', exportInatQuickPhotos);
  bindExternalLinks(options);
  submit.parentElement?.before(options);
  const open = /** @type {HTMLInputElement} */ (options.querySelector('#inatOpenAfter'));
  open.checked = isVireoDesktop();
  const review = document.createElement('button');
  review.id = 'inatReviewBtn';
  review.type = 'button';
  review.className = 'modal-btn modal-btn-primary';
  review.textContent = 'Review on iNaturalist';
  review.setAttribute('aria-describedby', 'inatReviewHint');
  review.addEventListener('click', reviewOnInat);
  submit.before(review);
}

/**
 * Review is for one observation with one photo. iNaturalist's form cannot
 * preset tags or geoprivacy, so those choices require publishing directly.
 */
function updateInatReview() {
  const options = document.getElementById('inatSingleOptions');
  const review = /** @type {HTMLButtonElement | null} */ (document.getElementById('inatReviewBtn'));
  const hint = document.getElementById('inatReviewHint');
  const submit = document.getElementById('inatSubmitBtn');
  const item = inatQueue[0];
  if (!options || !review || !hint || !submit || !item || reviewingGeneration === _inatModalGeneration) return;
  const copies = document.querySelector('#inatCopies label span');
  const count = inatQueue.reduce((n, entry) => n + (entry.submitted ? 0 : orderedViews(entry).length), 0);
  if (copies) copies.textContent = count > 1 ? '(' + count + ' files)' : '';
  const single = inatQueue.length === 1;
  options.hidden = false;
  review.hidden = hint.hidden = !single;
  options.querySelector('#inatOpenAfter')?.parentElement?.toggleAttribute('hidden', !single);
  options.querySelector('#inatBrowserExport')?.toggleAttribute('hidden', !count);
  submit.classList.toggle('modal-btn-primary', !single);
  if (!single || !document.getElementById('inatTaxon' + item.cardIndex)) return;
  const observation = readInatSubmission(item);
  const located = usableInatCoordinates(observation);
  let reason = '';
  if (item.additional_photo_ids.length) {
    reason = 'Review each view here. Publishing sends them together. The iNaturalist review form accepts one photo.';
  } else if (observation.tags.length) {
    reason = 'iNaturalist’s form can’t preset tags. Omit the tags to review, or publish directly with them.';
  } else if (located && observation.geoprivacy !== 'open') {
    reason = 'iNaturalist’s form can’t preset geoprivacy. Omit coordinates to review, or publish directly with this setting.';
  }
  if (!submit.hasAttribute('disabled')) submit.textContent = item.additional_photo_ids.length
    ? 'Publish 1 observation with ' + orderedViews(item).length + ' photos' : 'Publish now';
  review.disabled = !!reason;
  hint.textContent = reason || 'Review uploads the photo with any notes. You save the observation on iNaturalist.' +
    (located ? ' The link includes exact coordinates.' : '');
}

// Reserve a tab during the click, before a slow render loses user activation.
// Keep the actual link available in Vireo if either opener fails.
function reserveInatTab() {
  if (isVireoDesktop()) return null;
  const tab = window.open('about:blank', '_blank');
  if (tab) {
    tab.opener = null;
    tab.document.title = 'iNaturalist';
    tab.document.body.textContent = 'Waiting for iNaturalist…';
  }
  return tab;
}

/** @param {Window | null} tab @param {string} url */
async function openInatResult(tab, url) {
  if (isVireoDesktop()) return _inatOpenUrl(url);
  if (!tab || tab.closed) return false;
  try {
    tab.location.replace(url);
    return true;
  } catch (error) {
    return false;
  }
}

function checkedSubmissions() {
  if (!readyViews()) return null;
  if (copySettings().copy_destination === '') {
    showToast('Choose an available preset or folder, or turn off Save local copies.', 'warning');
    return null;
  }
  const submissions = inatQueue.map(readInatSubmission);
  const invalid = submissions.findIndex(s =>
    ((s.latitude !== null || s.longitude !== null) && !usableInatCoordinates(s)) ||
    (s.positional_accuracy != null && !validRadius(s.positional_accuracy)));
  if (invalid >= 0) {
    const idx = inatQueue[invalid]?.cardIndex ?? 0;
    selectObservation(idx);
    const card = document.getElementById('inatCard' + idx);
    const field = /** @type {HTMLInputElement | null} */ (card?.querySelector('[aria-invalid=true]'));
    field?.focus();
    document.getElementById('inatGeoHint' + idx)?.scrollIntoView({block: 'nearest'});
    return null;
  }
  return submissions;
}

function lockInatActions() {
  const controls = document.querySelectorAll(/** @type {'input'} */ (
    '#inatCards input, #inatCards select, #inatCards textarea, #inatCards button, ' +
    '#inatBrowserExport button, #inatPrepareBatch, #inatCopies input, #inatCopies select, #inatCopies button, ' +
    '#inatReviewBtn, #inatSubmitBtn, #inatOpenAfter, #inatAdd, #inatRemove'
  ));
  const enabled = Array.from(controls).filter(control => !control.disabled);
  enabled.forEach(control => { control.disabled = true; });
  return () => enabled.forEach(control => { control.disabled = false; });
}

async function reviewOnInat() {
  const review = /** @type {HTMLButtonElement | null} */ (document.getElementById('inatReviewBtn'));
  if (_lbGuardReadOnly() || !review || review.disabled || inatQueue.length !== 1 ||
      document.querySelector('#inatBrowserExport button:disabled')) return;
  if (document.getElementById('inatPicker') || !validInatTags()) return;
  const checked = checkedSubmissions()?.[0];
  if (!checked) return;
  // Review can't carry tags or extra views; never drop them silently.
  if (checked.tags.length || checked.additional_photo_ids.length) {
    updateInatReview();
    return;
  }
  // JSON.stringify omits undefined values, so the request carries neither field.
  const submission = {...checked, tags: undefined, additional_photo_ids: undefined};
  const generation = _inatModalGeneration;
  const options = /** @type {HTMLElement} */ (document.getElementById('inatSingleOptions'));
  const tab = reserveInatTab();
  const unlock = lockInatActions();
  reviewingGeneration = generation;
  review.textContent = 'Uploading photo…';
  let url, saved;
  try {
    const result = await /** @type {Promise<{review_url: string} & import('./inat-copies.js').CopyResult>} */ (safeFetch('/api/inat/review', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(submission),
    }, {toast: false}));
    saved = result;
    url = result.review_url;
    if (!url) throw new Error('iNaturalist did not return a review link.');
  } catch (error) {
    if (reviewingGeneration === generation) reviewingGeneration = -1;
    tab?.close();
    if (generation !== _inatModalGeneration) return;
    unlock();
    showCopies(options, /** @type {{body?:import('./inat-copies.js').CopyResult}} */ (error).body || {});
    review.textContent = 'Review on iNaturalist';
    if (/** @type {{code?: string}} */ (error).code === 'inat_token_needed') {
      // Ask for a new token in place so the filled-in details are kept.
      showInatTokenRetry(/** @type {Error} */ (error).message, submission.expected_login);
      return;
    }
    showToast(_inatErrorMessage(error), 'error');
    return;
  }
  if (reviewingGeneration === generation) reviewingGeneration = -1;
  if (generation !== _inatModalGeneration) {
    tab?.close();
    return;
  }
  review.remove();
  document.getElementById('inatSubmitBtn')?.setAttribute('hidden', '');
  document.getElementById('inatAdd')?.setAttribute('hidden', '');
  const cancel = document.querySelector('#inatActions .modal-btn-cancel');
  if (cancel) cancel.textContent = 'Close';
  options.innerHTML = 'Photo uploaded. Sign in to the same iNaturalist account and click Save observation there. ' +
    '<a href="' + escapeAttr(url) + '" data-external-link target="_blank" rel="noopener">Open review page</a>';
  showCopies(options, saved);
  bindExternalLinks(options);
  if (!await openInatResult(tab, url) && generation === _inatModalGeneration) {
    showToast('Could not open iNaturalist. Use the review link to continue.', 'warning');
  }
}

/**
 * Opening the observation afterwards is handled by inatDoSubmit's
 * "Open after publishing" option.
 *
 * @param {InatQueueItem} item @param {HTMLElement} statusEl
 * @param {string | undefined} url
 */
function showInatSubmitted(item, statusEl, url) {
  item.submitted = true;
  statusEl.className = 'inat-card-status success';
  statusEl.innerHTML = '&#10003; Submitted — <a href="' + escapeAttr(url || '') + '" target="_blank" data-external-link style="color:var(--accent);">View on iNaturalist</a>';
  bindExternalLinks(statusEl);
}

/**
 * @param {InatQueueItem} item @param {HTMLElement} statusEl
 * @param {Error & {body?: {partial?: boolean, observation_url?: string, unconfirmed?:boolean}}} failure
 */
function showInatSubmitFailure(item, statusEl, failure) {
  statusEl.className = 'inat-card-status error';
  if (failure.body && failure.body.partial && failure.body.observation_url) {
    // The observation exists, so sending this card again would duplicate it.
    item.submitted = true;
    statusEl.innerHTML = '&#10007; ' + escapeHtml(failure.message) +
      ' <a href="' + escapeAttr(failure.body.observation_url) + '" target="_blank" rel="noopener" data-external-link style="color:var(--danger);text-decoration:underline;">View created observation</a>';
    bindExternalLinks(statusEl);
  } else {
    statusEl.textContent = '✗ ' + failure.message;
    // A later card may need another token. Never replay an uncertain creation.
    if (failure.body?.unconfirmed) item.submitted = true;
  }
  if (failure.body) showCopies(statusEl, /** @type {import('./inat-copies.js').CopyResult} */ (failure.body));
}

/** @param {HTMLButtonElement} btn */
function beginSubmission(btn) {
  const unlock = lockInatActions();
  document.getElementById('inatSingleOptions')?.setAttribute('hidden', '');
  document.getElementById('inatReviewBtn')?.setAttribute('hidden', '');
  btn.classList.add('modal-btn-primary');
  btn.disabled = true;
  btn.textContent = 'Submitting…';
  document.getElementById('inatAdd')?.setAttribute('hidden', '');
  document.getElementById('inatRemove')?.setAttribute('hidden', '');

  var progress = /** @type {HTMLElement} */ (document.getElementById('inatProgress'));
  var fill = /** @type {HTMLElement} */ (document.getElementById('inatProgressFill'));
  var text = /** @type {HTMLElement} */ (document.getElementById('inatProgressText'));
  fill.style.width = '0%';
  text.textContent = '';
  progress.style.display = 'block';
  return {fill, text, unlock};
}

/**
 * @param {InatQueueItem[]} queue @param {ReturnType<typeof readInatSubmission>[]} submissions
 * @param {number} generation @param {number} owner @param {HTMLButtonElement} btn
 * @param {HTMLElement} fill @param {HTMLElement} text
 */
async function submitQueue(queue, submissions, generation, owner, btn, fill, text) {
  const pending = queue.filter(item => !item.submitted);
  const body = submissions.filter((_, i) => !queue[i]?.submitted);
  const close = document.querySelector('#inatActions .modal-btn-cancel');
  if (close) close.textContent = 'Close · continues in Jobs';
  let succeeded = 0, tokenNeeded = false;
  try {
    const data = await postOperation('/api/jobs/inat-submit', {submissions:body}, job => {
      if (generation !== _inatModalGeneration) return;
      const done = job.progress?.current || 0;
      fill.style.width = Math.round(done / pending.length * 100) + '%';
      text.textContent = done + ' / ' + pending.length + ' processed · Cancel in Jobs';
    });
    if (generation !== _inatModalGeneration) return;
    for (const [index, item] of pending.entries()) {
      const status = /** @type {HTMLElement} */ (document.getElementById('inatStatus' + item.cardIndex));
      const result = data.results[index];
      if (!result || result.error) {
        showInatSubmitFailure(item, status, Object.assign(new Error(result?.error || 'Not submitted'), {body:result}));
        if (result?.code === 'inat_token_needed') {
          tokenNeeded = true;
          showInatTokenRetry(result.error, body[index]?.expected_login);
          break;
        }
      } else {
        showInatSubmitted(item, status, result.observation_url);
        showCopies(status, /** @type {import('./inat-copies.js').CopyResult} */ (result));
        succeeded++;
        const sub = body[index];
        if (sub?.taxon_id) document.dispatchEvent(new CustomEvent('inat:species-submitted', {
          detail:{login:sub.expected_login,id:sub.taxon_id,url:result.observation_url},
        }));
      }
      document.getElementById('inatTab' + item.cardIndex)?.classList.add(result && !result.error ? 'success' : 'error');
    }
    text.textContent = succeeded + ' / ' + pending.length + ' submitted. See Jobs for details.';
  } catch (error) {
    showToast((error instanceof Error ? error.message : 'Submission interrupted') +
      ' Check Jobs before submitting again.', 'error');
  } finally {
    if (owner === _inatSubmitOwner) {
      if (generation === _inatModalGeneration) finishInatSubmit(btn, queue, generation, succeeded, pending.length, tokenNeeded);
      else {
        _inatSubmitting = false;
        if (inatQueue === queue) inatQueue = [];
      }
    }
  }
}

export async function inatDoSubmit() {
  if (_lbGuardReadOnly()) return false;
  const btn = /** @type {HTMLButtonElement} */ (document.getElementById('inatSubmitBtn'));
  if (document.querySelector('#inatBrowserExport button:disabled') || btn.disabled || !inatQueue.length || document.getElementById('inatPicker') || !validInatTags()) return false;
  const submissions = checkedSubmissions();
  if (!submissions) return false;
  // The option is only offered while the dialog holds one observation.
  const open = inatQueue.length === 1 &&
    /** @type {HTMLInputElement | null} */ (document.getElementById('inatOpenAfter'))?.checked;
  let tab = open ? reserveInatTab() : null;
  const {fill, text, unlock} = beginSubmission(btn);
  var queue = inatQueue;
  var generation = _inatModalGeneration;
  var owner = ++_inatSubmitOwner;
  var total = queue.filter(item => !item.submitted).length;
  var done = 0;
  var succeeded = 0;
  var tokenNeeded = false;
  _inatSubmitting = true;
  _inatCancelled = false;

  if (queue.length > 1) {
    await submitQueue(queue, submissions, generation, owner, btn, fill, text);
    return;
  }

  // Walk the whole queue: after a token retry, earlier cards may already be
  // submitted, so `total` (the pending count) is not a valid index bound.
  for (var i = 0; i < queue.length; i++) {
    if (_inatCancelled || generation !== _inatModalGeneration) break;
    var item = queue[i]; if (!item || item.submitted) continue;
    var statusEl = /** @type {HTMLElement} */ (document.getElementById('inatStatus' + item.cardIndex));
    const submission = submissions[i]; if (!submission) continue;
    statusEl.className = 'inat-card-status';
    statusEl.textContent = 'Submitting...';

    try {
      var result = await /** @type {Promise<{error?: string, observation_url?: string} & import('./inat-copies.js').CopyResult>} */ (safeFetch('/api/inat/submit', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(submission),
      }, { toast: false }));

      if (!result.error && submission.taxon_id) {
        document.dispatchEvent(new CustomEvent('inat:species-submitted', {
          detail: {login: submission.expected_login, id: submission.taxon_id, url: result.observation_url},
        }));
      }
      if (generation !== _inatModalGeneration) {
        if (!result.error) succeeded++;
        done++;
        break;
      }
      if (result.error) {
        statusEl.className = 'inat-card-status error';
        statusEl.textContent = '✗ ' + result.error;
      } else {
        showInatSubmitted(item, statusEl, result.observation_url);
        showCopies(statusEl, result);
        succeeded++;
        if (open && result.observation_url) {
          const opened = await openInatResult(tab, result.observation_url);
          tab = null;
          if (!opened) showToast('Published. Use the observation link to open iNaturalist.', 'warning');
        }
      }
    } catch(e) { const failure = /** @type {Error & {body?: {partial?: boolean, observation_url?: string}}} */ (e instanceof Error ? e : new Error(String(e)));
      if (generation !== _inatModalGeneration) break;
      showInatSubmitFailure(item, statusEl, failure);
      if (/** @type {{before_upload?:boolean}|undefined} */ (failure.body)?.before_upload) {
        tab?.close();
        _inatSubmitting = false;
        unlock();
        document.getElementById('inatAdd')?.removeAttribute('hidden');
        const progress = document.getElementById('inatProgress');
        if (progress) progress.style.display = 'none';
        updateInatReview();
        return;
      }
      if (/** @type {{code?: string}} */ (failure).code === 'inat_token_needed') {
        // Every later observation would fail the same way.
        tokenNeeded = true;
        showInatTokenRetry(failure.message, submission.expected_login);
        break;
      }
    }

    done++;
    if (generation !== _inatModalGeneration) break;
    const tabButton = document.getElementById('inatTab' + item.cardIndex);
    if (tabButton) tabButton.classList.add(statusEl.classList.contains('error') ? 'error' : 'success');
    fill.style.width = Math.round((done / total) * 100) + '%';
    text.textContent = done + ' / ' + total + ' processed (' + succeeded + ' succeeded)';
  }

  tab?.close();
  if (owner !== _inatSubmitOwner) return;
  finishInatSubmit(btn, queue, generation, succeeded, total, tokenNeeded);
}

/**
 * Settle the modal once the submit loop that still owns it has stopped.
 *
 * @param {HTMLButtonElement} btn @param {InatQueueItem[]} queue
 * @param {number} generation @param {number} succeeded @param {number} total
 * @param {boolean} tokenNeeded
 */
function finishInatSubmit(btn, queue, generation, succeeded, total, tokenNeeded) {
  _inatSubmitting = false;
  if (_inatCancelled || generation !== _inatModalGeneration) {
    // Modal is already closed (closeInatModal deferred the queue cleanup
    // to us) — surface the partial result where the user can see it.
    _inatCancelled = false;
    if (inatQueue === queue) inatQueue = [];
    showToast('iNaturalist: submitted ' + succeeded + ' of ' + total + ', cancelled', 'info');
    return;
  }
  const failed = queue.find(item => document.getElementById('inatStatus' + item.cardIndex)?.classList.contains('error'));
  if (failed) selectObservation(failed.cardIndex);
  if (tokenNeeded) {
    btn.textContent = 'Waiting for token';
    return;
  }
  btn.hidden = true;
  // Change cancel to Close
  var cancel = document.querySelector('#inatActions .modal-btn-cancel'); if (cancel) cancel.textContent = 'Close';
}
