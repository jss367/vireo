import { _lbGuardReadOnly, _lbPageBrowseDisabledHint } from './state.js';
import { bindPublicationPreviews, publicationPreview } from './inat-preview.js';
import { editInatReview, takeInatReview } from '../navbar-edit-nav.js';
import { bindExternalLinks, safeEventSource, safeFetch, showToast } from '../navbar-shared-helpers.js';

/* ---------- iNat Submission ---------- */
/** @type {number | null} */ var _inatEscToken = null;

/** @type {InatQueueItem[]} */ export var inatQueue = [];  // [{photo_id, taxon_name, observed_on, latitude, longitude, description, geoprivacy, filename, already_submitted, existing_url}]
var _inatSubmitOwner = 0;
var _inatSubmitting = false;  // true while inatDoSubmit's loop is running
var _inatCancelled = false;   // set by closeInatModal to stop the loop gracefully
/** @type {InatPreparationFailure[]} */ var _inatQuickFailures = [];
var _inatModalGeneration = 0;
let preparationRequest = 0;
/** @type {EventSource | null} */ export var _inatExportStream = null;

function _closeInatExportStream() {
  if (!_inatExportStream) return;
  try { _inatExportStream.close(); } catch(e) {}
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
    oauth_login: data.oauth_login,
    taxon_name: taxon,
    species_options: options,
    location_pick: data.location_pick || null,
    observed_on: data.timestamp ? data.timestamp.substring(0, 10) : '',
    latitude: data.latitude != null ? data.latitude : '',
    longitude: data.longitude != null ? data.longitude : '',
    description: '',
    geoprivacy: 'open',
    filename: data.filename,
    edit_recipe: data.edit_recipe,
    publication_recipe: data.publication_recipe,
    publication_token: data.publication_token,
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
  var item = inatQueue[idx];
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
    const item = inatQueue[idx];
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
    const input = /** @type {HTMLInputElement | null} */ (document.getElementById('inatTaxon' + idx));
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
    ? String(item.latitude) + ', ' + String(item.longitude)
    : 'No location';
  return '<fieldset style="border:0;padding:0;margin:12px 0 0;display:flex;flex-direction:column;gap:8px;">' +
    '<legend style="font-size:13px;color:var(--text-primary);margin-bottom:7px;">Include with this photo</legend>' +
    _inatSpeciesChoiceHtml(item, idx) +
    _inatLocationPickHtml(item, idx) +
    '<label style="font-size:13px;color:var(--text-secondary);display:flex;align-items:center;gap:8px;">' +
      '<input id="inatIncludeTaxon' + idx + '" type="checkbox"' + (hasTaxon ? ' checked' : ' disabled') + '> Taxon: <span id="inatTaxonText' + idx + '">' + escapeHtml(taxonText) + '</span>' +
    '</label>' +
    '<label style="font-size:13px;color:var(--text-secondary);display:flex;align-items:center;gap:8px;">' +
      '<input id="inatIncludeDate' + idx + '" type="checkbox"' + (hasDate ? ' checked' : ' disabled') + '> Date: ' + escapeHtml(dateText) +
    '</label>' +
    '<label style="font-size:13px;color:var(--text-secondary);display:flex;align-items:center;gap:8px;">' +
      '<input id="inatIncludeLocation' + idx + '" type="checkbox"' + (hasLocation ? ' checked' : ' disabled') + '> Location: ' + escapeHtml(locationText) +
    '</label>' +
    '<label style="font-size:13px;color:var(--text-secondary);display:flex;align-items:center;gap:8px;">' +
      '<input id="inatIncludeDescription' + idx + '" type="checkbox"> Description' +
    '</label>' +
    '<textarea id="inatQuickDescription' + idx + '" aria-label="Description" placeholder="Description (optional)" style="width:100%;min-height:48px;box-sizing:border-box;background:var(--bg-secondary);color:var(--text-primary);border:1px solid var(--border-secondary);border-radius:3px;padding:6px 8px;font-size:12px;resize:vertical;"></textarea>' +
  '</fieldset>';
}

async function _inatOpenUrl(/** @type {string} */ url) {
  try {
    if (typeof openExternal === 'function') {
      return await openExternal(url);
    }
  } catch(e) {}
  return false;
}

function _inatQuickUploadUrl(/** @type {number} */ idx) {
  var item = inatQueue[idx]; if (!item) return 'https://www.inaturalist.org/observations/upload';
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
  return document.querySelectorAll(/** @type {'input'} */ ('#inatCards input[id], #inatCards select[id], #inatCards textarea[id]'));
}

/** @param {number} index @param {boolean} quick @param {InatPreparationFailure[]} failures */
function editInatPhoto(index, quick, failures) {
  const item = inatQueue[index];
  if (!item || _inatSubmitting || _lbGuardReadOnly()) return;
  const hint = _lbPageBrowseDisabledHint(item.photo_id);
  if (hint) return showToast(hint, 'warning');
  if (document.querySelector('#inatQuickExportBtn:disabled, #inatQuickTokenBtn:disabled')) {
    return showToast('Wait for the current action to finish before editing.', 'warning');
  }
  /** @type {Record<string,string|boolean>} */
  const fields = {};
  reviewFields().forEach(field => {
    fields[field.id] = field.type === 'checkbox' ? field.checked : field.value;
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
    /** @type {{recipe:LightboxRecipe|null}} */
    const saved = await safeFetch('/api/photos/' + item.photo_id + '/edit-recipe', {}, {toast:false});
    if (current !== preparationRequest) return;
    // A save supersedes the signed suggestion. Discarding the draft leaves
    // the original suggestion available to accept or decline as before.
    if (saved.recipe) {
      item.edit_recipe = saved.recipe;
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
    // Recompute the location disclosure after restoring all privacy choices.
    document.querySelector('#inatCards input[id^="inatIncludeLocation"], #inatCards input[id^="inatLat"]')
      ?.dispatchEvent(new Event('input'));
    document.querySelector('[data-inat-preview="' + review.index + '"]')?.scrollIntoView({block:'nearest'});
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
  return choice && !choice.checked ? undefined : item.publication_token;
}

/** @param {string} title @param {string} [sendLabel] */
function showInatDialog(title, sendLabel = '') {
  _inatModalGeneration++;
  _closeInatExportStream();
  if (_inatEscToken) Keymap.popEsc(_inatEscToken);
  _inatEscToken = Keymap.pushEsc(closeInatModal);

  document.getElementById('inatTokenSetup')?.remove();
  const cards = /** @type {HTMLElement} */ (document.getElementById('inatCards'));
  cards.replaceChildren();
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
  return '<div class="inat-card-status warning" style="margin-top:6px;">&#9888; Already submitted to iNaturalist: ' + linkOrText + '. Opening a new upload will create a duplicate observation.</div>';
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
  inatQueue.forEach((item, idx) => {
    if (item.submitted) return;
    document.querySelectorAll(/** @type {'input'} */ (
      '#inatCard' + idx + ' input, #inatCard' + idx + ' select, #inatCard' + idx + ' textarea, #inatCard' + idx + ' button'))
      .forEach(control => { control.disabled = false; });
    const status = document.getElementById('inatStatus' + idx);
    if (status) { status.className = 'inat-card-status'; status.textContent = ''; }
  });
  /** @type {HTMLElement} */ (document.getElementById('inatProgress')).style.display = 'none';
  btn.disabled = false;
  btn.textContent = inatQueue.length === 1 ? 'Publish now'
    : pending === 1 ? 'Send to iNaturalist' : 'Send All to iNaturalist';
  const cancel = document.querySelector('#inatActions .modal-btn-cancel'); if (cancel) cancel.textContent = 'Cancel';
}

export async function openInatQuickModal(/** @type {InatQueueItem[]} */ items, /** @type {InatPreparationFailure[]} */ failures) {
  inatQueue = items.slice();
  _inatQuickFailures = (failures || []).slice();
  const title = items.length === 1 ? 'Send to iNaturalist' : 'Send ' + items.length + ' photos to iNaturalist';
  const cards = showInatDialog(title);
  showInatTokenSetup('Direct submission needs an iNaturalist token.', 'for 24 hours of manual access.', () => {
    if (!inatQueue[0]?.comparison?.additionalPhotoIds?.length) _inatApplyQuickChoicesToQueue();
    openInatModal(_inatQuickFailures);
  });
  const additional = items[0]?.comparison?.additionalPhotoIds;
  if (additional?.length) {
    cards.textContent = (1 + additional.length) + ' views of one individual';
    return;
  }
  var html = '';
  if (items.length === 1 && items[0]) {
    html += '<div class="inat-card">' +
      publicationPreview(items[0], 0, _inatAlreadySubmittedWarning(items[0])) +
      '<div style="font-size:13px;line-height:1.5;color:var(--text-secondary);">' +
        'Choose which details Vireo should add to the exported JPEG and upload link.' +
      '</div>' +
      _inatQuickOptions(items[0], 0) +
      '<div style="margin-top:12px;">' +
        '<a class="modal-btn modal-btn-primary" href="' + escapeAttr(items[0].upload_url || 'https://www.inaturalist.org/observations/upload') + '" target="_blank" rel="noopener" data-inat-upload="0" style="display:inline-block;text-decoration:none;">Open Upload Page</a>' +
        '<button type="button" class="modal-btn" data-inat-copy-url="0" style="margin-left:8px;">Copy URL</button>' +
      '</div>' +
    '</div>';
  } else {
    html += '<div class="inat-card">' +
      '<div style="font-size:13px;line-height:1.5;color:var(--text-secondary);margin-bottom:10px;">' +
        'To upload through your browser, export the JPEGs and open an upload page for each photo.' +
      '</div>';
    items.forEach(function(item, idx) {
      html += '<div style="display:flex;flex-direction:column;gap:4px;padding:8px 0;border-top:1px solid var(--border-primary);">' +
        publicationPreview(item, idx, _inatAlreadySubmittedWarning(item)) +
        '<div style="display:flex;align-items:center;justify-content:space-between;gap:12px;">' +
          '<span style="display:flex;align-items:center;gap:8px;white-space:nowrap;">' +
            '<a href="' + escapeAttr(item.upload_url || 'https://www.inaturalist.org/observations/upload') + '" target="_blank" rel="noopener" data-inat-upload="' + idx + '" style="color:var(--accent);font-size:12px;">Open Upload</a>' +
            '<button type="button" data-inat-copy-url="' + idx + '" style="border:0;background:none;color:var(--text-secondary);font-size:12px;cursor:pointer;padding:0;">Copy URL</button>' +
          '</span>' +
        '</div>' +
        _inatQuickOptions(item, idx) +
      '</div>';
    });
    html += '</div>';
  }

  if (failures && failures.length) {
    html += '<div class="inat-card-status error" style="margin-top:10px;">' +
      escapeHtml(failures.length + ' photo' + (failures.length === 1 ? '' : 's') + ' could not be prepared.') +
      '</div>';
  }

  var exportLabel = items.length === 1 ? 'Export JPEG\u2026' : 'Export ' + items.length + ' JPEGs\u2026';
  html += '<div class="inat-card">' +
    '<div style="font-size:13px;color:var(--text-primary);font-weight:600;margin-bottom:5px;">Upload through your browser</div>' +
    '<div style="font-size:12px;line-height:1.5;color:var(--text-secondary);margin-bottom:9px;">' +
      'Export edited JPEG' + (items.length === 1 ? '' : 's') + ' with only the checked metadata, then add ' + (items.length === 1 ? 'it' : 'them') + ' on the iNaturalist upload page.' +
    '</div>' +
    '<button type="button" class="modal-btn modal-btn-primary" id="inatQuickExportBtn">' + escapeHtml(exportLabel) + '</button>' +
    '<div class="inat-card-status" id="inatQuickExportStatus"></div>' +
  '</div>';

  _inatRenderQuickCards(cards, html);
}

/** @param {HTMLElement} cards @param {boolean} quick */
function bindInatLocationSummary(cards, quick) {
  if (quick && !cards.querySelector('[id^="inatIncludeLocation"]')) return;
  const panel = document.createElement('div');
  panel.className = 'inat-location-summary';
  const summary = document.createElement('p');
  summary.id = 'inatLocationSummary';
  summary.setAttribute('aria-live', 'polite');
  const omit = document.createElement('button');
  omit.type = 'button';
  omit.className = 'modal-btn modal-btn-cancel';
  omit.textContent = 'Omit all coordinates';
  panel.append(summary, omit);
  cards.prepend(panel);

  function refresh() {
    let available = 0;
    let included = 0;
    let open = 0;
    let incomplete = false;
    inatQueue.forEach((item, idx) => {
      if (usableInatCoordinates(item)) available++;
      if (quick) {
        if (/** @type {HTMLInputElement} */ (document.getElementById('inatIncludeLocation' + idx)).checked) included++;
      } else {
        const observation = readInatSubmission(item, idx);
        if (usableInatCoordinates(observation)) {
          included++;
          if (observation.geoprivacy === 'open') open++;
        } else if (observation.latitude !== null || observation.longitude !== null) incomplete = true;
      }
    });
    omit.disabled = !included && !incomplete;
    omit.hidden = !available && omit.disabled;
    const review = /** @type {HTMLButtonElement | null} */ (document.getElementById('inatReviewBtn'));
    const hint = document.getElementById('inatReviewHint');
    if (review && hint) {
      review.disabled = included > open;
      hint.textContent = review.disabled
        ? 'iNaturalist’s form can’t preset geoprivacy. Omit coordinates to review, or publish directly with this setting.'
        : 'Review uploads the photo with any notes. You save the observation on iNaturalist.' +
          (included ? ' The link includes exact coordinates.' : '');
    }
    let message = inatQueue.length === 1
      ? (available ? 'This photo has GPS coordinates.' : 'This photo has no GPS coordinates.')
      : available + ' of ' + inatQueue.length + ' photos have GPS coordinates.';
    message += available && !included && !incomplete
      ? ' Vireo will omit coordinates and place keywords.'
      : ' Vireo will omit place keywords.';
    if (included && quick) {
      message += ' Full coordinates will be included for ' + included + (included === 1 ? ' photo.' : ' photos.') +
        ' Anyone with the JPEG or upload link can read the coordinates. Opening the link sends them to iNaturalist.';
    } else if (included) {
      message += ' iNaturalist receives full coordinates for ' + included + (included === 1 ? ' observation. ' : ' observations. ') +
        open + ' set to Open. Obscured and Private limit public display but still send coordinates.';
    }
    if (incomplete) message += ' Enter a valid latitude and longitude or clear both.';
    summary.textContent = message;
  }
  omit.addEventListener('click', () => {
    cards.querySelectorAll(/** @type {'input'} */ ('input[id^="inatIncludeLocation"]')).forEach(box => { box.checked = false; });
    cards.querySelectorAll(/** @type {'input'} */ ('input[id^="inatLat"], input[id^="inatLng"]')).forEach(field => { field.value = ''; });
    refresh();
  });
  cards.querySelectorAll('input[id^="inatIncludeLocation"], input[id^="inatLat"], input[id^="inatLng"], select[id^="inatGeo"]')
    .forEach(control => control.addEventListener('input', refresh));
  refresh();
}

/** @param {HTMLElement} cards @param {string} html */
function _inatRenderQuickCards(cards, html) {
  cards.innerHTML = html;
  bindExternalLinks(cards);
  bindPublicationPreviews(cards, inatQueue, idx => editInatPhoto(idx, true, _inatQuickFailures));
  _inatBindSpeciesChoices(cards, _inatQuickSpeciesChanged);
  bindInatLocationSummary(cards, true);
  cards.querySelectorAll('[data-inat-upload]').forEach(function(link) {
    var idx = Number(link.getAttribute('data-inat-upload'));
    link.addEventListener('click', function(event) { openInatQuickUpload(/** @type {MouseEvent} */ (event), idx); });
  });
  cards.querySelectorAll('[data-inat-copy-url]').forEach(function(button) {
    var idx = Number(button.getAttribute('data-inat-copy-url'));
    button.addEventListener('click', function() { copyInatQuickUploadUrl(idx); });
  });
  var exportButton = document.getElementById('inatQuickExportBtn');
  if (exportButton) exportButton.addEventListener('click', function() { exportInatQuickPhotos(); });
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
    button.textContent = 'Validate & Save';
    input.focus();
  }
}

function _inatQuickExportSubmissions() {
  return inatQueue.map(function(item, idx) {
    var description = /** @type {HTMLTextAreaElement} */ (document.getElementById('inatQuickDescription' + idx));
    return {
      photo_id: item.photo_id,
      publication_token: previewToken(item, idx),
      taxon_name: item.taxon_name || '',
      observed_on: item.observed_on || '',
      latitude: item.latitude,
      longitude: item.longitude,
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
    if (!choice.publication_token) {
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
    }
    item.description = choice.include_description ? choice.description : '';
  });
}

/** @typedef {{status: HTMLElement, button: HTMLButtonElement, label: string, generation: number, itemCount: number}} InatExportRun */

/** @param {unknown} e */ function _inatErrorMessage(e) {
  return e instanceof Error ? e.message : String(e);
}

function _inatExportFailed(/** @type {InatExportRun} */ run, /** @type {string} */ message) {
  run.status.className = 'inat-card-status error';
  run.status.textContent = '✗ ' + message;
  run.button.disabled = false;
  run.button.textContent = run.label;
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
  } else if (!count) {
    status.className = 'inat-card-status error';
    status.textContent = '✗ ' + (
      failed ? (result.errors?.[0]?.error || 'Export failed') : 'No photos were exported.'
    );
  } else {
    status.className = failed ? 'inat-card-status warning' : 'inat-card-status success';
    status.textContent = '✓ Exported ' + count + ' JPEG' + (count === 1 ? '' : 's') +
      (failed ? '; ' + failed + ' failed.' : '.') +
      (result.revealed ? ' Revealed in the file manager.' : '');
  }
  run.button.disabled = false;
  run.button.textContent = run.label;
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
      try { exportStream.close(); } catch(e) {}
      _inatExportStream = null;
      _inatReportExportResult(run, done);
    },
    onError: function() {
      var isCurrentStream = _inatExportStream === exportStream;
      if (!isCurrentStream || run.generation !== _inatModalGeneration) return;
      try { exportStream.close(); } catch(e) {}
      _inatExportStream = null;
      _inatExportFailed(run, 'Lost the export progress connection.');
    },
  });
  _inatExportStream = exportStream;
}

export async function exportInatQuickPhotos() {
  var status = /** @type {HTMLElement} */ (document.getElementById('inatQuickExportStatus'));
  var button = /** @type {HTMLButtonElement} */ (document.getElementById('inatQuickExportBtn'));
  if (!button || button.disabled) return;
  var queue = inatQueue;
  var itemCount = queue.length;
  /** @type {InatExportRun} */ var run = {
    status: status, button: button, generation: _inatModalGeneration, itemCount: itemCount,
    label: itemCount === 1 ? 'Export JPEG…' : 'Export ' + itemCount + ' JPEGs…',
  };
  var submissions = _inatQuickExportSubmissions();
  var destination;
  button.disabled = true;
  button.textContent = 'Choosing folder…';
  try {
    destination = await _inatPickExportFolder();
  } catch(e) {
    if (run.generation !== _inatModalGeneration) return;
    _inatExportFailed(run, 'Could not open the folder picker: ' + _inatErrorMessage(e));
    return;
  }
  if (!destination) {
    if (run.generation === _inatModalGeneration && inatQueue === queue) {
      button.disabled = false;
      button.textContent = run.label;
    }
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
  const title = inatQueue.length === 1 ? 'Submit to iNaturalist' : 'Submit ' + inatQueue.length + ' observations to iNaturalist';
  const login = inatQueue[0]?.oauth_login;
  const single = inatQueue.length === 1;
  const cards = showInatDialog(login ? title + ' as ' + login : title, single ? 'Publish now' : 'Send All to iNaturalist');
  if (single) addSingleActions(!inatQueue[0]?.comparison?.additionalPhotoIds?.length);
  var html = login ? '' : '<div class="inat-card-status">Using a manual token. ' +
    '<a href="/settings?category=integrations#inat-account">Connect in Settings for automatic renewal</a></div>';
  inatQueue.forEach(function(item, idx) {
    var warn = item.comparison?.additionalPhotoIds?.length ? '<div>' + (1 + item.comparison.additionalPhotoIds.length) + ' views of one individual</div>' : '';
    if (item.already_submitted) {
      warn += '<div class="inat-card-status warning">&#9888; Already submitted: <a href="' + escapeAttr(item.existing_url || '') + '" target="_blank" data-external-link style="color:var(--warning);">' + escapeHtml(item.existing_url || '') + '</a></div>';
    }
    html += '<div class="inat-card" id="inatCard' + idx + '">' +
      publicationPreview(item, idx, warn) + _inatSpeciesChoiceHtml(item, idx) +
      _inatLocationPickHtml(item, idx) +
      '<div class="inat-card-fields">' +
        '<div><label>Species / Taxon</label><input id="inatTaxon' + idx + '" value="' + escapeAttr(item.taxon_name) + '"></div>' +
        '<div><label>Date observed</label><input id="inatDate' + idx + '" type="date" value="' + escapeAttr(item.observed_on) + '"></div>' +
        '<div><label>Latitude</label><input id="inatLat' + idx + '" value="' + escapeAttr(String(item.latitude)) + '"></div>' +
        '<div><label>Longitude</label><input id="inatLng' + idx + '" value="' + escapeAttr(String(item.longitude)) + '"></div>' +
        '<div><label>Geoprivacy</label><select id="inatGeo' + idx + '"><option value="open">Open</option><option value="obscured">Obscured</option><option value="private">Private</option></select></div>' +
        '<div></div>' +
        '<textarea id="inatDesc' + idx + '" placeholder="Notes (optional)">' + escapeHtml(item.description || '') + '</textarea>' +
      '</div>' +
      '<div class="inat-card-status" id="inatStatus' + idx + '"></div>' +
    '</div>';
  });
  if (failures && failures.length) {
    html += '<div class="inat-card-status error" style="margin-top:10px;">' +
      escapeHtml(failures.length + ' photo' + (failures.length === 1 ? '' : 's') + ' could not be prepared.') +
      '</div>';
  }
  cards.innerHTML = html;
  bindExternalLinks(cards);
  bindPublicationPreviews(cards, inatQueue, idx => editInatPhoto(idx, false, failures));
  _inatBindSpeciesChoices(cards, _inatDirectSpeciesChanged);
  bindInatLocationSummary(cards, false);
}

export function closeInatModal() {
  preparationRequest++;
  _inatModalGeneration++;
  document.getElementById('inatTokenSetup')?.remove();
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

/** @param {InatQueueItem} item @param {number} i */
function readInatSubmission(item, i) {
  const field = (/** @type {string} */ prefix) =>
    /** @type {HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement} */ (document.getElementById(prefix + i)).value;
  const taxon = field('inatTaxon').trim();
  const lat = field('inatLat').trim();
  const lng = field('inatLng').trim();
  return {
    photo_id: item.photo_id,
    oauth_login: item.oauth_login,
    publication_token: previewToken(item, i),
    taxon_name: taxon,
    taxon_id: item.comparison?.name === taxon ? item.comparison.id : undefined,
    expected_login: item.comparison?.login,
    additional_photo_ids: item.comparison?.additionalPhotoIds,
    observed_on: field('inatDate'),
    latitude: lat === '' ? null : Number(lat),
    longitude: lng === '' ? null : Number(lng),
    description: field('inatDesc').trim(),
    geoprivacy: field('inatGeo'),
  };
}

/** @param {boolean} canReview */
function addSingleActions(canReview) {
  const submit = /** @type {HTMLButtonElement} */ (document.getElementById('inatSubmitBtn'));
  const options = document.createElement('div');
  options.id = 'inatSingleOptions';
  options.innerHTML = '<p id="inatReviewHint" aria-live="polite"></p>' +
    '<label><input type="checkbox" id="inatOpenAfter"> Open after publishing</label>';
  submit.parentElement?.before(options);
  const open = /** @type {HTMLInputElement} */ (options.querySelector('input'));
  open.checked = isVireoDesktop();
  if (!canReview) {
    options.querySelector('p')?.remove();
    return;
  }
  const review = document.createElement('button');
  review.id = 'inatReviewBtn';
  review.type = 'button';
  review.className = 'modal-btn modal-btn-primary';
  review.textContent = 'Review on iNaturalist';
  review.setAttribute('aria-describedby', 'inatReviewHint');
  review.addEventListener('click', reviewOnInat);
  submit.classList.remove('modal-btn-primary');
  submit.before(review);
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
  const submissions = inatQueue.map(readInatSubmission);
  if (submissions.some(s => (s.latitude !== null || s.longitude !== null) && !usableInatCoordinates(s))) {
    showToast('Enter a valid latitude and longitude or clear both before sending.', 'error');
    return null;
  }
  return submissions;
}

function lockInatActions() {
  const controls = document.querySelectorAll(/** @type {'input'} */ (
    '#inatCards input, #inatCards select, #inatCards textarea, #inatCards button, ' +
    '#inatReviewBtn, #inatSubmitBtn, #inatOpenAfter'
  ));
  const enabled = Array.from(controls).filter(control => !control.disabled);
  enabled.forEach(control => { control.disabled = true; });
  return () => enabled.forEach(control => { control.disabled = false; });
}

async function reviewOnInat() {
  const review = /** @type {HTMLButtonElement | null} */ (document.getElementById('inatReviewBtn'));
  if (_lbGuardReadOnly() || !review || review.disabled || inatQueue.length !== 1) return;
  const submission = checkedSubmissions()?.[0];
  if (!submission) return;
  const generation = _inatModalGeneration;
  const options = /** @type {HTMLElement} */ (document.getElementById('inatSingleOptions'));
  const tab = reserveInatTab();
  const unlock = lockInatActions();
  review.textContent = 'Uploading photo…';
  let url;
  try {
    const result = await /** @type {Promise<{review_url: string}>} */ (safeFetch('/api/inat/review', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(submission),
    }, {toast: false}));
    url = result.review_url;
    if (!url) throw new Error('iNaturalist did not return a review link.');
  } catch (error) {
    tab?.close();
    if (generation !== _inatModalGeneration) return;
    unlock();
    review.textContent = 'Review on iNaturalist';
    if (/** @type {{code?: string}} */ (error).code === 'inat_token_needed') {
      // Ask for a new token in place so the filled-in details are kept.
      showInatTokenRetry(/** @type {Error} */ (error).message, submission.expected_login);
      return;
    }
    showToast(_inatErrorMessage(error), 'error');
    return;
  }
  if (generation !== _inatModalGeneration) {
    tab?.close();
    return;
  }
  review.remove();
  document.getElementById('inatSubmitBtn')?.setAttribute('hidden', '');
  const cancel = document.querySelector('#inatActions .modal-btn-cancel');
  if (cancel) cancel.textContent = 'Close';
  options.innerHTML = 'Photo uploaded. Sign in to the same iNaturalist account and click Save observation there. ' +
    '<a href="' + escapeAttr(url) + '" data-external-link target="_blank" rel="noopener">Open review page</a>';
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
 * @param {Error & {body?: {partial?: boolean, observation_url?: string}}} failure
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
  }
}

export async function inatDoSubmit() {
  if (_lbGuardReadOnly()) return false;
  const btn = /** @type {HTMLButtonElement} */ (document.getElementById('inatSubmitBtn'));
  if (btn.disabled || !inatQueue.length) return false;
  const submissions = checkedSubmissions();
  if (!submissions) return false;
  const open = /** @type {HTMLInputElement | null} */ (document.getElementById('inatOpenAfter'))?.checked;
  let tab = open ? reserveInatTab() : null;
  lockInatActions();
  document.getElementById('inatSingleOptions')?.remove();
  document.getElementById('inatReviewBtn')?.remove();
  btn.classList.add('modal-btn-primary');
  btn.textContent = 'Submitting...';

  var progress = /** @type {HTMLElement} */ (document.getElementById('inatProgress'));
  var fill = /** @type {HTMLElement} */ (document.getElementById('inatProgressFill'));
  var text = /** @type {HTMLElement} */ (document.getElementById('inatProgressText'));
  progress.style.display = 'block';

  var queue = inatQueue;
  var generation = _inatModalGeneration;
  var owner = ++_inatSubmitOwner;
  var total = queue.filter(item => !item.submitted).length;
  var done = 0;
  var succeeded = 0;
  var tokenNeeded = false;
  _inatSubmitting = true;
  _inatCancelled = false;

  // Walk the whole queue: after a token retry, earlier cards may already be
  // submitted, so `total` (the pending count) is not a valid index bound.
  for (var i = 0; i < queue.length; i++) {
    if (_inatCancelled || generation !== _inatModalGeneration) break;
    var item = queue[i]; if (!item || item.submitted) continue;
    var statusEl = /** @type {HTMLElement} */ (document.getElementById('inatStatus' + i));
    const submission = submissions[i]; if (!submission) continue;
    statusEl.className = 'inat-card-status';
    statusEl.textContent = 'Submitting...';

    try {
      var result = await /** @type {Promise<{error?: string, observation_url?: string}>} */ (safeFetch('/api/inat/submit', {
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
      if (/** @type {{code?: string}} */ (failure).code === 'inat_token_needed') {
        // Every later observation would fail the same way.
        tokenNeeded = true;
        showInatTokenRetry(failure.message, submission.expected_login);
        break;
      }
    }

    done++;
    if (generation !== _inatModalGeneration) break;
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
  if (tokenNeeded) {
    btn.textContent = 'Waiting for token';
    return;
  }
  btn.textContent = 'Done';
  // Change cancel to Close
  var cancel = document.querySelector('#inatActions .modal-btn-cancel'); if (cancel) cancel.textContent = 'Close';
}
