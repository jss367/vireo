import { lbState } from './shared-state.js';
import { _lbGuardReadOnly, _lbPhotoDataByPhoto, vireoLightboxSession } from './state.js';
import { safeFetch, showToast } from '../navbar-shared-helpers.js';

// --- Species Representative panel, shared across every page's lightbox.
// Driven by the `life_list` block on GET /api/photos/<id> (cached in
// _lbPhotoDataByPhoto), so the action works wherever a photo is opened — not
// just on the /life-list page. Each eligible species gets its own row; the
// button reflects real state.
function _lbEnsureLifeListPanel() {
  var actions = document.getElementById('lightboxCuration');
  if (!actions) return null;
  var panel = document.getElementById('lifeListLightboxPanel');
  if (!panel) {
    panel = document.createElement('div');
    panel.id = 'lifeListLightboxPanel';
    panel.className = 'lifelist-lb-panel';
    actions.insertBefore(panel, actions.firstChild);
  }
  return panel;
}

export function _lbRenderLifeListPanel(/** @type {number} */ photoId) {
  const panel = _lbEnsureLifeListPanel();
  if (!panel) return;
  var data = _lbPhotoDataByPhoto[String(photoId)];
  var entries = (data && data.life_list) || [];
  if (!entries.length) {
    panel.innerHTML = '';
    panel.style.visibility = 'hidden';
    panel.setAttribute('aria-hidden', 'true');
    return;
  }
  panel.style.visibility = 'visible';
  panel.setAttribute('aria-hidden', 'false');
  panel.innerHTML = '';
  entries.forEach(function(entry) {
    var row = document.createElement('div');
    row.className = 'lifelist-lb-row';
    var label = document.createElement('span');
    label.className = 'lifelist-lb-species';
    label.textContent = entry.species;
    var btn = document.createElement('button');
    btn.type = 'button';
    if (entry.is_current_photo) {
      btn.className = 'primary';
      btn.textContent = 'Best of all time';
    } else {
      btn.textContent = 'Make best of all time';
    }
    btn.disabled = lbState.readOnly;
    btn.title = lbState.readOnly ? lbState.readOnlyMessage : 'Choose the Life List photo for ' + entry.species + ' across all years';
    btn.addEventListener('click', function(event) {
      event.stopPropagation();
      setLifeListPhoto(entry.species, photoId, btn);
    });
    row.appendChild(label);
    row.appendChild(btn);
    panel.appendChild(row);
  });
}

/**
 * @param {string} species
 * @param {number} photoId
 * @param {HTMLButtonElement} [button]
 * @param {string} [year]
 */
async function setLifeListPhoto(species, photoId, button, year) {
  if (_lbGuardReadOnly()) return false;
  if (!species || !photoId) return;
  if (button) button.disabled = true;
  try {
    /** @type {{workspace_leader?: number | null}} */
    var saved = await safeFetch('/api/photo-preferences', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ purpose: 'species_representative', species: species, photo_id: photoId, year }),
    });
    // Re-read this photo's block so the panel shows the honest new state, and
    // refresh the lightbox's cache so re-renders stay consistent.
    try {
      var fresh = await /** @type {Promise<LightboxPhoto>} */ (safeFetch('/api/photos/' + photoId, {}, { toast: false }));
      if (fresh) _lbPhotoDataByPhoto[String(photoId)] = fresh;
    } catch (e) { /* keep the panel usable even if the refresh fails */ }
    if (vireoLightboxSession.requestedPhotoId() === photoId) _lbRenderLifeListPanel(photoId);
    // Let the /life-list page (or any listener) refresh its grid + ribbons.
    document.dispatchEvent(new CustomEvent('lifelist:changed', {
      detail: { species, photoId: year ? saved.workspace_leader : photoId },
    }));
    if (typeof showToast === 'function') {
      showToast((year ? 'Best of ' + year + ' set for ' : 'Best of all time set for ') + species, 'success');
    }
  } finally {
    if (button) button.disabled = false;
  }
}

function _lifeListEntriesFromPhotoLike(/** @type {LightboxPhoto | null | undefined} */ photo) {
  if (!photo) return [];
  if (Array.isArray(photo.life_list)) {
    return photo.life_list.filter(function(entry) {
      return entry && entry.species;
    });
  }
  if (Array.isArray(photo.species)) {
    if (photo.flag === 'rejected') return [];
    return photo.species.filter(Boolean).map(function(species) {
      return { species: species, is_current_photo: false, is_species_representative: false };
    });
  }
  if (typeof photo.species === 'string' && photo.species && photo.flag !== 'rejected') {
    return [{ species: photo.species, is_current_photo: false, is_species_representative: false }];
  }
  return [];
}

function menuPhoto(/** @type {number} */ photoId, /** @type {LightboxCurationOptions | undefined} */ opts) {
  opts = opts || {};
  var photo = null;
  if (typeof opts.getPhoto === 'function') {
    photo = opts.getPhoto(photoId);
  }
  if (!photo && opts.photoById) {
    photo = opts.photoById[String(photoId)] || opts.photoById[photoId];
  }
  return photo;
}

async function chooseSpeciesRepresentativeForPhoto(/** @type {number} */ photoId) {
  if (!photoId) return;
  var data;
  try {
    data = await /** @type {Promise<LightboxPhoto>} */ (safeFetch('/api/photos/' + photoId));
  } catch (err) {
    return;
  }
  var entries = _lifeListEntriesFromPhotoLike(data);
  if (!entries.length) {
    if (typeof showToast === 'function') {
      showToast('No eligible species keyword on this photo', 'warning');
    }
    return;
  }
  var entry = entries[0]; if (!entry) return;
  if (entries.length > 1) {
    var names = entries.map(function(e) { return e.species; });
    var choice = await Vireo.prompt({
      title: 'Make this the best of all time for which species?',
      label: 'Species', choices: names, value: names[0], confirmLabel: 'Make best of all time',
    });
    if (!choice) return;
    entry = entries.find(function(e) { return e.species === choice; }) || { species: choice };
  }
  await setLifeListPhoto(entry.species, photoId);
}

/** @type {LightboxApi['buildSpeciesRepresentativeMenuItems']} */ export function buildSpeciesRepresentativeMenuItems(photoIds, opts) {
  opts = opts || {};
  photoIds = (photoIds || []).filter(function(id) { return id != null; });
  if (!photoIds.length) return [];
  if (photoIds.length !== 1) {
    var anyEligible = photoIds.some(function(id) {
      return _lifeListEntriesFromPhotoLike(menuPhoto(id, opts)).length > 0;
    });
    if (!anyEligible && !opts.showFetchFallback) return [];
    return [{
      label: 'Make best of all time',
      disabled: true,
      disabledHint: 'Select a single photo',
    }];
  }
  const photoId = photoIds[0]; if (photoId == null) return [];
  var photo = menuPhoto(photoId, opts);
  var entries = _lifeListEntriesFromPhotoLike(photo);
  // Read the camera's calendar date directly. Converting to local time can change the year.
  var year = photo?.timestamp?.match(/^([1-9][0-9]{3})-/)?.[1];
  if (entries.length) {
    return entries.flatMap(function(entry) {
      var items = [];
      if (year) items.push({
        label: 'Make best of ' + year + ' — ' + entry.species,
        onClick: function() { setLifeListPhoto(entry.species, photoId, undefined, year); },
      });
      // Even the provisional leader of a tie can be chosen over its peers.
      items.push({
        label: 'Make best of all time — ' + entry.species,
        onClick: function() { setLifeListPhoto(entry.species, photoId); },
      });
      return items;
    });
  }
  if (!opts.showFetchFallback) return [];
  return [{
    label: 'Make best of all time\u2026',
    onClick: function() { chooseSpeciesRepresentativeForPhoto(photoId); },
  }];
}

function _highlightEntriesFromPhotoLike(/** @type {LightboxPhoto | null | undefined} */ photo) {
  if (!photo) return [];
  if (Array.isArray(photo.highlight_list)) {
    return photo.highlight_list.filter(function(entry) {
      return entry && entry.species;
    });
  }
  return [];
}

function _highlightMenuEntriesForPhotoId(/** @type {number} */ photoId, /** @type {LightboxCurationOptions | undefined} */ opts) {
  return _highlightEntriesFromPhotoLike(menuPhoto(photoId, opts));
}

async function setSpeciesHighlightFromMenu(/** @type {string} */ species, /** @type {number} */ photoId) {
  if (!species || !photoId) return;
  await safeFetch('/api/species-highlights', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ species: species, photo_id: photoId }),
  });
  try {
    var fresh = await /** @type {Promise<LightboxPhoto>} */ (safeFetch('/api/photos/' + photoId, {}, { toast: false }));
    if (fresh && typeof _lbPhotoDataByPhoto !== 'undefined') {
      _lbPhotoDataByPhoto[String(photoId)] = fresh;
    }
  } catch (e) { /* The highlight is saved; the panel shows it after the next load. */ }
  document.dispatchEvent(new CustomEvent('highlights:changed', {
    detail: { species: species, photoId: photoId },
  }));
  var loadHighlights = Vireo.pageHook('loadHighlights');
  if (loadHighlights) {
    await loadHighlights();
    var updateHighlightsLightboxControls = Vireo.pageHook('updateHighlightsLightboxControls');
    if (updateHighlightsLightboxControls) updateHighlightsLightboxControls(photoId);
  }
  if (typeof showToast === 'function') {
    showToast('Added to Highlights', 'success');
  }
}

async function chooseSpeciesHighlightForPhoto(/** @type {number} */ photoId) {
  if (!photoId) return;
  var data;
  try {
    data = await /** @type {Promise<LightboxPhoto>} */ (safeFetch('/api/photos/' + photoId));
  } catch (err) {
    return;
  }
  var entries = _highlightEntriesFromPhotoLike(data);
  if (!entries.length) {
    if (typeof showToast === 'function') {
      showToast('No eligible highlight species on this photo', 'warning');
    }
    return;
  }
  var entry = entries[0]; if (!entry) return;
  if (entries.length > 1) {
    var names = entries.map(function(e) { return e.species; });
    var choice = await Vireo.prompt({
      title: 'Add as a highlight for which species?',
      label: 'Species', choices: names, value: names[0], confirmLabel: 'Add to highlights',
    });
    if (!choice) return;
    entry = entries.find(function(e) { return e.species === choice; }) || { species: choice };
  }
  await setSpeciesHighlightFromMenu(entry.species, photoId);
}

/** @type {LightboxApi['buildSpeciesHighlightMenuItems']} */ export function buildSpeciesHighlightMenuItems(photoIds, opts) {
  opts = opts || {};
  photoIds = (photoIds || []).filter(function(id) { return id != null; });
  if (!photoIds.length) return [];
  if (photoIds.length !== 1) {
    return [{
      label: 'Add to Highlights',
      disabled: true,
      disabledHint: 'Select a single photo',
    }];
  }
  const photoId = photoIds[0]; if (photoId == null) return [];
  var entries = _highlightMenuEntriesForPhotoId(photoId, opts);
  if (entries.length) {
    return entries.map(function(entry) {
      return {
        label: (entry.is_highlighted ? 'Highlighted' : 'Add to Highlights') + ' \u2014 ' + entry.species,
        disabled: !!entry.is_highlighted,
        disabledHint: entry.is_highlighted ? 'Already highlighted' : undefined,
        onClick: function() { setSpeciesHighlightFromMenu(entry.species, photoId); },
      };
    });
  }
  if (!opts.showFetchFallback) return [];
  return [{
    label: 'Add to Highlights\u2026',
    onClick: function() { chooseSpeciesHighlightForPhoto(photoId); },
  }];
}

document.addEventListener('lightbox:readonlychanged', () => {
  const photoId = vireoLightboxSession.displayedPhotoId();
  if (photoId != null) _lbRenderLifeListPanel(photoId);
});

document.addEventListener('lightbox:photochanged', function(event) {
  var detail = /** @type {CustomEvent<{photoId: number}>} */ (event).detail; var pid = detail ? detail.photoId : null;
  // Render from cache now (instant when revisiting a loaded photo); the panel
  // re-renders again once the fresh /api/photos fetch resolves.
  if (pid != null) _lbRenderLifeListPanel(pid);
});

// A photo's flag decides representative eligibility (a rejected photo can't be
// a representative, per _photo_can_be_life_list_preference). The cached
// `life_list` block goes stale the moment the user changes the flag from the
// lightbox, so re-fetch it and re-render — this hides the panel when the photo
// becomes rejected and re-shows it when the flag is cleared again.
document.addEventListener('lightbox:flagchanged', async function(event) {
  var detail = /** @type {CustomEvent<{photoId: number}>} */ (event).detail; var pid = detail ? detail.photoId : null;
  if (pid == null || vireoLightboxSession.requestedPhotoId() !== pid) return;
  try {
    var fresh = await /** @type {Promise<LightboxPhoto>} */ (safeFetch('/api/photos/' + pid, {}, { toast: false }));
    // Guard against a stale fetch clobbering the panel after navigation.
    if (!fresh || vireoLightboxSession.requestedPhotoId() !== pid) return;
    _lbPhotoDataByPhoto[String(pid)] = fresh;
    _lbRenderLifeListPanel(pid);
  } catch (e) { /* leave the last-rendered panel in place if the refresh fails */ }
});
