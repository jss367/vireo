// Species actions: confirming a bucket's photos, the species modal, and
// adding, removing and reordering highlights.
// ES module.

import { safeFetch, showToast, VireoTextSearch } from './shared.js';
import { updateHighlightsLightboxControls } from './lightbox.js';
import { loadHighlights } from './loading.js';
import { otherSections } from './ordering.js';
import { loadMoreSection } from './render.js';
import { addedHighlightToast, bestPhotoLabel, formatPercent, highlightsScopeParams, selectedScope, selectedScopeName, topHighlightToast } from './scope.js';
import { state } from './state.js';

var INCOMPLETE_ROW_MESSAGE = 'Nothing was changed: this row\'s photos could not all be loaded '
  + 'for the current selection and filters. Try again.';

/** Tell the user a bulk action stopped before changing anything. @returns {null} */
function cancelBulkAction() {
  showToast(INCOMPLETE_ROW_MESSAGE, 'error');
  return null;
}

/**
 * Resolve one displayed bucket before mutating its photos. A view change
 * cancels the action and discards its pending page; so does a page that
 * claims more photos without returning any. Either way the user is told.
 * ``species`` is null for a row under the species rows.
 * @param {HighlightsSection | null | undefined} target
 * @param {string | null} species
 * @returns {Promise<number[] | null>}
 */
export async function ensureFullBucketLoaded(target, species) {
  var data = state.currentData;
  var current = species === null
    ? otherSections(data).find(function(section) { return section === target; })
    : data?.buckets?.find(function(b) { return b.species === species; });
  if (!target || current !== target || state.loadedHighlightsScope !== highlightsScopeParams().toString()) {
    return cancelBulkAction();
  }
  while (target.has_more) {
    if (!await loadMoreSection(target, species === null)) return cancelBulkAction();
  }
  return target.photos.map(function(p) { return p.id; });
}

/** @param {HighlightsBucket} bucket */
export function bucketPhotoIds(bucket) {
  return ensureFullBucketLoaded(bucket, bucket.species);
}

export function unidPhotoIds() {
  return ensureFullBucketLoaded(state.currentData?.unidentified, null);
}

/**
 * The species the photo is tagged with besides the one this entry's bucket
 * shows. @param {HighlightsPhoto | null | undefined} photo @returns {string[]}
 */
export function otherTaggedSpecies(photo) {
  if (!photo) return [];
  var bucket = photo.bucket_species || null;
  return (photo.confirmed_species_list || []).filter(function(name) { return name !== bucket; });
}

/** @param {HighlightsPhoto | null | undefined} photo */
export function photoCurrentLabel(photo) {
  if (!photo) return '';
  var others = otherTaggedSpecies(photo);
  var also = others.length ? ' · also tagged ' + others.join(', ') : '';
  if (photo.has_accepted_species && photo.species) {
    return 'Keyword confirmed: ' + photo.species + also;
  }
  if (photo.predicted_species) {
    var conf = photo.predicted_confidence != null
      ? ' (' + formatPercent(photo.predicted_confidence) + ' relative score)'
      : '';
    return 'Predicted: ' + photo.predicted_species + conf + also;
  }
  return 'Unidentified' + also;
}

/** @param {HighlightsPhoto | null | undefined} photo @returns {string} */
export function photoSpeciesName(photo) {
  if (!photo) return '';
  if (photo.has_accepted_species && photo.species) return photo.species;
  if (photo.predicted_species) return photo.predicted_species;
  return '';
}

/**
 * Confirm ``species`` (the bucket the user confirmed from) on each photo, so
 * a photo already tagged with another species gains this one too.
 * @param {number[]} photoIds @param {string} species @param {HTMLButtonElement | null | undefined} button
 */
export async function confirmPhotoIds(photoIds, species, button) {
  if (!photoIds.length || !species) return;
  if (button) button.disabled = true;
  try {
    await safeFetch('/api/highlights/confirm', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ photo_ids: photoIds, species: species }),
    });
    await loadHighlights();
    if (typeof showToast === 'function') showToast('Species keyword confirmed', 'success');
  } finally {
    if (button) button.disabled = false;
  }
}

/**
 * Set ``species`` on every photo of a row Vireo could not name, as one Undo
 * step. The server keeps a guess that names ``species`` and turns down the
 * photo's top guess otherwise.
 * @param {number[]} photoIds @param {string} species
 */
export async function labelPhotoIds(photoIds, species) {
  if (!photoIds.length || !species) return;
  /** @type {{species?: string} | null} */
  var resp = await safeFetch('/api/highlights/relabel', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ photo_ids: photoIds, species: species }),
  });
  await loadHighlights();
  showToast('Labeled ' + photoIds.length + (photoIds.length === 1 ? ' photo ' : ' photos ')
    + ((resp && resp.species) || species) + '. Undo takes it back in one step.', 'success');
}

export async function loadSpeciesSuggestions() {
  if (state.speciesSuggestionsLoaded) return;
  state.speciesSuggestionsLoaded = true;
  try {
    /** @type {{name?: string, type?: string, taxon_name?: string, taxon_common_name?: string}[] | null} */
    var keywords = await safeFetch('/api/keywords/all', {}, { toast: false });
    const input = /** @type {HTMLInputElement} */ (document.getElementById('speciesModalInput'));
    const offerSpecies = VireoTextSearch.bindSpeciesSuggestions(input, false);
    offerSpecies((keywords || []).filter(k => k.type === 'taxonomy' || k.taxon_name || k.taxon_common_name)
      .map(k => k.name || '').filter(Boolean));
  } catch (e) {
    state.speciesSuggestionsLoaded = false;
    // Free typing still works if suggestions cannot be loaded.
  }
}

/**
 * ``fromSpecies`` is the bucket being changed: only that species is replaced
 * on a photo that carries others. Null sets the photos' species outright.
 * @param {string} title @param {string} summary @param {number[]} photoIds @param {string} initialSpecies
 * @param {string | null} fromSpecies
 */
export function showSpeciesModal(title, summary, photoIds, initialSpecies, fromSpecies) {
  state.speciesModalPhotoIds = photoIds.slice();
  state.speciesModalFromSpecies = fromSpecies || null;
  /** @type {HTMLElement} */ (document.getElementById('speciesModalTitle')).textContent = title;
  /** @type {HTMLElement} */ (document.getElementById('speciesModalSummary')).textContent = summary;
  var input = /** @type {HTMLInputElement} */ (document.getElementById('speciesModalInput'));
  input.value = initialSpecies || '';
  /** @type {HTMLElement} */ (document.getElementById('speciesModal')).classList.add('open');
  loadSpeciesSuggestions();
  setTimeout(function() { input.focus(); input.select(); }, 0);
}

export function closeSpeciesModal() {
  /** @type {HTMLElement} */ (document.getElementById('speciesModal')).classList.remove('open');
  state.speciesModalPhotoIds = [];
  state.speciesModalFromSpecies = null;
}

export async function submitSpeciesModal() {
  var input = /** @type {HTMLInputElement} */ (document.getElementById('speciesModalInput'));
  var species = input.value.trim();
  if (!species || !state.speciesModalPhotoIds.length) return;
  var submit = /** @type {HTMLButtonElement} */ (document.getElementById('speciesModalSubmit'));
  submit.disabled = true;
  // Capture before closeSpeciesModal() resets it: when the lightbox was
  // opened from the bucket being replaced, retarget its active bucket to
  // the relabel destination so findHighlightPhotoWithContainer prefers that
  // bucket on the next updateHighlightsLightboxControls — otherwise the
  // bucket entry is gone after the reload and the controls fall back to the
  // first remaining entry, which for a multi-species photo may be a species
  // the user didn't choose.
  var replacedBucket = state.speciesModalFromSpecies;
  try {
    /** @type {{species?: string} | null} */
    var resp = await safeFetch('/api/highlights/relabel', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(Object.assign(
        { photo_ids: state.speciesModalPhotoIds, species: species },
        state.speciesModalFromSpecies ? { from_species: state.speciesModalFromSpecies } : {}
      )),
    });
    closeSpeciesModal();
    if (resp && typeof resp.species === 'string'
        && replacedBucket != null
        && state.activeLightboxSpecies === replacedBucket) {
      state.activeLightboxSpecies = resp.species;
    }
    await loadHighlights();
    updateHighlightsLightboxControls(state.activeLightboxPhotoId);
    if (typeof showToast === 'function') showToast('Species updated', 'success');
  } finally {
    submit.disabled = false;
  }
}

// A highlight write claims what the page shows: with one folder or collection
// selected it covers the highlights there only, so it does not reorder
// another trip's highlights the user never saw beside this one. With the
// whole workspace shown it covers all of them.
/** @template {{species: string, photo_id: number}} T @param {T} body */
function withSelectedScope(body) {
  return Object.assign(body, selectedScope());
}

// The rows on screen are for another scope or filter than the controls now
// show (a reload is in flight), so a write would claim a set of highlights
// the user is not looking at.
function loadedRowsAreStale() {
  return state.loadedHighlightsScope !== highlightsScopeParams().toString();
}

/** @param {string | null | undefined} species @param {number} photoId @param {HTMLButtonElement | null | undefined} button */
export async function makeTopHighlight(species, photoId, button) {
  if (!species || !photoId) return;
  if (button) button.disabled = true;
  try {
    if (loadedRowsAreStale()) return;
    const label = bestPhotoLabel();
    /** @type {{over?: number[]}} */
    var result = await safeFetch('/api/photo-preferences', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(withSelectedScope(
        { purpose: 'species_representative', species: species, photo_id: photoId }
      )),
    });
    await loadHighlights();
    updateHighlightsLightboxControls(state.activeLightboxPhotoId);
    if (typeof showToast === 'function') {
      showToast(topHighlightToast(result && result.over ? result.over.length : 0, label), 'success');
    }
  } finally {
    if (button) button.disabled = false;
  }
}

/** @param {string} species @param {number} photoId @param {HTMLButtonElement | null | undefined} button */
export async function addSpeciesHighlight(species, photoId, button) {
  if (!species || !photoId) return;
  if (button) button.disabled = true;
  try {
    if (loadedRowsAreStale()) return;
    /** @type {{added?: boolean, after?: number[]}} */
    var result = await safeFetch('/api/species-highlights', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(withSelectedScope({ species: species, photo_id: photoId })),
    });
    await loadHighlights();
    updateHighlightsLightboxControls(state.activeLightboxPhotoId);
    if (typeof showToast === 'function') {
      showToast(addedHighlightToast(result, selectedScopeName()), 'success');
    }
  } finally {
    if (button) button.disabled = false;
  }
}

/** @param {string} species @param {number} photoId @param {HTMLButtonElement | null | undefined} button */
export async function removeSpeciesHighlight(species, photoId, button) {
  if (!species || !photoId) return;
  if (button) button.disabled = true;
  try {
    await safeFetch('/api/species-highlights', {
      method: 'DELETE',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ species: species, photo_id: photoId }),
    });
    await loadHighlights();
    updateHighlightsLightboxControls(state.activeLightboxPhotoId);
    if (typeof showToast === 'function') showToast('Removed from Highlights', 'success');
  } finally {
    if (button) button.disabled = false;
  }
}

// The highlight shown directly above (or below) a photo in its species row.
// The server records the move against that photo, so the row changes by the
// one step the user saw. Null at the top of the row, where "up" instead
// settles a tie in the photo's favor, and when the row is not loaded.
/** @param {string} species @param {number} photoId @param {string} direction */
function highlightNeighborId(species, photoId, direction) {
  var buckets = (state.currentData && state.currentData.buckets) || [];
  var bucket = buckets.find(function(b) { return b.species === species; });
  if (!bucket) return null;
  var highlighted = (bucket.photos || []).filter(function(p) { return p.is_highlighted; });
  var idx = highlighted.findIndex(function(p) { return p.id === photoId; });
  if (idx < 0) return null;
  var neighbor = highlighted[direction === 'up' ? idx - 1 : idx + 1];
  return neighbor ? neighbor.id : null;
}

/** @param {string} species @param {number} photoId @param {string} direction @param {HTMLButtonElement | null | undefined} button */
export async function moveSpeciesHighlight(species, photoId, direction, button) {
  if (!species || !photoId || !direction) return;
  if (button) button.disabled = true;
  try {
    if (loadedRowsAreStale()) return;
    /** @type {{species: string, photo_id: number, direction: string, neighbor_id?: number}} */
    var body = { species: species, photo_id: photoId, direction: direction };
    var neighborId = highlightNeighborId(species, photoId, direction);
    if (neighborId != null) body.neighbor_id = neighborId;
    await safeFetch('/api/species-highlights/order', {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(withSelectedScope(body)),
    });
    await loadHighlights();
    updateHighlightsLightboxControls(state.activeLightboxPhotoId);
  } finally {
    if (button) button.disabled = false;
  }
}
