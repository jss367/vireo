// Cull's scope filters, favorites, comparison and rejected-photos dialog,
// and the recompute request. Decisions are pinned by actions.js and saved
// through its undoable Apply.

import {
  cullOperationPending, pipelineBody, rebuildCullDataFromPipeline, runCulling, setPipelineResults,
  showCullStatus, updateCullApplyButton,
} from './analysis.js';
import { setCullAction } from './actions.js';
import { cullCount, speciesListForEncounter, speciesListForPhoto, unappliedPinCount } from './decisions.js';
import { cullCandidateVisible, cullGroupsForSpecies } from './focus.js';
import { openCullInspection } from './inspection.js';
import { cullCardKeeper, cullDetailLine, cullQualityOrder, cullSourcePhoto, isCullKeeper, loadCullOrphans } from './keepers.js';
import { renderCulling } from './render.js';
import { getGroupingConfig, getScoringConfig } from './settings.js';
import {
  createBrowseCompare, escapeAttr, escapeHtml, historyBusy, openLightbox, safeFetch, showDeleteDialog,
  showToast, thumbnailUrl, VireoTextSearch,
} from './shared.js';
import { state } from './state.js';

export function hasCullFilters() {
  return state.cullSelectedSpecies.size > 0 || !!/** @type {HTMLInputElement} */ (document.getElementById('cullDateFrom')).value ||
    !!/** @type {HTMLInputElement} */ (document.getElementById('cullDateTo')).value;
}

/** @param {CullSourcePhoto} photo @param {Partial<CullEncounter>} encounter
 * @param {Record<number, CullSourcePhoto>} photoMap @param {CullIdentityIndex} index
 * @param {Map<string, string>} displayNames @returns {string[]} */
export function cullPhotoSpecies(photo, encounter, photoMap, index, displayNames) {
  var entries = speciesListForPhoto(photo, index);
  if (!entries.length) entries = speciesListForEncounter(encounter, photoMap, index);
  var keys = new Set();
  entries.forEach(function(entry) {
    if (!displayNames.has(entry.key)) displayNames.set(entry.key, entry.name);
    keys.add(entry.key);
  });
  return Array.from(keys);
}

/** @param {CullSourcePhoto} photo */
export function cullPhotoDay(photo) {
  // EXIF dates are camera-local dates; UTC conversion would move photos
  // around midnight into a different day. Missing dates never pass a range.
  return /^\d{4}-\d{2}-\d{2}/.test(photo.timestamp || '') ? (photo.timestamp || '').substring(0, 10) : '';
}

/** A photo matches when any of its species is selected. @param {CullSourcePhoto} photo @param {string[]} species */
export function cullPhotoMatches(photo, species) {
  if (state.cullSelectedSpecies.size && !species.some(function(key) { return state.cullSelectedSpecies.has(key); })) return false;
  return cullPhotoMatchesDate(photo);
}

/** @param {CullSourcePhoto} photo */
function cullPhotoMatchesDate(photo) {
  var from = /** @type {HTMLInputElement} */ (document.getElementById('cullDateFrom')).value;
  var to = /** @type {HTMLInputElement} */ (document.getElementById('cullDateTo')).value;
  var day = cullPhotoDay(photo);
  if ((from || to) && !day) return false;
  return (!from || day >= from) && (!to || day <= to);
}

/** @param {Map<string, string>} [displayNames] */
function cullSourcePhotos(displayNames = new Map(state.cullSelectedSpecies)) {
  const results = state.cullSourceResults;
  if (!results) return [];
  /** @type {Record<number, CullSourcePhoto>} */
  var map = {};
  (results.photos || []).forEach(function(p) { map[p.id] = p; });
  var seen = new Set();
  /** @type {{photo: CullSourcePhoto, species: string[]}[]} */
  var photos = [];
  (results.encounters || []).forEach(function(enc) {
    (enc.photo_ids || []).forEach(function(id) {
      var photo = map[id];
      if (!photo || seen.has(id)) return;
      seen.add(id);
      photos.push({photo: photo, species: cullPhotoSpecies(photo, enc, map, results.species_identities || {}, displayNames)});
    });
  });
  return photos;
}

export function cullScopePhotoIds() {
  return cullSourcePhotos().filter(function(entry) {
    return cullPhotoMatches(entry.photo, entry.species);
  }).map(function(entry) { return entry.photo.id; });
}

/** Qualify homonyms after collecting every key, including those outside the date filter.
 * @param {Map<string, string>} names */
export function qualifyCullSpeciesNames(names) {
  var seen = new Set();
  var shared = new Set();
  names.forEach(function(name) {
    var folded = name.toLowerCase();
    if (seen.has(folded)) shared.add(folded);
    seen.add(folded);
  });
  names.forEach(function(name, key) {
    if (shared.has(name.toLowerCase())) {
      names.set(key, name + ' (' + key.replace(':', ' ') + ')');
    } else if (state.cullSelectedSpecies.has(key)) {
      names.set(key, state.cullSelectedSpecies.get(key) || name);
    }
  });
}

export function renderCullSpeciesOptions() {
  /** @type {Record<string, number>} */
  var counts = Object.create(null);
  var displayNames = new Map();
  cullSourcePhotos(displayNames).forEach(function(entry) {
    // A photo of two species counts toward each one's chip.
    if (!cullPhotoMatchesDate(entry.photo)) return;
    entry.species.forEach(function(key) { counts[key] = (counts[key] || 0) + 1; });
  });
  state.cullSelectedSpecies.forEach(function(name, key) {
    if (!counts[key]) counts[key] = 0;
    if (!displayNames.has(key)) displayNames.set(key, name);
  });
  qualifyCullSpeciesNames(displayNames);
  state.cullSelectedSpecies.forEach(function(name, key) { state.cullSelectedSpecies.set(key, displayNames.get(key) || name); });
  var search = /** @type {HTMLInputElement} */ (document.getElementById('cullSpeciesSearch')).value;
  var list = /** @type {HTMLElement} */ (document.getElementById('cullSpeciesOptions'));
  list.replaceChildren();
  var sort = /** @type {HTMLSelectElement} */ (document.getElementById('cullSpeciesSort')).value;
  Object.entries(counts).sort(function(a, b) {
    if (sort !== 'name' && a[1] !== b[1]) return sort === 'fewest' ? a[1] - b[1] : b[1] - a[1];
    return (displayNames.get(a[0]) || a[0]).localeCompare(displayNames.get(b[0]) || b[0]);
  }).forEach(function(entry) {
    var key = entry[0];
    var name = displayNames.get(key) || key;
    if (search && !VireoTextSearch.matchesFields(name, search)) return;
    var label = document.createElement('label');
    var checkbox = document.createElement('input');
    checkbox.type = 'checkbox';
    checkbox.checked = state.cullSelectedSpecies.has(key);
    checkbox.addEventListener('change', function() {
      if (checkbox.checked) state.cullSelectedSpecies.set(key, name);
      else state.cullSelectedSpecies.delete(key);
      onCullScopeChange();
    });
    label.append(checkbox, document.createTextNode(name + ' (' + entry[1] + ')'));
    list.appendChild(label);
  });
  if (!list.childNodes.length) list.textContent = state.cullSourceResults ? 'No matching species.' : 'Analyze photos to load species.';
  /** @type {HTMLElement} */ (document.getElementById('cullSpeciesSummary')).textContent = state.cullSelectedSpecies.size
    ? Array.from(state.cullSelectedSpecies.values()).join(', ') : 'All species';
}

/** Use only the photos in the analysis, preserving camera-local days. */
export function renderCullScope() {
  const groups = state.cullData?.species_groups || [];
  const single = groups.length === 1 ? groups[0] : null;
  const title = /** @type {HTMLElement} */ (document.getElementById('cullTitle'));
  title.textContent = single ? single.species : 'Cull';
  const parts = [];
  if (groups.length > 1) parts.push(groups.length + ' species');
  const days = new Set(groups.flatMap(sg => cullGroupsForSpecies(sg).flatMap(g => g.photos.map(p => p.day))));
  const dates = [...days].filter(Boolean).sort();
  const first = dates[0];
  const last = dates[dates.length - 1];
  if (first && last) {
    const format = new Intl.DateTimeFormat('en-US', {month: 'long', day: 'numeric', year: 'numeric', timeZone: 'UTC'});
    const start = new Date(first + 'T00:00:00Z');
    const end = new Date(last + 'T00:00:00Z');
    if (Number.isFinite(+start) && Number.isFinite(+end)) {
      parts.push(first === last ? format.format(start) : format.format(start) + ' – ' + format.format(end));
    }
  }
  if (days.has('')) parts.push(dates.length ? 'Some dates unknown' : 'Date unknown');
  parts.push(cullCount(state.cullData?.total_photos || 0, 'photo'));
  /** @type {HTMLElement} */ (document.getElementById('cullScope')).textContent = parts.join(' · ');
  /** @type {HTMLElement} */ (document.getElementById('cullFiltersBtn')).textContent = hasCullFilters() ? 'Filters on' : 'Filters';
}

export function clearCullSpecies() {
  state.cullSelectedSpecies.clear();
  onCullScopeChange();
}

export function clearCullFilters() {
  state.cullSelectedSpecies.clear();
  /** @type {HTMLInputElement} */ (document.getElementById('cullDateFrom')).value = '';
  /** @type {HTMLInputElement} */ (document.getElementById('cullDateTo')).value = '';
  onCullScopeChange();
}

export function onCullScopeChange() {
  // Invalidate an older request before any new request starts, including an
  // empty scope (which needs no server request at all).
  ++state.cullAnalysisSeq;
  if (state.reflowTimer) clearTimeout(state.reflowTimer); state.reflowTimer = null;
  if (state.regroupTimer) clearTimeout(state.regroupTimer); state.regroupTimer = null;
  if (state.browseCompare) state.browseCompare.close();
  closeCullRejected();
  state.expandedSpecies = {};
  state.cullView = 'all';
  renderCullSpeciesOptions();
  state.pipelineResults = state.cullSourceResults;
  rebuildCullDataFromPipeline();
  var from = /** @type {HTMLInputElement} */ (document.getElementById('cullDateFrom')).value;
  var to = /** @type {HTMLInputElement} */ (document.getElementById('cullDateTo')).value;
  if (from && to && from > to) {
    state.cullScopeFailed = true;
    showCullStatus('Choose an end date on or after the start date.', 'invalid');
    updateCullApplyButton();
    return;
  }
  state.cullScopeFailed = false;
  if (state.cullSourceCollectionId !== state.selectedCollectionId || (state.cullSourceResults && cullScopePhotoIds().length)) { state.cullScopeFailed = true; runCulling(); }
  else {
    showCullStatus(state.cullSourceResults ? 'No matching photos' : '', 'idle');
    updateCullApplyButton();
  }
}

/** @param {CullEncounter} enc @param {number} id @param {number} encounterIndex */
export function cullBurstId(enc, id, encounterIndex) {
  var burst = (enc.bursts || []).findIndex(function(b) { return (Array.isArray(b) ? b : b.photo_ids).indexOf(id) !== -1; });
  return encounterIndex + ':' + burst;
}

/** @param {CullSpeciesGroup} sg */
export function assignCullFavorites(sg) {
  /** @type {Record<string, CullDisplayPhoto[]>} */
  var days = Object.create(null);
  sg.scene_groups.forEach(function(group, gi) {
    group.photos.forEach(function(photo) {
      photo.group_index = gi;
      photo.favorite = photo.action === 'keep' && photo.decision_source !== 'auto';
      (days[photo.day] || (days[photo.day] = [])).push(photo);
    });
  });
  Object.keys(days).forEach(function(day) {
    var dayPhotos = days[day] || [];
    // A day spans encounters, so the cross-encounter quality orders the
    // candidates when they have it; the encounter rank is the fallback.
    var candidates = dayPhotos.filter(function(p) {
      return p.decision_source === 'auto' && (p.suggested_action === 'keep' || p.ranked_candidate);
    }).sort(cullQualityOrder);
    // Give different encounters, then different bursts, a chance before
    // filling the shortlist with neighboring frames of the same moment.
    var encounters = new Set();
    var bursts = new Set();
    const existing = dayPhotos.filter(function(p) { return p.favorite; });
    existing.forEach(function(p) {
      encounters.add(p.group_index); bursts.add(p.burst_id);
    });
    /** @type {CullDisplayPhoto[]} */
    var chosen = [];
    for (var pass = 0; pass < 3 && chosen.length < 3; pass++) {
      candidates.forEach(function(p) {
        if (chosen.length >= 3 || chosen.indexOf(p) !== -1) return;
        // Fill gaps in the day's shortlist. A relative ranking is useful for
        // comparison, but never supplies the authority of a validated KEEP.
        if (p.ranked_candidate && existing.length + chosen.length >= 3) return;
        if (pass === 0 && encounters.has(p.group_index)) return;
        if (pass === 1 && bursts.has(p.burst_id)) return;
        if (p.ranked_candidate) {
          p.decision_source = 'suggestion';
          p.suggestion_reason = 'Shortlisted by quality and variety.';
          p.suggested_action = 'keep';
        }
        p.favorite = true;
        p.action = 'keep';
        chosen.push(p);
        encounters.add(p.group_index); bursts.add(p.burst_id);
      });
    }
  });
  countCullSpeciesActions(sg);
}

/** @param {CullSpeciesGroup} sg */
function countCullSpeciesActions(sg) {
  sg.keepers = 0; sg.reviews = 0;
  sg.scene_groups.forEach(function(group) {
    group.photos.forEach(function(p) {
      if (p.action === 'keep') sg.keepers++;
      else if (p.action === 'review') sg.reviews++;
    });
  });
}

/**
 * One flag covers every species in the photo. Share the suggestion and
 * its source so accepting it under either species has the same effect.
 *
 * @param {CullSpeciesGroup[]} speciesGroups
 */
export function shareCullSuggestedFavorites(speciesGroups) {
  /** @type {Record<number, {species: string, photo: CullDisplayPhoto}>} */
  var suggestedFor = Object.create(null);
  speciesGroups.forEach(function(sg) {
    sg.scene_groups.forEach(function(group) {
      group.photos.forEach(function(p) {
        if (p.favorite && (p.decision_source === 'auto' || p.decision_source === 'suggestion') && !(p.photo_id in suggestedFor)) {
          suggestedFor[p.photo_id] = {species: sg.species, photo: p};
        }
      });
    });
  });
  speciesGroups.forEach(function(sg) {
    sg.scene_groups.forEach(function(group) {
      group.photos.forEach(function(p) {
        var origin = suggestedFor[p.photo_id];
        if (origin === undefined || p.decision_source !== 'auto') return;
        if (!p.favorite) {
          p.favorite = true;
          p.action = p.suggested_action = 'keep';
          p.decision_source = origin.photo.decision_source;
          p.suggestion_reason = origin.photo.suggestion_reason;
        }
        p.suggested_for = origin.species;
      });
    });
    countCullSpeciesActions(sg);
  });
}

/** @param {CullSpeciesGroup} sg */
export function cullFavoritesForSpecies(sg) {
  return cullGroupsForSpecies(sg).flatMap(function(g) { return g.photos; }).filter(function(p) { return p.favorite; });
}

/** @param {CullSpeciesGroup} sg @param {number} si */
export function cullFavoritesHtml(sg, si) {
  var favorites = cullFavoritesForSpecies(sg);
  var ref = state.cullFavoriteReferences[sg.species_key];
  if (!favorites.some(function(p) { return p.photo_id === ref; })) {
    var pick = favorites.find(function(p) { return p.decision_source !== 'auto' && isCullKeeper(p); }) ||
      favorites.slice().sort(cullQualityOrder)[0];
    state.cullFavoriteReferences[sg.species_key] = pick ? pick.photo_id : null;
  }
  if (state.cullView === 'suggested' || state.cullView === 'review') {
    const current = favorites.find(p => p.photo_id === state.cullFavoriteReferences[sg.species_key]);
    if (!current) return '<p class="cull-hint">Open a photo to inspect it, or add a favorite to compare side by side.</p>';
    return '<div class="cull-reference"><img src="' + escapeAttr(thumbnailUrl(current)) + '" alt="">' +
      '<span>Compare with <strong>' + escapeHtml(current.filename) + '</strong></span>' +
      '<span class="cull-hint">Select a photo below to compare. You can switch keepers in the comparison.</span></div>';
  }
  if (!favorites.length) {
    return '<div class="cull-favorites cull-favorites-empty"><h2>No favorites yet</h2>' +
      '<p class="cull-hint">Add a favorite below to compare photos side by side.</p></div>';
  }
  const recommended = favorites.every(isSuggested);
  var html = '<div class="cull-favorites"><div class="cull-favorites-top"><h2>' +
    (recommended ? 'Recommended keepers' : 'Keepers') + ' <span>' + favorites.length +
    '</span></h2><p class="cull-hint">Select a keeper to use as your comparison reference.</p></div>';
  /** @type {Record<string, CullDisplayPhoto[]>} */
  var days = Object.create(null);
  favorites.forEach(function(p) { (days[p.day] || (days[p.day] = [])).push(p); });
  const sortedDays = Object.keys(days).sort();
  sortedDays.forEach(function(day) {
    html += '<div class="cull-favorite-day">';
    if (sortedDays.length > 1) html += '<div class="cull-day-label">' + escapeHtml(day || 'Date unknown') + '</div>';
    html += '<div class="pose-strip">';
    (days[day] || []).sort(function(a, b) {
      return Number(isCullKeeper(b)) - Number(isCullKeeper(a)) || cullQualityOrder(a, b);
    }).forEach(function(p) {
      html += cullCardHtml(p, si, /** @type {number} */ (p.group_index), true);
    });
    html += '</div></div>';
  });
  return html + '</div>';
}

/** Keep the full evidence and attribution available without repeating the scorer on every tile.
 * @param {CullDisplayPhoto} photo */
function cardEvidence(photo) {
  const scores = cullDetailLine(photo.photo_id);
  const reason = photo.decision_source === 'suggestion' ? photo.suggestion_reason : '';
  if (!reason && !scores) return '';
  const note = reason && cullSourcePhoto(photo.photo_id)?.flag_suggestion?.reason;
  const preview = note ? note.split(/(?<=[.!?])\s/)[0] : reason?.split(/ \(\d/)[0];
  const summary = preview ? '<span>' + escapeHtml(preview) + '</span>' : 'Scores';
  return '<details class="cull-detail"><summary>' + summary + '</summary>' +
    (reason ? '<p class="cull-reason">' + escapeHtml(reason) + '</p>' : '') +
    (scores ? '<p title="' + escapeAttr(scores.title) + '">' + escapeHtml(scores.text) + '</p>' : '') +
    '</details>';
}

/**
 * One photo card. Its buttons name their action in `data-cull-action`, and
 * the card carries the species and scene group they act on; events.js
 * handles the clicks.
 *
 * @param {CullDisplayPhoto} photo @param {number} si @param {number} pi @param {boolean} favorite
 */
export function cullCardHtml(photo, si, pi, favorite) {
  var sg = state.cullData && state.cullData.species_groups[si];
  if (!sg) return '';
  var id = photo.photo_id;
  var reference = favorite && state.cullFavoriteReferences[sg.species_key] === id;
  var cardClass = 'cull-card ' + photo.action + (favorite ? ' cull-favorite-card' : '') + (reference ? ' reference' : '');
  var icon = photo.action === 'keep' ? '&#10003;' : photo.action === 'reject' ? '&#10005;' : '?';
  var badge = '<button class="cull-card-action ' + photo.action + '-badge" aria-label="Change decision" title="Cycle favorite, undecided, rejected" data-cull-action="cycle">' + icon + '</button>';
  var source = '';
  if (photo.decision_source === 'manual') {
    source = '<button class="cull-card-source manual" title="Your decision is preserved when suggestions change. Click to release it." data-cull-action="release">Pinned</button>';
  } else if (photo.decision_source === 'confirmed') {
    source = '<span class="cull-card-source confirmed" title="Saved photo flag">Saved</span>';
  }
  var thumb = thumbnailUrl(photo);
  const proposed = photo.decision_source === 'suggestion';
  if (proposed) cardClass += ' proposed';
  var status = 'Undecided';
  if (favorite) {
    status = proposed ? 'Suggested keeper' : photo.decision_source === 'auto' ? 'Suggested · ready to save' : 'Picked by you';
  } else if (photo.action === 'reject') {
    status = proposed ? 'Suggested reject' : 'Rejected';
  }
  if (favorite && photo.suggested_for && photo.suggested_for !== sg.species) status += ' for ' + escapeHtml(photo.suggested_for);
  // The same photo is listed under each species it shows; one decision covers all.
  var also = (photo.also_species || []).length
    ? '<div class="cull-also-species" title="This photo shows more than one species. Its decision is the same under each.">Also under ' + escapeHtml((photo.also_species || []).join(', ')) + '</div>' : '';
  var click = favorite ? 'select-reference' : 'compare';
  const photoAction = favorite ? 'Select reference: ' : sg.keepers ? 'Compare: ' : 'Open photo: ';
  var keeper = '';
  if (!proposed && photo.action === 'reject') {
    var group = (sg.scene_groups || sg.pose_groups || [])[pi];
    var chosen = group ? cullCardKeeper(photo, group, sg) : null;
    keeper = chosen
      ? '<div class="cull-keeper" title="' + escapeAttr(chosen.text) + '">' +
        (chosen.photo_id != null ? '<img src="/thumbnails/' + chosen.photo_id + '.jpg" alt="" loading="lazy">' : '') +
        '<span>' + (chosen.saved ? '' : 'Will be ') + 'rejected instead of ' + escapeHtml(chosen.name) + '</span></div>'
      : '<div class="cull-keeper none">Nothing kept to compare against</div>';
  }
  var html = '<div class="' + cardClass + '" data-photo-id="' + id + '" data-filename="' + escapeAttr(photo.filename) +
    '" data-cull-species="' + si + '" data-cull-group="' + pi + '">' +
    '<div class="cull-card-image">' + source + (reference ? '<span class="reference-label">Reference</span>' : '') +
    '<button class="cull-image-button" data-cull-action="' + click + '" aria-label="' + escapeAttr(photoAction + photo.filename) + '">' +
    '<img src="' + escapeAttr(thumb) + '" alt="' + escapeAttr(photo.filename) + '" loading="lazy"></button>' +
    '<div class="cull-tools-row"><button data-cull-action="view">View</button>' +
    '<button data-cull-action="inspect">Inspect burst</button></div></div>' +
    '<div class="cull-card-info"><div class="cull-card-caption">' + badge + '<span class="cull-quality">' + status + '</span>' +
    '<div class="cull-filename" title="' + escapeAttr(photo.filename) + '">' + escapeHtml(photo.filename) + '</div></div>' +
    also + keeper + cardEvidence(photo) + '<div class="cull-card-controls">';
  if (proposed) html += '<button class="accept-suggestion" data-cull-action="set" data-cull-decision="' +
    photo.action + '" aria-label="' + (favorite ? 'Accept pick' : 'Accept reject') + '">Accept</button>';
  if (!favorite) html += '<button data-cull-action="set" data-cull-decision="keep" aria-label="Add favorite">Keep</button>';
  else html += '<button data-cull-action="set" data-cull-decision="review">Undecided</button>';
  html += photo.action === 'reject' ? '<button data-cull-action="set" data-cull-decision="review">Undecided</button>'
    : '<button data-cull-action="set" data-cull-decision="reject">Reject</button>';
  return html + '</div></div></div>';
}

/** @param {number} si @param {number} id */
export function selectCullReference(si, id) {
  var sg = state.cullData && state.cullData.species_groups[si];
  if (!sg) return;
  state.cullFavoriteReferences[sg.species_key] = id;
  renderCulling();
}

/** @param {number} si @param {number} id @param {boolean} [acceptedOnly] */
export function openCullComparison(si, id, acceptedOnly = false) {
  var sg = state.cullData && state.cullData.species_groups[si];
  if (!sg) return;
  var refs = cullFavoritesForSpecies(sg);
  if (!refs.length) {
    const photos = cullGroupsForSpecies(sg).flatMap(g => g.photos).filter(acceptedOnly ? isDecidedReject : cullCandidateVisible);
    const current = photos.find(p => p.photo_id === id);
    if (current) openLightbox(id, current.filename, photos.map(p => ({id: p.photo_id, filename: p.filename})));
    return;
  }
  state.cullCompareState = {species: sg.species_key, photoId: id, acceptedOnly, ready: null};
  renderCullComparison();
}

function cullComparePhotos() {
  const shown = state.cullCompareState;
  if (!shown || !state.cullData) return [];
  var sg = state.cullData.species_groups.find(function(g) { return g.species_key === shown.species; });
  return sg ? cullGroupsForSpecies(sg).flatMap(function(g) { return g.photos; }).filter(shown.acceptedOnly ? isDecidedReject : cullCandidateVisible) : [];
}

/** The shared viewer sets the image URLs before the browser replaces the old pixels.
 * Hide only the changing pane so the same keeper stays visible between decisions.
 * @param {string} side @param {number} id
 */
function prepareCullPane(side, id) {
  const image = /** @type {HTMLImageElement} */ (document.getElementById('browseCompareImg' + side));
  const status = /** @type {HTMLElement} */ (document.getElementById('cullCompareStatus' + side));
  const badge = /** @type {HTMLElement} */ (document.getElementById('cullCompareBadge' + side));
  if (image.dataset.photoId !== String(id) || image.hidden || !image.naturalWidth) {
    image.hidden = true;
    badge.hidden = true;
    status.textContent = 'Loading photo…';
  }
  /** @param {() => boolean} current */
  return async function reveal(current) {
    let decoded;
    let source;
    do {
      source = image.src;
      decoded = await image.decode().then(() => true, () => false);
      if (!current() || image.dataset.photoId !== String(id)) return false;
      // At retained zoom the original can replace the preview during decode.
    } while (source !== image.src);
    if (!decoded) {
      image.hidden = true;
      badge.hidden = true;
      // WebKit can reuse a failed load when the same URL is assigned again.
      image.removeAttribute('src');
      status.textContent = 'Photo unavailable. ';
      const retry = document.createElement('button');
      retry.className = 'browse-compare-btn';
      retry.textContent = 'Try again';
      retry.addEventListener('click', event => {
        event.stopPropagation();
        // Force the viewer to assign a source even if it had loaded an original.
        delete image.dataset.originalLoaded;
        renderCullComparison();
      });
      status.append(retry);
      return false;
    }
    status.replaceChildren();
    image.hidden = false;
    renderCullCompareBadges();
    return true;
  };
}

/** @param {boolean} ready */
function enableCullComparison(ready) {
  const stage = /** @type {HTMLElement} */ (document.querySelector('#browseCompareOverlay .browse-compare-stage'));
  if (ready) delete stage.dataset.photoMenu;
  else stage.dataset.photoMenu = 'off';
  stage.querySelectorAll('.cull-compare-actions button').forEach(button => {
    /** @type {HTMLButtonElement} */ (button).disabled = !ready;
  });
}

function visibleCullPair() {
  const shown = state.cullCompareState;
  const pair = shown?.ready;
  if (!shown || !pair || !state.browseCompare?.isOpen() || pair.photoId !== shown.photoId ||
      pair.reference !== state.cullFavoriteReferences[shown.species]) return null;
  return pair;
}

/** @param {CullDisplayPhoto} photo */
function isSuggested(photo) {
  return photo.decision_source === 'auto' || photo.decision_source === 'suggestion';
}

function addCullCompareBadges() {
  for (const pane of ['A', 'B']) {
    const image = /** @type {HTMLImageElement} */ (document.getElementById('browseCompareImg' + pane));
    const badge = document.createElement('span');
    badge.hidden = true;
    badge.className = 'cull-compare-badge';
    badge.id = 'cullCompareBadge' + pane;
    image.setAttribute('aria-describedby', badge.id);
    image.after(badge);
  }
}

// A menu action or Undo can change the decisions while the same pair stays
// open. Match the photos actually on screen without resetting linked zoom.
export function renderCullCompareBadges() {
  if (!state.browseCompare?.isOpen()) return;
  const species = state.cullData?.species_groups.find(sg => sg.species_key === state.cullCompareState?.species);
  const photos = cullGroupsForSpecies(species).flatMap(group => group.photos);
  for (const pane of ['A', 'B']) {
    const image = document.getElementById('browseCompareImg' + pane);
    const badge = document.getElementById('cullCompareBadge' + pane);
    if (!image || !badge) continue;
    const id = Number(image.dataset.photoId);
    const photo = image.hidden ? undefined : photos.find(p => p.photo_id === id);
    badge.hidden = !photo;
    if (!photo) continue;
    const suggested = photo.action !== 'review' && isSuggested(photo);
    badge.dataset.decision = suggested ? 'suggested' : photo.action;
    badge.textContent = suggested ? 'Suggested ' + photo.action
      : photo.action === 'review' ? 'Undecided' : photo.action.toUpperCase();
  }
}

export async function renderCullComparison() {
  var seq = ++state.cullComparisonSeq;
  const shown = state.cullCompareState;
  const compare = state.browseCompare;
  if (!shown || !compare) return;
  const sg = state.cullData && state.cullData.species_groups.find(function(g) { return shown && g.species_key === shown.species; });
  if (!sg) return compare.close();
  var favorites = cullFavoritesForSpecies(sg);
  var candidates = cullComparePhotos();
  var index = candidates.findIndex(function(p) { return p.photo_id === shown.photoId; });
  if (!favorites.length || index < 0) return compare.close();
  var favorite = favorites.find(function(p) { return p.photo_id === state.cullFavoriteReferences[sg.species_key]; }) || favorites[0];
  if (!favorite) return compare.close();
  var ref = favorite.photo_id;
  state.cullFavoriteReferences[sg.species_key] = ref;
  var select = /** @type {HTMLSelectElement} */ (document.getElementById('cullCompareReference'));
  select.replaceChildren();
  favorites.forEach(function(p) {
    var option = document.createElement('option');
    option.value = String(p.photo_id);
    option.textContent = (isSuggested(p) ? 'Suggested · ' : 'Your pick · ') + p.filename;
    option.selected = p.photo_id === ref;
    select.appendChild(option);
  });
  const photoId = shown.photoId;
  const current = () => seq === state.cullComparisonSeq && state.cullCompareState === shown && compare.isOpen();
  shown.ready = null;
  enableCullComparison(false);
  const left = prepareCullPane('A', ref);
  const right = prepareCullPane('B', photoId);
  await compare.controller.open([ref, photoId]);
  if (!current()) return;
  /** @type {HTMLElement} */ (document.getElementById('browseCompareCount')).textContent = (index + 1) + ' of ' + candidates.length + ' remaining';
  /** @type {HTMLButtonElement} */ (document.getElementById('browseComparePrev')).disabled = index <= 0;
  /** @type {HTMLButtonElement} */ (document.getElementById('browseCompareNext')).disabled = index >= candidates.length - 1;
  const decoded = await Promise.all([left(current), right(current)]);
  if (!current() || !decoded.every(Boolean)) return;
  // Allow a paint between revealing the pair and accepting another decision.
  await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
  if (!current()) return;
  shown.ready = {photoId, reference: ref};
  enableCullComparison(true);
}

/** @param {CullAction} action */
function decideCullComparison(action) {
  const shown = state.cullCompareState;
  const pair = visibleCullPair();
  if (!shown || !pair || !state.browseCompare || cullOperationPending()) return;
  var candidates = cullComparePhotos();
  var index = candidates.findIndex(function(p) { return p.photo_id === shown.photoId; });
  if (index < 0) return;
  const id = pair.photoId;
  if (action === 'reject') state.cullRejectKeepers[id] = pair.reference;
  setCullAction(id, action);
  candidates = cullComparePhotos();
  if (!candidates.length) return state.browseCompare.close();
  // Advance after each decision while preserving the reference photo.
  const staysInView = candidates[index]?.photo_id === id;
  var nextIndex = Math.min(index + Number(staysInView), candidates.length - 1);
  var nextPhoto = candidates[nextIndex];
  if (nextPhoto) shown.photoId = nextPhoto.photo_id;
  renderCullComparison();
}

/** @param {CullSourceResults | null} results */
export function syncCullSourceFlags(results) {
  if (!state.cullSourceResults || !results) return;
  /** @type {Record<number, CullSourcePhoto>} */
  var flags = {};
  (results.photos || []).forEach(function(p) { flags[p.id] = p; });
  (state.cullSourceResults.photos || []).forEach(function(p) {
    var saved = flags[p.id];
    if (saved) {
      p.flag = saved.flag;
      p.flag_suggestion = saved.flag_suggestion;
      p.flag_confirmation_status = saved.flag_confirmation_status || 'unverified';
      p.automatic_keep_eligible = saved.automatic_keep_eligible;
      if (saved.reject_keeper) p.reject_keeper = saved.reject_keeper;
      else delete p.reject_keeper;
    }
  });
}

/** @param {number[]} ids */
function removeCullPhotos(ids) {
  var removed = new Set(ids);
  [state.pipelineResults, state.cullSourceResults].forEach(function(results) {
    if (!results) return;
    results.photos = results.photos.filter(function(p) { return !removed.has(p.id); });
    /** @type {Record<number, CullSourcePhoto>} */
    var photoMap = {};
    results.photos.forEach(function(p) { photoMap[p.id] = p; });
    results.encounters.forEach(function(enc) {
      enc.photo_ids = enc.photo_ids.filter(function(id) { return !removed.has(id); });
      enc.photo_count = enc.photo_ids.length;
      enc.bursts = (enc.bursts || []).map(function(burst) {
        var ids = (Array.isArray(burst) ? burst : burst.photo_ids).filter(function(id) { return !removed.has(id); });
        if (Array.isArray(burst)) return ids;
        return Object.assign({}, burst, {photo_ids: ids});
      }).filter(function(burst) { return (Array.isArray(burst) ? burst : burst.photo_ids).length > 0; });
      enc.burst_count = enc.bursts.length;
      var times = enc.photo_ids.map(function(id) { return photoMap[id]?.timestamp; }).filter(function(time) { return typeof time === 'string'; }).sort();
      enc.time_range = times.length ? [times[0] || null, times[times.length - 1] || null] : [null, null];
    });
  });
  ids.forEach(function(id) { delete state.cullManualDecisions[id]; delete state.cullAppliedDecisions[id]; });
  state.cullDirty = unappliedPinCount() > 0;
  renderCullSpeciesOptions();
  rebuildCullDataFromPipeline();
}

export function closeCullRejected() {
  var dialog = /** @type {HTMLDialogElement} */ (document.getElementById('cullRejectedDialog'));
  if (dialog && dialog.open) dialog.close();
}

/**
 * Every accepted reject in this selection, once, with the keeper its card shows.
 *
 * @returns {{photo: CullDisplayPhoto, speciesIndex: number, keeper: ReturnType<typeof cullCardKeeper>}[]}
 */
function cullRejectedWithKeepers() {
  var seen = new Set();
  /** @type {{photo: CullDisplayPhoto, speciesIndex: number, keeper: ReturnType<typeof cullCardKeeper>}[]} */
  var out = [];
  (state.cullData ? state.cullData.species_groups : []).forEach(function(sg, speciesIndex) {
    cullGroupsForSpecies(sg).forEach(function(group) {
      group.photos.forEach(function(p) {
        if (!isDecidedReject(p) || seen.has(p.photo_id)) return;
        seen.add(p.photo_id);
        out.push({photo: p, speciesIndex, keeper: cullCardKeeper(p, group, sg)});
      });
    });
  });
  return out;
}

/** Each photo on screen once, though a two-species photo is listed twice. */
function cullDistinctPhotos() {
  var seen = new Set();
  return (state.cullData ? state.cullData.species_groups : []).flatMap(function(sg) { return cullGroupsForSpecies(sg); }).flatMap(function(g) { return g.photos; }).filter(function(p) {
    if (seen.has(p.photo_id)) return false;
    seen.add(p.photo_id);
    return true;
  });
}

/** @param {CullDisplayPhoto} p */
function isDecidedReject(p) {
  return p.action === 'reject' && (p.decision_source === 'manual' || p.decision_source === 'confirmed');
}

export function reviewCullRejected() {
  if (cullOperationPending()) return;
  var rejected = cullRejectedWithKeepers();
  var list = /** @type {HTMLElement} */ (document.getElementById('cullRejectedPhotos'));
  const dialog = /** @type {HTMLDialogElement} */ (document.getElementById('cullRejectedDialog'));
  const scrollTop = dialog.open ? list.scrollTop : 0;
  list.replaceChildren();
  rejected.forEach(function(entry) {
    var p = entry.photo;
    var card = document.createElement('div');
    var img = document.createElement('img');
    img.loading = 'lazy';
    img.src = '/thumbnails/' + p.photo_id + '.jpg'; img.alt = p.filename;
    const inspect = document.createElement('button');
    inspect.className = 'cull-reject-preview';
    inspect.setAttribute('aria-label', 'Inspect ' + p.filename);
    inspect.appendChild(img);
    inspect.addEventListener('click', function() {
      closeCullRejected();
      openCullComparison(entry.speciesIndex, p.photo_id, true);
    });
    var name = document.createElement('div'); name.textContent = p.filename;
    var why = document.createElement('div'); why.className = 'cull-hint';
    why.textContent = entry.keeper ? entry.keeper.text : 'Nothing kept to compare against';
    card.append(inspect, name, why);
    var restore = document.createElement('button'); restore.textContent = 'Keep undecided';
    restore.addEventListener('click', function() { setCullAction(p.photo_id, 'review'); reviewCullRejected(); });
    card.appendChild(restore); list.appendChild(card);
  });
  const remove = /** @type {HTMLButtonElement} */ (document.getElementById('cullDeleteRejected'));
  remove.disabled = !rejected.length;
  remove.textContent = 'Delete ' + cullCount(rejected.length, 'rejected photo') + '…';
  /** @type {HTMLElement} */ (document.getElementById('cullRejectedCount')).textContent = cullCount(rejected.length, 'rejected photo') + ' in this selection';
  if (!dialog.open) dialog.showModal();
  list.scrollTop = scrollTop;
}

export async function deleteCullRejected() {
  if (cullOperationPending()) return;
  var ids = cullDistinctPhotos().filter(isDecidedReject).map(function(p) { return p.photo_id; });
  if (!ids.length) return;
  state.cullBusy = true; updateCullApplyButton();
  try {
    // Count companions before offering the existing file-deletion dialog.
    /** @type {{count: number}} */
    var counts = await safeFetch('/api/photos/companion-count', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({photo_ids: ids}),
    }, {toast: false});
    if (document.querySelector('#deleteModal.open')) {
      showToast('Close the existing delete dialog before deleting these photos.', 'info');
      return;
    }
    closeCullRejected();
    showDeleteDialog(ids, counts.count, function(data) {
      var failed = new Set(data.failed_photo_ids || []);
      removeCullPhotos(ids.filter(function(id) { return !failed.has(id); }));
    });
  } catch (error) {
    showToast('Could not prepare deletion: ' + (error instanceof Error ? error.message : String(error)), 'error');
  } finally {
    state.cullBusy = false; updateCullApplyButton();
  }
}

/** @param {HTMLElement} overlay */
function addCullCompareActions(overlay) {
  var actions = document.createElement('div');
  actions.className = 'cull-compare-actions';
  [['keep', 'Add to favorites'], ['review', 'Keep undecided'], ['reject', 'Reject']].forEach(function(entry) {
    var button = document.createElement('button');
    button.className = 'browse-compare-btn';
    button.textContent = entry[1] || '';
    button.addEventListener('click', function() { if (entry[0] === 'keep' || entry[0] === 'review' || entry[0] === 'reject') decideCullComparison(entry[0]); });
    actions.appendChild(button);
  });
  var inspect = document.createElement('button');
  inspect.className = 'browse-compare-btn';
  inspect.textContent = 'Inspect pair';
  inspect.addEventListener('click', function() {
    const pair = visibleCullPair();
    if (pair) openCullInspection(pair.photoId, pair.reference);
  });
  actions.prepend(inspect);
  overlay.querySelectorAll('.browse-compare-pane')[1]?.appendChild(actions);
}

export function initializeCullFavorites() {
  var overlay = /** @type {HTMLElement} */ (document.getElementById('browseCompareOverlay'));
  /** @type {HTMLElement} */ (overlay.querySelector('.browse-compare-title')).textContent = 'Compare with favorite';
  var referenceSelect = document.createElement('select');
  referenceSelect.id = 'cullCompareReference';
  referenceSelect.setAttribute('aria-label', 'Favorite reference');
  /** @type {HTMLElement} */ (overlay.querySelector('.browse-compare-title')).after(referenceSelect);
  for (const side of ['A', 'B']) {
    const status = document.createElement('span');
    status.id = 'cullCompareStatus' + side;
    status.setAttribute('role', 'status');
    document.getElementById('browseCompareWrap' + side)?.append(status);
  }
  addCullCompareBadges();
  addCullCompareActions(overlay);
  var controller = createBrowseCompare({
    findPhoto(id) {
      // The saved flag can disagree with a pending decision shown on the badge.
      const photo = cullSourcePhoto(id);
      return photo ? {...photo, flag: undefined} : undefined;
    },
    fetch: safeFetch, showToast: showToast, syncZoom: true,
    preserveZoom: true,
  });
  const compare = state.browseCompare = {
    controller: controller,
    isOpen: controller.isOpen,
    resetViews: controller.resetViews,
    /** @param {Event} [e] */
    close: function(e) { controller.close(e); if (!controller.isOpen()) state.cullCompareState = null; },
    /** @param {number} delta */
    step: function(delta) {
      const shown = state.cullCompareState;
      if (!shown) return;
      var photos = cullComparePhotos();
      var index = photos.findIndex(function(p) { return p.photo_id === shown.photoId; });
      var next = Math.max(0, Math.min(photos.length - 1, index + delta));
      var nextPhoto = photos[next];
      if (nextPhoto) { shown.photoId = nextPhoto.photo_id; renderCullComparison(); }
    },
  };
  /** @type {HTMLSelectElement} */ (document.getElementById('cullCompareReference')).addEventListener('change', function(e) {
    if (!state.cullCompareState) return;
    state.cullFavoriteReferences[state.cullCompareState.species] = Number(/** @type {HTMLSelectElement} */ (e.target).value);
    renderCulling();
    renderCullComparison();
  });
  document.addEventListener('keydown', function(e) {
    if (!controller.isOpen() || (e.target instanceof Element && e.target.closest('input, textarea, select')) || (e.target instanceof HTMLElement && e.target.isContentEditable) || e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return;
    if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
      e.preventDefault(); compare.step(e.key === 'ArrowRight' ? 1 : -1);
    }
  });
  document.addEventListener('vireo:edit-history-busy', updateCullApplyButton);
  new MutationObserver(updateCullApplyButton).observe(/** @type {HTMLElement} */ (document.getElementById('deleteModal')), {attributes: true, attributeFilter: ['class']});
  document.addEventListener('photo:metadatachanged', ({detail}) => {
    if (detail.field !== 'rating') return;
    for (const id of detail.photoIds) {
      for (const results of [state.pipelineResults, state.cullSourceResults]) {
        const photo = results?.photos.find(p => p.id === id);
        if (photo) photo.rating = Number(detail.value);
      }
      controller.refreshMetadata(id);
    }
  });
  document.addEventListener('lightbox:flagchanged', function(e) {
    var id = e.detail.photoId;
    [state.pipelineResults, state.cullSourceResults].forEach(function(results) {
      var p = results && results.photos.find(function(p) { return p.id === id; });
      if (p) {
        p.flag = e.detail.flag;
        delete p.flag_suggestion;
        p.flag_confirmation_status = 'confirmed';
        // A hand flag drops the relation (the flag trigger clears the attribution).
        delete p.reject_keeper;
      }
    });
    delete state.cullManualDecisions[id]; delete state.cullAppliedDecisions[id];
    state.cullDirty = unappliedPinCount() > 0;
    rebuildCullDataFromPipeline();
    // The photo may have been another reject's keeper.
    loadCullOrphans();
  });
  document.addEventListener('lightbox:photodeleted', function(e) {
    removeCullPhotos([e.detail.photoId]);
    loadCullOrphans();
  });
}

/** @param {string} endpoint @param {string} [statusText] @param {boolean} [sourceOnly] */
export async function recomputeCulling(endpoint, statusText, sourceOnly) {
  if (state.cullBusy || historyBusy()) {
    showToast('Wait for the current edit to finish before recomputing culling.', 'info');
    return;
  }
  sourceOnly = sourceOnly || state.cullSourceCollectionId !== state.selectedCollectionId;
  var scoped = !sourceOnly && hasCullFilters();
  if (scoped && !cullScopePhotoIds().length) {
    showCullStatus('No photos match the selected species and dates.', 'idle');
    return;
  }
  var seq = ++state.cullAnalysisSeq;
  showCullStatus('Analyzing photos…', 'running');
  if (sourceOnly && hasCullFilters()) state.cullScopeFailed = true;
  state.cullAnalysisPending++;
  updateCullApplyButton();
  try {
    var config = Object.assign({}, getGroupingConfig(), getScoringConfig());
    /** @type {CullSourceResults} */
    var data = await safeFetch(endpoint, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(pipelineBody(config, sourceOnly)),
    }, {toast: false});
    if (seq === state.cullAnalysisSeq) {
      setPipelineResults(data, statusText, scoped);
      if (!scoped) state.cullSourceCollectionId = state.selectedCollectionId;
      if (sourceOnly && hasCullFilters()) await recomputeCulling(endpoint, statusText);
      else state.cullScopeFailed = false;
    }
  } catch (error) {
    if (seq === state.cullAnalysisSeq) {
      showCullStatus('Analysis failed. ' + (error instanceof Error ? error.message : String(error)), 'error');
    }
  } finally {
    state.cullAnalysisPending--;
    updateCullApplyButton();
    if (!state.cullAnalysisPending) {
      var indicator = /** @type {HTMLElement} */ (document.getElementById('reflowIndicator'));
      if (indicator) indicator.style.display = 'none';
    }
  }
}
