// Species cards, paging more photos per species, and rendering the grid.

import { state } from './state.js';
import { sortedSpecies, displayBirdName } from './filters.js';
import { formatDate } from './list.js';
import { escapeAttr, hasLightbox, openLightbox, photoThumbnailUrl, safeFetch, VireoTextSearch } from './shared.js';

export const LIFE_LIST_PAGE_SIZE = 100;

/** @param {LifeSpecies} entry @param {number} displayNumber @param {string} [displayName] @param {boolean} [useEbird] */
export function renderCard(entry, displayNumber, displayName = entry.species, useEbird = false) {
  var best = entry.best;
  var thumb = best ? photoThumbnailUrl(best) : '';
  var sci = entry.scientific_name && entry.scientific_name !== displayName
    ? '<div class="species-sci">' + escapeAttr(entry.scientific_name) + '</div>'
    : '';
  var metaParts = [entry.photo_count + ' photo' + (entry.photo_count === 1 ? '' : 's')];
  if (entry.video_count) metaParts.push(entry.video_count + (entry.video_count === 1 ? ' video' : ' videos'));
  var first = formatDate(entry.first_seen);
  var last = formatDate(entry.last_seen);
  if (first) metaParts.push('first ' + first);
  if (last && last !== first) metaParts.push('latest ' + last);
  var locations = (entry.locations || []).slice(0, 3).map(function(l) {
    return '<span class="loc-chip">' + escapeAttr(l) + '</span>';
  }).join('');
  var extraLocs = (entry.locations || []).length - 3;
  if (extraLocs > 0) locations += '<span class="loc-chip">+' + extraLocs + ' more</span>';
  var remaining = Math.max(0, entry.photo_count - (entry.photos || []).length);
  var loadMore = entry.has_more
    ? '<button type="button" class="lifelist-load-more" data-load-more-species="'
      + escapeAttr(entry.species) + '" data-taxon-id="' + escapeAttr(entry.taxon_id ?? '') + '"' + (entry.loading_more ? ' disabled' : '') + '>'
      + (entry.loading_more
        ? 'Loading photos…'
        : 'Load ' + Math.min(LIFE_LIST_PAGE_SIZE, remaining) + ' more photo'
          + (Math.min(LIFE_LIST_PAGE_SIZE, remaining) === 1 ? '' : 's'))
      + '</button>'
    : '';
  var badges = '';
  if (best && (best.is_species_representative || best.flag === 'flagged')) {
    badges = '<div class="lifelist-badges">'
      + (best.is_species_representative ? '<div class="lifelist-ribbon">Best of all time</div>' : '')
      + (best.flag === 'flagged' ? '<div class="lifelist-pick-badge" title="Flagged as Pick">Pick</div>' : '')
      + '</div>';
  }
  return '<div class="species-card" data-species="' + escapeAttr(entry.species) + '" data-taxon-id="' + escapeAttr(entry.taxon_id ?? '') + '" title="'
    + escapeAttr((entry.locations || []).join(', ')) + '">'
    + '<div class="lifer-number">#' + displayNumber + '</div>'
    + badges
    + (best ? '<img src="' + escapeAttr(thumb) + '" data-photo-lightbox data-photo-id="' + escapeAttr(best.id) + '" alt="' + escapeAttr(best.filename) + '" loading="lazy">' : videoCover(entry))
    + '<div class="species-info">'
    + '<div class="species-name">' + escapeAttr(displayName) + '</div>'
    + sci
    + (useEbird && entry.ebird_split
      ? '<div class="species-meta">Review identification · eBird lists ' + escapeAttr(entry.ebird_split.join(' and ')) + '</div>' : '')
    + '<div class="species-meta">' + metaParts.join(' &middot; ') + '</div>'
    + (locations ? '<div class="species-locations">' + locations + '</div>' : '')
    + videoLinks(entry)
    + loadMore
    + '</div></div>';
}

/** @param {string | null} species @param {number|null} [taxonId] */ export function lifeListEntry(species, taxonId) {
  return (state.currentData && state.currentData.species || []).find(function(entry) {
    return entry.species === species && (taxonId === undefined || (entry.taxon_id ?? null) === taxonId);
  });
}

/** @param {LifeSpecies | undefined} entry */ export function loadMoreLifeListPhotos(entry) {
  if (!entry || !entry.has_more) return Promise.resolve(entry ? entry.photos : []);
  const key = entry.taxon_id == null ? "name:" + entry.species : "taxon:" + entry.taxon_id;
  const pending = state.lifeListLoadPromises[key]; if (pending) {
    return pending;
  }
  entry.loading_more = true;
  render();
  var params = new URLSearchParams({
    species: entry.species,
    offset: String((entry.photos || []).length),
    limit: String(LIFE_LIST_PAGE_SIZE),
    taxon_id: String(entry.taxon_id ?? 'none'),
  });
  /** @type {Promise<{photos?:LifePhoto[];loaded_count?:number;has_more?:boolean}>} */ var request = safeFetch('/api/life-list/species?' + params.toString());
  var promise = request.then(function(data) {
      var seen = new Set((entry.photos || []).map(function(photo) { return photo.id; }));
      (data.photos || []).forEach(function(photo) {
        if (!seen.has(photo.id)) {
          entry.photos.push(photo);
          seen.add(photo.id);
        }
      });
      entry.loaded_count = data.loaded_count;
      entry.has_more = data.has_more;
      return entry.photos;
    })
    .catch(function() {
      return entry.photos;
    })
    .finally(function() {
      entry.loading_more = false;
      delete state.lifeListLoadPromises[key];
      render();
    });
  state.lifeListLoadPromises[key] = promise;
  return promise;
}

export function filteredLifeList() {
  var search = /** @type {HTMLInputElement} */ (document.getElementById('speciesSearch')).value.trim();
  var taxonomicGroup = /** @type {HTMLSelectElement} */ (document.getElementById('taxonomicGroupSelect')).value;
  var identificationRank = /** @type {HTMLSelectElement} */ (document.getElementById('identificationRankSelect')).value;
  var searchOptions = VireoTextSearch.readOptions('lifeSpecies');
  var useEbird = /** @type {HTMLSelectElement} */ (document.getElementById('birdNames')).value === 'ebird';
  var list = sortedSpecies(useEbird);
  if (search) {
    list = list.filter(function(e) {
      return VireoTextSearch.matchesFields(
        [e.species, e.scientific_name || '', e.common_name || '', e.ebird_common_name || ''],
        search,
        searchOptions
      );
    });
  }
  if (taxonomicGroup !== 'all') {
    list = list.filter(function(entry) {
      if (taxonomicGroup === 'unknown') return !entry.taxonomic_class;
      return entry.taxonomic_class
        && String(entry.taxonomic_class.id) === taxonomicGroup;
    });
  }
  if (identificationRank !== 'all') {
    list = list.filter(function(entry) {
      if (identificationRank === 'unknown') return !entry.taxon_rank;
      return entry.taxon_rank === identificationRank;
    });
  }

  var filtersActive = Boolean(search)
    || taxonomicGroup !== 'all'
    || identificationRank !== 'all';
  return {list, filtersActive, useEbird};
}

export function render() {
  var content = /** @type {HTMLElement} */ (document.getElementById('content'));
  var empty = /** @type {HTMLElement} */ (document.getElementById('emptyState'));
  var meta = /** @type {HTMLElement} */ (document.getElementById('meta'));
  var controls = /** @type {HTMLElement} */ (document.getElementById('controlsBar'));

  if (!state.currentData || !state.currentData.species.length) {
    content.innerHTML = '';
    meta.textContent = '';
    controls.style.display = 'none';
    empty.style.display = 'block';
    return;
  }
  empty.style.display = 'none';
  controls.style.display = '';

  const {list, filtersActive, useEbird} = filteredLifeList();
  var entryCount = state.currentData.meta.species_count;
  var photoCount = state.currentData.meta.photo_count;
  meta.textContent = entryCount + ' distinct confirmed identification' + (entryCount === 1 ? '' : 's')
    + ' on your life list · ' + photoCount + ' tagged photo' + (photoCount === 1 ? '' : 's')
    + (state.currentData.meta.video_count ? ' · ' + state.currentData.meta.video_count +
        (state.currentData.meta.video_count === 1 ? ' video' : ' videos') : '')
    + (filtersActive ? ' · ' + list.length + ' shown' : '');

  var renumberView = /** @type {HTMLInputElement} */ (document.getElementById('renumberView')).checked;
  content.innerHTML = list.map(function(entry, index) {
    return renderCard(entry, renumberView ? index + 1 : entry.number, displayBirdName(entry, useEbird), useEbird);
  }).join('')
    || '<div class="lifelist-empty" style="grid-column:1/-1;"><p>No life-list entries match these filters.</p></div>';

  content.querySelectorAll('[data-load-more-species]').forEach(function(button) {
    button.addEventListener('click', function(event) {
      event.stopPropagation();
      loadMoreLifeListPhotos(lifeListEntry(button.getAttribute('data-load-more-species'),
        Number(button.getAttribute('data-taxon-id')) || null));
    });
  });

  content.querySelectorAll('.species-card').forEach(function(card) {
    card.addEventListener('click', function(event) {
      if (event.target instanceof Element && event.target.closest('.life-encounters')) return;
      var sp = card.getAttribute('data-species');
      var entry = lifeListEntry(sp, Number(card.getAttribute('data-taxon-id')) || null);
      if (entry && entry.best && hasLightbox()) {
        // Keep the same array object as pages are appended so the shared
        // lightbox immediately sees newly loaded photos.
        state.lifeListLightboxSpecies = entry.species;
        state.lifeListLightboxTaxonId = entry.taxon_id ?? null;
        openLightbox(entry.best.id, entry.best.filename, entry.photos || [entry.best]);
      }
    });
  });
}

/** @param {LifeEncounter} encounter */
function encounterUrl(encounter) {
  return '/library?' + new URLSearchParams({
    video_id: String(encounter.video_id), version: encounter.version, seconds: String(encounter.seconds),
  });
}

/** @param {LifeSpecies} entry */
function videoCover(entry) {
  const clip = entry.video_encounters?.[0];
  if (!clip) return '';
  const src = '/api/videos/' + clip.video_id + '/frame?' + new URLSearchParams({
    v: clip.version, seconds: String(clip.seconds),
  });
  return '<a class="life-encounters" href="' + escapeAttr(encounterUrl(clip)) + '">' +
    '<img loading="lazy" src="' + escapeAttr(src) + '" alt="Play ' + escapeAttr(clip.filename) + '"></a>';
}

/** @param {LifeSpecies} entry */
function videoLinks(entry) {
  const groups = entry.video_encounters;
  if (!groups?.length) return '';
  return '<details class="life-encounters"><summary>' + groups.length + ' video encounter' +
    (groups.length === 1 ? '' : 's') + '</summary>' + groups.map(group => {
      const end = group.end_seconds > group.seconds ? '–' + group.end_seconds.toFixed(2) : '';
      const text = [formatDate(group.timestamp), group.filename, group.seconds.toFixed(2) + end + 's']
        .filter(Boolean).join(' · ');
      return '<a href="' + escapeAttr(encounterUrl(group)) + '">▶ ' + escapeAttr(text) + '</a>';
    }).join('') + '</details>';
}
