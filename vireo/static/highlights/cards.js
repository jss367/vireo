// Photo cards: thumbnails (or the row's own bird in a photo of several
// species, or the suggested edit Vireo prepared), card markup, and their
// click and order buttons.
// ES module.

import { escapeAttr, hasLightbox, openLightbox, photoThumbnailUrl } from './shared.js';
import { isHighlightsAdvancedMode } from './loading.js';
import { formatPercent, formatScore } from './scope.js';
import { moveSpeciesHighlight, otherTaggedSpecies, photoSpeciesName, removeSpeciesHighlight } from './species.js';
import { state } from './state.js';
import { openSuggestion, suggestionBadge, suggestionCardImage } from './suggestions.js';

// The card's identification chip. "Relative score 88%" is only shown for a prediction
// from a detected region the classifier scored as a subject; a whole-frame
// guess or a region that scored like background says so instead, because
// the percentage there is the softmax's share for the label nearest to
// scenery, not evidence of an animal.
/** @param {HighlightsPhoto} p */
export function predictionChip(p) {
  if (p.has_accepted_species) return '<span class="card-chip conf">Tagged</span>';
  if (p.predicted_confidence == null) return '';
  var pct = formatPercent(p.predicted_confidence);
  if (!p.bucket_species && !p.whole_frame && !p.background_like) return guessChip(p, pct);
  // A whole-frame guess beside a detected region names nothing however
  // sure it is, so the chip does not blame "no animal detected".
  if (p.guess_set_aside === 'whole_frame_unused') {
    return '<span class="card-chip conf" title="' + escapeAttr('Vireo found a region in this photo but has no guess for it; this is its guess for the whole frame, '
      + p.predicted_species + ' at ' + pct) + '">Whole frame</span>';
  }
  if (p.whole_frame) {
    return '<span class="card-chip conf" title="' + escapeAttr('No animal detected; whole-frame guess at ' + pct) + '">Whole frame</span>';
  }
  if (p.background_like) {
    return '<span class="card-chip conf" title="' + escapeAttr('This region matched background about as well as any species; top label at ' + pct) + '">Background-like region</span>';
  }
  return '<span class="card-chip conf" title="Relative species score">Relative score ' + pct + '</span>';
}

// Why a guess names no species row at any confidence, for a region that is
// neither the whole frame nor background-like (those have their own chips).
/** @type {Record<string, {label: string, why: string} | undefined>} */
var SET_ASIDE_CHIPS = {
  below_floor: {
    label: 'Weak second region',
    why: 'The photo\'s main region has no guess, and the detector was not sure this second region is an animal.',
  },
  spans_frame: {
    label: 'Frame-wide region',
    why: 'The photo\'s main region has no guess, and this second region spans the frame, as trunks and foreground do.',
  },
  no_confidence: {
    label: 'No score stored',
    why: 'This guess has no relative species score to compare with the minimum.',
  },
};

// The chip of a photo no species row takes. Its row's title cannot name the
// guess, so the chip does: both confidences in the order of the row's two
// species for a photo between two, else the guess and how sure Vireo is.
/** @param {HighlightsPhoto} p @param {string} pct */
function guessChip(p, pct) {
  var second = p.runner_up_species
    ? p.runner_up_species + ' ' + formatPercent(p.runner_up_confidence) : '';
  var said = p.predicted_species + ' ' + pct + (second ? ', then ' + second : '');
  if (p.pair_confidences) {
    return '<span class="card-chip conf" title="' + escapeAttr(said) + '">'
      + p.pair_confidences.map(formatPercent).join(' · ') + '</span>';
  }
  var setAside = SET_ASIDE_CHIPS[p.guess_set_aside || ''];
  if (setAside) {
    return '<span class="card-chip conf" title="' + escapeAttr(setAside.why + ' Its guess: ' + said) + '">'
      + setAside.label + '</span>';
  }
  return '<span class="card-chip reason" title="' + escapeAttr(said) + '">'
    + escapeAttr(p.predicted_species + ' ' + pct) + '</span>';
}

// A photo's pick flag is a pick of the bird it is a picture of. In the row
// of a species that is only in frame, or cropped out, the photo is not that
// species' pick (the server orders it after the row's own photos), so the
// badge names the species it is a pick of instead of claiming this one.
/** @param {HighlightsPhoto} p */
export function speciesIsSubject(p) {
  return !p.species_presence || p.species_presence === 'subject';
}

/** @param {HighlightsPhoto} p */
function subjectSpeciesText(p) {
  var bucket = p.bucket_species || null;
  var names = (p.subject_species_list || []).filter(function(name) { return name !== bucket; });
  return names.join(', ');
}

/** @param {HighlightsPhoto} p */
export function pickBadge(p) {
  if (p.flag !== 'flagged') return '';
  if (speciesIsSubject(p)) return '<div class="pick-flag-badge" title="Flagged as pick">Pick</div>';
  var subject = subjectSpeciesText(p);
  var label = subject ? 'Pick for ' + subject : 'Pick of another bird';
  return '<div class="pick-flag-badge other-subject" title="'
    + escapeAttr('Flagged as pick. This photo\'s subject is ' + (subject || 'another bird')
      + ', so the pick does not count for ' + (p.bucket_species || 'this species') + '.')
    + '">' + escapeAttr(label) + '</div>';
}

// Says why a photo sits below the row's own photos: its subject is another
// bird, or its crop leaves this species out.
/** @param {HighlightsPhoto} p */
export function presenceChip(p) {
  if (speciesIsSubject(p)) return '';
  var species = p.bucket_species || 'This species';
  var subject = subjectSpeciesText(p);
  if (p.species_presence === 'outside_crop') {
    return '<span class="card-chip presence" title="'
      + escapeAttr('Every ' + species + ' Vireo found in this photo is outside its crop.'
        + (subject ? ' The crop shows ' + subject + '.' : ''))
      + '">Outside crop</span>';
  }
  return '<span class="card-chip presence" title="'
    + escapeAttr((subject ? subject + ' is' : 'Another bird is') + ' this photo\'s subject; '
      + species + ' is elsewhere in the frame.')
    + '">Not the subject</span>';
}

// A card whose species a nearby-species list chose over another model's
// higher-scored guess. The server writes the sentence
// (nearby_species.explain_pick): what is shown in place of what, both scores,
// and where to turn it off. The same sentence is in the lightbox's Subjects
// panel, where it is text.
/** @param {HighlightsPhoto} p */
export function locationPickChip(p) {
  if (!p.location_pick) return '';
  return '<span class="card-chip location-pick" title="' + escapeAttr(p.location_pick) + '">By location</span>';
}

// A row shows each burst once before any burst's other photos. The card that
// stands for a burst says how many more of it the row holds.
/** @param {HighlightsPhoto} p */
export function burstChip(p) {
  var more = p.burst_more || 0;
  if (!more) return '';
  return '<span class="card-chip burst" title="'
    + escapeAttr(more + ' more photo' + (more === 1 ? '' : 's') + ' in this row '
      + (more === 1 ? 'is' : 'are') + ' from the same burst as this one: the same folder, each taken within '
      + '8 seconds of the next. The row shows one photo of each burst first and the others after them.')
    + '">+' + more + ' in burst</span>';
}

// A photo whose folder is not reachable is ranked with the rest. The chip
// says why the open photo offers no changes.
/** @param {HighlightsPhoto} p */
export function offlineChip(p) {
  if (!p.offline) return '';
  return '<span class="card-chip offline" title="'
    + escapeAttr('This photo is in a folder Vireo cannot reach now, such as one on an unplugged drive. '
      + 'It keeps its place here. Reconnect the drive to change it or open the original.')
    + '">Offline</span>';
}

// The cards of a row that is not expanded: one row's worth, without the
// photos that repeat a burst already shown.
/** @param {HighlightsPhoto[]} photos @param {number} perRow */
export function collapsedRowPhotos(photos, perRow) {
  if (perRow === 21) return photos; // All, paged by the row’s Load more control.
  return photos.filter(function(p) { return !p.burst_mate; }).slice(0, perRow);
}

// A photo in two species rows is one picture, so its thumbnail under the
// second species shows the first one's bird. The server names the region
// such a card shows instead (`species_region_id`); the badge says the card
// is part of the photo, and the lightbox still opens the whole frame.
/** @param {HighlightsPhoto} p @param {string} thumbSrc */
function regionImage(p, thumbSrc) {
  if (p.species_region_id == null) return '';
  var species = p.bucket_species || 'this species';
  return '<div class="card-image"><img class="region" src="/photos/' + p.id + '/crop?detection_id='
    + encodeURIComponent(String(p.species_region_id))
    + '" data-fallback-src="' + escapeAttr(thumbSrc) + '" alt="' + escapeAttr(p.filename) + '" loading="lazy">'
    + '<span class="region-badge" title="'
    + escapeAttr('This photo shows more than one species. The card shows the ' + species
      + ' Vireo found in it; open the photo to see the whole frame.')
    + '">Part of photo</span></div>';
}

/** @param {HighlightsPhoto} p */
export function scoreRegionChip(p) {
  var region = p.score_region;
  if (!region) return '';
  /** @param {number | null} id @param {string} label */
  function link(id, label) {
    if (id == null) return '';
    return '<a class="card-chip reason" target="_blank" rel="noopener" href="/photos/'
      + encodeURIComponent(String(p.id)) + '/crop?detection_id=' + encodeURIComponent(String(id))
      + '">' + label + '</a>';
  }
  if (region.status === 'same') return link(region.measured, 'Measured region');
  var text = region.status === 'different' ? 'Score from another region' : 'Score association uncertain';
  return '<span class="card-chip presence">' + text + '</span>'
    + link(region.measured, 'Measured region') + link(region.candidate, 'Species candidate');
}

/** @param {HighlightsPhoto} p @param {number} idx */
export function renderCard(p, idx) {
  var thumbSrc = photoThumbnailUrl(p);
  var advanced = isHighlightsAdvancedMode() && (!p.score_region || p.score_region.status === 'same');
  var conf = predictionChip(p);
  var reasons = advanced
    ? (p.reasons || []).slice(0, 2).map(function(/** @type {string} */ r) {
        return '<span class="card-chip reason">' + escapeAttr(r) + '</span>';
      }).join('')
    : '';
  var scoreChip = advanced
    ? '<span class="card-chip score">' + formatScore(p.highlight_score) + '</span>'
    : '';
  var title = advanced ? (p.reasons || []).join(', ') : '';
  var ribbon = p.is_highlighted
    ? '<div class="best-ribbon">Highlight ' + escapeAttr(p.highlight_rank || '') + '</div>'
    : (advanced && idx === 0 ? '<div class="best-ribbon">Best</div>' : '');
  var flagBadge = pickBadge(p);
  var presence = presenceChip(p);
  var others = otherTaggedSpecies(p);
  var alsoTagged = others.length
    ? '<span class="card-chip reason" title="' + escapeAttr('Also tagged: ' + others.join(', ')) + '">+'
      + others.length + ' species</span>'
    : '';
  var order = p.is_highlighted
    ? '<div class="highlight-order">'
      + '<button type="button" data-highlight-order="up" data-photo-id="' + p.id + '" data-species="' + escapeAttr(photoSpeciesName(p)) + '">Up</button>'
      + '<button type="button" data-highlight-order="down" data-photo-id="' + p.id + '" data-species="' + escapeAttr(photoSpeciesName(p)) + '">Down</button>'
      + '<button type="button" data-highlight-remove="1" data-photo-id="' + p.id + '" data-species="' + escapeAttr(photoSpeciesName(p)) + '">Remove</button>'
      + '</div>'
    : '';
  // A photo with a suggested edit shows the proposed frame, whole, with a
  // badge saying it is not saved; the thumbnail stands in if it fails to load.
  // A suggestion frames the photo's primary subject, so a card that shows
  // another bird's region keeps the region.
  var region = regionImage(p, thumbSrc);
  var suggestion = region ? null : openSuggestion(p);
  var image = region || (suggestion
    ? '<div class="card-image"><img class="suggested" src="' + escapeAttr(suggestionCardImage(suggestion))
      + '" data-fallback-src="' + escapeAttr(thumbSrc) + '" alt="' + escapeAttr(p.filename) + '" loading="lazy">'
      + suggestionBadge(p) + '</div>'
    : '<img src="' + thumbSrc + '" alt="' + escapeAttr(p.filename) + '" loading="lazy">');
  return '<div class="highlights-card'
    + (p.is_highlighted ? ' highlight-card' : '')
    + (idx === 0 ? ' best-card' : '')
    + (p.offline ? ' offline-card' : '')
    + (p.flag === 'flagged' && speciesIsSubject(p) ? ' pick-flag-card' : '')
    + (p.flag === 'flagged' && !speciesIsSubject(p) ? ' other-pick-card' : '')
    + '" data-photo-lightbox data-photo-id="' + p.id + '" title="' + escapeAttr(title) + '">'
    + ribbon
    + flagBadge
    + order
    + image
    + '<div class="card-filename" title="' + escapeAttr(p.filename) + '">' + escapeAttr(p.filename) + '</div>'
    + '<div class="card-info">' + offlineChip(p) + scoreChip + conf + locationPickChip(p) + burstChip(p) + presence + scoreRegionChip(p) + alsoTagged + reasons + '</div>'
    + '</div>';
}

/** @param {ParentNode} container @param {HighlightsPhoto[]} photoSet */
export function attachCardClicks(container, photoSet) {
  // photoSet is the full list of photos in this bucket — used as the
  // lightbox navigation set so users can flip through every photo of
  // the species, not just the visible ones.
  container.querySelectorAll('.highlights-card, .decision-photo').forEach(function(card) {
    card.addEventListener('click', function(event) {
      if (event.target instanceof Element && event.target.closest('a')) return;
      var pid = parseInt(card.getAttribute('data-photo-id') || '');
      var photo = photoSet.find(function(p) { return p.id === pid; });
      if (!hasLightbox()) return;
      var first = photoSet[0];
      if (card.classList.contains('decision-photo') && first) {
        // Let the arrow keys switch between the two photos even when the
        // comparison is beyond the loaded page. Keep the grid order intact.
        var target = photo || {
          id: pid, filename: card.textContent || '', offline: card.hasAttribute('data-offline'),
        };
        state.activeLightboxPhotoId = pid;
        state.activeLightboxSpecies = first.bucket_species || null;
        openLightbox(pid, target.filename, pid === first.id ? [first] : [first, target]);
      } else if (photo) {
        state.activeLightboxPhotoId = pid;
        state.activeLightboxSpecies = photo.bucket_species || null;
        openLightbox(pid, photo.filename, photoSet);
      }
    });
  });
}

/** @param {ParentNode} container */
export function attachHighlightOrderButtons(container) {
  /** @type {NodeListOf<HTMLButtonElement>} */ (container.querySelectorAll('[data-highlight-order], [data-highlight-remove]')).forEach(function(btn) {
    btn.addEventListener('click', function(event) {
      event.stopPropagation();
      var species = btn.getAttribute('data-species') || '';
      var photoId = parseInt(btn.getAttribute('data-photo-id') || '');
      if (btn.hasAttribute('data-highlight-remove')) {
        removeSpeciesHighlight(species, photoId, btn);
      } else {
        moveSpeciesHighlight(species, photoId, btn.getAttribute('data-highlight-order') || '', btn);
      }
    });
  });
}
