// Rendering: a bucket's strip of cards, each species row, the rows under
// them for photos Vireo could not name, loading more of a row, and the
// whole page.
// ES module.

import { preparationButton, preparePhotos, restoreReview } from './preparation.js';
import { updateComparisonCount } from './comparisons.js';
import { escapeAttr, safeFetch } from './shared.js';
import { applyUndecidedStatsFromPage, otherSections, sectionKey, setBucketRowParam } from './ordering.js';
import { attachCardClicks, attachHighlightOrderButtons, collapsedRowPhotos, renderCard, speciesIsSubject } from './cards.js';
import { updateHighlightsLightboxControls } from './lightbox.js';
import { isHighlightsAdvancedMode, sortedBuckets } from './loading.js';
import { bestPhotoLabel, formatPercent, formatScore, highlightsScopeParams } from './scope.js';
import { bucketPhotoIds, confirmPhotoIds, ensureFullBucketLoaded, labelPhotoIds, showSpeciesModal, unidPhotoIds } from './species.js';
import { state } from './state.js';
import { attachSuggestionBadges, syncSuggestionReview } from './suggestion-review.js';
import { refreshSuggestions, renderSuggestionBar } from './suggestions.js';

// Render a strip's cards, inserting the "Not yet analyzed" divider before the
// trailing contiguous run of unscored non-pick photos. Walking backward from
// the end anchors the divider to the actual tail boundary even after curated
// ordering (species highlights, representatives) has promoted an unscored,
// non-flagged photo to the front — a first-encountered check would have
// misfired on that promoted card and left analyzed photos below the label.
// If the visible slice ends on an analyzed photo (or on a flagged photo),
// there is no tail and no divider fires. Unscored picks (flagged, at the
// front) are always excluded from the tail.
// The photos this species is not the subject of trail the row (the server
// orders them last) under their own divider, found the same way: the
// trailing run, so one promoted to the front by a highlight or
// representative choice stays above it. Before that run come the photos
// where this species is one of two subjects and Vireo measured the other
// (`scored_on_other_subject`), under a divider that says so: Process has
// run on them, so "Not yet analyzed" would be false. The "Not yet analyzed"
// tail is the run before that one.
// Between those runs and the other-subject run come the photos that repeat a
// burst already shown above (`burst_mate`), burst by burst, under one divider.
// `mateCount` is the server's count of them over the whole row; without it
// the divider counts the ones in `photos`.
/** @param {HighlightsPhoto[]} photos @param {number} [mateCount] */
export function renderStripCards(photos, mateCount) {
  var otherStart = photos.length;
  while (otherStart > 0 && !speciesIsSubject(/** @type {HighlightsPhoto} */ (photos[otherStart - 1]))) {
    otherStart--;
  }
  var mateStart = otherStart;
  while (mateStart > 0 && /** @type {HighlightsPhoto} */ (photos[mateStart - 1]).burst_mate) {
    mateStart--;
  }
  var mates = mateCount || otherStart - mateStart;
  var scoredElsewhereStart = mateStart;
  while (scoredElsewhereStart > 0) {
    var s = /** @type {HighlightsPhoto} */ (photos[scoredElsewhereStart - 1]);
    if (!s.scored_on_other_subject || s.flag === 'flagged') break;
    scoredElsewhereStart--;
  }
  var tailStart = scoredElsewhereStart;
  for (var j = scoredElsewhereStart - 1; j >= 0; j--) {
    var q = /** @type {HighlightsPhoto} */ (photos[j]);
    if (!q.is_analyzed && !q.scored_on_other_subject && q.flag !== 'flagged') {
      tailStart = j;
    } else {
      break;
    }
  }
  var tailCount = scoredElsewhereStart - tailStart;
  var scoredElsewhereCount = mateStart - scoredElsewhereStart;
  var html = '';
  for (var i = 0; i < photos.length; i++) {
    if (i === tailStart && tailCount) {
      html += '<div class="analyzed-divider">Not yet analyzed — ' + tailCount
        + ' photo' + (tailCount === 1 ? '' : 's') + '</div>';
    }
    if (i === scoredElsewhereStart && scoredElsewhereCount) {
      html += '<div class="analyzed-divider scored-elsewhere-divider" title="'
        + escapeAttr('Vireo measures focus and exposure on one bird in each photo. In these photos it '
          + 'measured another bird, so they have no score for this species and are in capture order.')
        + '">Scored on another bird in the photo — ' + scoredElsewhereCount
        + ' photo' + (scoredElsewhereCount === 1 ? '' : 's') + '</div>';
    }
    if (i === mateStart && mateStart < otherStart) {
      html += '<div class="analyzed-divider burst-mates-divider" title="'
        + escapeAttr('Each burst is shown once above, by the photo that comes first in the row\'s order. '
          + 'These are the other photos of those bursts, one burst after another.')
        + '">More from the bursts above — ' + mates + ' photo' + (mates === 1 ? '' : 's') + '</div>';
    }
    if (i === otherStart) {
      html += '<div class="analyzed-divider other-subject-divider">Another bird is the subject of the photos below</div>';
    }
    html += renderCard(/** @type {HighlightsPhoto} */ (photos[i]), i);
  }
  return html;
}

// The row badge answers "how far can I trust this name?": confirmed by a
// keyword; a likely ID (the detected regions' scores average 85% or more);
// top candidates; or a whole-frame guess, where the detector found no animal
// and the classifier named the species nearest to the whole scene.
/** @param {HighlightsBucket} bucket */
export function bucketBadge(bucket) {
  if (bucket.is_accepted) return '<span class="bucket-badge accepted">Keyword confirmed</span>';
  if (bucket.certainty === 'whole_frame') {
    return '<span class="bucket-badge whole-frame" title="No animal was detected in these photos; '
      + 'the species is the closest label to the whole frame, not an identification.">Whole-frame guess</span>';
  }
  if (bucket.certainty === 'likely') return '<span class="bucket-badge likely">Likely ID</span>';
  return '<span class="bucket-badge candidate">Top candidates</span>';
}

/** @param {HighlightsBestDecision} decision */
function highlightReason(decision) {
  if (!decision.reason) return '';
  var parts = decision.reason_parts || [decision.reason];
  return ' (' + parts.map(function(part) {
    if (typeof part === 'string') return escapeAttr(part);
    if (state.rejectedFromGrid.has(part.id)) return escapeAttr(part.filename);
    // The link is all the page knows of a photo beyond the loaded page, so
    // it says whether that photo's original is offline.
    return '<button type="button" class="decision-photo" data-photo-id="' + escapeAttr(part.id)
      + (part.offline ? '" data-offline="1' : '')
      + '">' + escapeAttr(part.filename) + '</button>';
  }).join('') + ')';
}

// Why the row's first photo is first, in the server's own words
// (`best_decision`). It is shown only while that photo still leads the loaded
// row: a local change (a reject pruned before the reload) leaves the line out
// instead of describing a photo that is no longer first.
/** @param {HighlightsBucket} bucket */
export function bucketDecision(bucket) {
  var decision = bucket.best_decision;
  var first = bucket.photos[0];
  if (!decision || !first || first.id !== decision.photo_id) return '';
  var kind = decision.kind;
  var text = '';
  if (kind === 'highlight') {
    text = bestPhotoLabel()
      + (decision.source ? ', chosen by ' + decision.source : '');
  } else if (kind === 'tie') {
    text = 'First photo: the newest of ' + decision.tied_photo_ids.length
      + ' highlights here that were never compared. Use Compare favorites to choose between them.';
  } else if (kind === 'in_frame') {
    text = 'First photo: ' + (bucket.display_name || bucket.species) + ' is not the subject of any photo here; '
      + 'ordered by how much of the frame it fills where Vireo found it';
  } else if (kind === 'outside_crop') {
    text = 'First photo: every photo here crops ' + (bucket.display_name || bucket.species) + ' out, so the order is capture order';
  } else if (kind === 'pick') {
    text = 'First photo: a pick, ranked by Vireo\'s score among picks';
  } else if (kind === 'score') {
    // "here" because apply_highlight_preferences emits `score` when no
    // highlight is visible in this bucket's scope; the species may still
    // have one outside the selected folder or the current filters (see
    // `has_highlight_selection`).
    text = 'First photo: ranked by Vireo\'s score; nothing is highlighted here';
  } else if (kind === 'unanalyzed') {
    text = first.scored_on_other_subject
      ? 'First photo: Vireo scored another bird in each photo here, so the order is capture order'
      : 'First photo: none here is analyzed yet, so photos with an animal found in them come first, in capture order';
  }
  if (!text) return '';
  return '<div class="bucket-decision ' + escapeAttr(kind) + '">' + escapeAttr(text)
    + (kind === 'highlight' ? highlightReason(decision) : '') + '</div>';
}

/** @param {HighlightsBucket} bucket */
export function renderBucket(bucket) {
  var badge = bucketBadge(bucket);
  var meta = bucket.photo_count + ' photo' + (bucket.photo_count === 1 ? '' : 's');
  if (bucket.first_seen) meta += ' · First seen ' + escapeAttr(bucket.first_seen.slice(0, 10));
  if (bucket.highlight_count) meta += ' · ' + bucket.highlight_count + ' highlighted';
  if (isHighlightsAdvancedMode()) meta += ' · best ' + formatScore(bucket.best_score);
  if (!bucket.is_accepted && bucket.avg_confidence != null) meta += ' · Average relative species score ' + formatPercent(bucket.avg_confidence);
  // A whole-frame guess has no detected animal behind it, so it is counted
  // apart from the photos whose score the ID percentage averages.
  if (!bucket.is_accepted && bucket.whole_frame_count && bucket.certainty !== 'whole_frame') {
    meta += ' · ' + bucket.whole_frame_count + ' whole-frame guess' + (bucket.whole_frame_count === 1 ? '' : 'es');
  }
  var actions = '<div class="bucket-actions">' + preparationButton(bucket);
  if (!bucket.is_accepted) {
    actions += '<button class="bucket-action primary" data-action="confirm-bucket" data-species="'
      + escapeAttr(bucket.species) + '">Confirm keyword</button>';
  }
  actions += '<button class="bucket-action" data-action="change-bucket" data-species="'
    + escapeAttr(bucket.species) + '">Change</button></div>';
  return '<section class="bucket">'
    + '<div class="bucket-header">'
    + '<div class="bucket-heading"><div class="bucket-title">' + escapeAttr(bucket.display_name || bucket.species) + badge + '</div>'
    + '<div class="bucket-meta">' + meta + '</div>' + bucketDecision(bucket) + '</div>'
    + actions
    + '</div>'
    + rowBody(bucket, state.expandedBuckets.has(bucket.species), 'data-species="' + escapeAttr(bucket.species) + '"')
    + '</section>';
}

/** @param {number} count */
function photosText(count) {
  return count.toLocaleString() + ' photo' + (count === 1 ? '' : 's');
}

/**
 * The cards and the expand button shared by every row.
 * `expandAttr` marks the button with the row it expands.
 * @param {HighlightsSection} section @param {boolean} expanded @param {string} expandAttr
 */
function rowBody(section, expanded, expandAttr) {
  var perRow = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('perRowSlider')).value);
  var collapsed = collapsedRowPhotos(section.photos, perRow);
  var visible = expanded || perRow === 21 ? section.photos : collapsed;
  var remaining = section.photo_count - visible.length;
  var expandBtn = '';
  // Even a short row can hide burst frames or have more photos to load
  // after a rejection. Keep the button available for both cases.
  if (section.photos.length > collapsed.length || section.has_more) {
    expandBtn = '<button class="bucket-expand" ' + expandAttr + '>'
      + (perRow === 21 ? 'Load more' : expanded ? (section.has_more ? 'Load more' : 'Show fewer') : '+ ' + remaining.toLocaleString() + ' more')
      + '</button>';
  }
  return '<div class="bucket-strip">' + renderStripCards(visible, section.burst_mate_count) + '</div>' + expandBtn;
}

/**
 * Why some low-confidence photos cannot be in a pair's row: their classifier
 * run stored one guess. @param {HighlightsUndecided} section
 */
function singleGuessNote(section) {
  var single = section.single_guess_count || 0;
  if (!single) return '';
  return '<div class="bucket-decision">' + escapeAttr(single + (single === 1 ? ' has' : ' have')
    + ' only a top guess stored, so Vireo cannot say which two species '
    + (single === 1 ? 'it is' : 'they are') + ' between. Process with Re-classify on keeps the second guess.')
    + '</div>';
}

/**
 * The title of a row Vireo cannot name and the line saying why its photos
 * are there. @param {HighlightsUndecided} section @returns {{title: string, meta: string}}
 */
function undecidedHeading(section) {
  var count = photosText(section.photo_count);
  if (section.kind === 'pair') {
    // A classifier's confidence is its own score, not the chance it is
    // right, so the line reports the score and does not call it certainty.
    return {
      title: 'Can\'t decide: ' + section.options.join(' or '),
      meta: count + ' · the two relative scores add up to ' + formatPercent(section.avg_confidence)
        + (section.photo_count === 1 ? '' : ' on average'),
    };
  }
  if (section.kind === 'set_aside') {
    // Lowering the minimum relative species score never names these, so the line must not
    // read as if it would.
    return {
      title: 'Guesses Vireo set aside',
      meta: count + ' · each guess comes from the whole frame or from a region Vireo does not treat as '
        + 'the photo\'s subject, so lowering the minimum score cannot give it a species row. Each card says which.',
    };
  }
  return {
    title: 'Guesses below the minimum score',
    meta: count + ' · the guess for each is under '
      + formatPercent(/** @type {HighlightsData} */ (state.currentData).meta.confidence_threshold),
  };
}

/**
 * A row Vireo cannot name: the photos between two species, each with a
 * button that labels the whole row, the photos with a lone weak guess, or
 * the photos whose guess Vireo set aside.
 * @param {HighlightsUndecided} section
 */
export function renderUndecided(section) {
  if (!section.photo_count) return '';
  var key = escapeAttr(section.key);
  var heading = undecidedHeading(section);
  var title = heading.title;
  var meta = heading.meta;
  var actions = '';
  if (section.kind === 'pair') {
    actions = section.options.map(function(species) {
      return '<button class="bucket-action primary" data-action="label-undecided" data-section-key="' + key
        + '" data-species="' + escapeAttr(species) + '">Label ' + (section.photo_count === 1 ? 'it' : 'all '
        + section.photo_count) + ' ' + escapeAttr(species) + '</button>';
    }).join('');
  }
  actions += '<button class="bucket-action" data-action="change-undecided" data-section-key="' + key + '">'
    + (section.kind === 'pair' ? 'Another species' : 'Set species') + '</button>';
  return '<section class="bucket undecided" data-section-key="' + key + '">'
    + '<div class="bucket-header">'
    + '<div class="bucket-heading"><div class="bucket-title">' + escapeAttr(title) + '</div>'
    + '<div class="bucket-meta">' + escapeAttr(meta) + '</div>' + singleGuessNote(section) + '</div>'
    + '<div class="bucket-actions">' + actions + '</div>'
    + '</div>'
    + rowBody(section, state.expandedBuckets.has(section.key), 'data-section-key="' + key + '"')
    + '</section>';
}

/** Every row under the species rows, under one divider. */
export function renderOtherSections() {
  var data = /** @type {HighlightsData} */ (state.currentData);
  var rows = (data.undecided || []).map(renderUndecided).join('') + renderUnidentified();
  return rows ? '<div class="unid-divider">Not identified — Vireo could not name these</div>' + rows : '';
}

export function renderUnidentified() {
  var unid = /** @type {HighlightsData} */ (state.currentData).unidentified;
  if (!unid || !unid.photo_count) return '';
  return '<section class="bucket">'
    + '<div class="bucket-header">'
    + '<div class="bucket-heading"><div class="bucket-title">No species guess</div>'
    + '<div class="bucket-meta">' + photosText(unid.photo_count)
    + ' · Vireo found no animal to name in these, or has not classified them yet</div></div>'
    + '<div class="bucket-actions"><button class="bucket-action" data-action="change-unidentified">Set species</button></div>'
    + '</div>'
    + rowBody(unid, state.unidentifiedExpanded, 'data-unid="1"')
    + '</section>';
}

/** @param {string | null} species @param {boolean} isUnidentified */
export function loadMoreBucket(species, isUnidentified) {
  var data = state.currentData;
  var target = isUnidentified ? data?.unidentified : data?.buckets?.find(function(b) { return b.species === species; });
  return loadMoreSection(target, isUnidentified);
}

/**
 * Load the next page of one displayed row; `isOther` for a row under the
 * species rows. @param {HighlightsSection | null | undefined} target @param {boolean} isOther
 */
export async function loadMoreSection(target, isOther) {
  var data = state.currentData;
  var params = highlightsScopeParams();
  var scope = params.toString();
  if (!target?.has_more || scope !== state.loadedHighlightsScope) return false;
  var loadSeq = state.highlightsLoadSeq;
  var offset = target.photos.length;
  var speciesKey = sectionKey(target, isOther);
  // A current-seq refetch in flight will overwrite target.photos with a
  // reorder; starting pagination against the old prefix would combine it with
  // the new backend tail. Bail now rather than wait for the response: the seq
  // check below cannot catch this race because seq is bumped at the refetch's
  // start, so pagination captures the already-bumped value. Compare against
  // bucketRefetchDone (the highest settled seq) rather than an outstanding
  // count, so a hung older refetch does not strand this bucket after a newer
  // one has already applied.
  var refetchSeq = state.bucketRefetchSeq[speciesKey] || 0;
  if (refetchSeq > (state.bucketRefetchDone[speciesKey] || 0)) return false;
  // The latest refetch did not replace target.photos, so target still
  // holds the pre-pick prefix against a server tail the Pick/Unpick reordered.
  // Skip pagination until a successful refetch or a full reload rebases this
  // bucket on the backend's current order.
  if (state.bucketRefetchFailed[speciesKey]) return false;
  setBucketRowParam(params, speciesKey, isOther);
  params.set('offset', String(offset));
  params.set('limit', '500');
  /** @type {HighlightsBucketPage} */
  var page = await safeFetch('/api/highlights/bucket?' + params);
  if (state.currentData !== data || state.highlightsLoadSeq !== loadSeq
      || (state.bucketRefetchSeq[speciesKey] || 0) !== refetchSeq
      || highlightsScopeParams().toString() !== scope || target.photos.length !== offset) return false;
  if (!page.photos?.length && page.has_more) return false;
  target.photos = target.photos.concat(page.photos || []);
  target.loaded_count = page.loaded_count;
  target.has_more = page.has_more;
  applyUndecidedStatsFromPage(target, page);
  return true;
}

/** "N species with … · X of Y photos eligible", naming the active filters and
 * how many of the X eligible photos are in offline folders. @param {number} bucketCount */
export function highlightsMetaText(bucketCount) {
  var search = /** @type {HTMLInputElement} */ (document.getElementById('highlightSearch')).value.trim();
  var speciesSearch = /** @type {HTMLInputElement} */ (document.getElementById('speciesSearch')).value.trim();
  var confirmation = /** @type {HTMLSelectElement} */ (document.getElementById('confirmationFilter')).value;
  var highlightSelection = /** @type {HTMLSelectElement} */ (document.getElementById('highlightSelectionFilter')).value;
  var filterLabel = (search || speciesSearch) ? ' matching species' : ' species';
  if (confirmation === 'all') filterLabel += ' from tags or AI predictions';
  if (confirmation === 'life') filterLabel += ' with confirmed species IDs';
  if (confirmation === 'confirmed') filterLabel += ' with confirmed keywords';
  if (confirmation === 'unconfirmed') filterLabel += ' without confirmed keywords';
  if (highlightSelection === 'only') filterLabel += ' · chosen photos only';
  if (highlightSelection === 'yes') filterLabel += ' with highlights chosen';
  if (highlightSelection === 'no') filterLabel += ' without highlights chosen';
  var data = /** @type {HighlightsData} */ (state.currentData);
  var offline = data.meta.offline_photos || 0;
  var eligible = data.meta.eligible.toLocaleString();
  return bucketCount + filterLabel + ' · '
    + eligible + ' of '
    + data.meta.total_in_scope.toLocaleString() + ' photos eligible before search and species filters'
    + (offline ? ' · ' + offline.toLocaleString() + ' of the ' + eligible + ' in offline folders' : '');
}

/** Each row's Show more / Show less button. @param {HTMLElement} content */
export function bindBucketExpandButtons(content) {
  content.querySelectorAll('.bucket-expand').forEach(function(btn) {
    btn.addEventListener('click', async function() {
      var data = /** @type {HighlightsData} */ (state.currentData);
      var sectionKeyAttr = btn.getAttribute('data-section-key');
      if (sectionKeyAttr) {
        var undecided = (data.undecided || []).find(function(s) { return s.key === sectionKeyAttr; });
        if (!state.expandedBuckets.has(sectionKeyAttr) || (undecided && undecided.has_more)) {
          state.expandedBuckets.add(sectionKeyAttr);
          await loadMoreSection(undecided, true);
        } else {
          state.expandedBuckets.delete(sectionKeyAttr);
        }
      } else if (btn.hasAttribute('data-unid')) {
        if (!state.unidentifiedExpanded || (data.unidentified && data.unidentified.has_more)) {
          state.unidentifiedExpanded = true;
          await loadMoreBucket(null, true);
        } else {
          state.unidentifiedExpanded = false;
        }
      } else {
        var sp = btn.getAttribute('data-species') || '';
        var bucket = (data.buckets || []).find(function(b) { return b.species === sp; });
        if (!state.expandedBuckets.has(sp) || (bucket && bucket.has_more)) {
          state.expandedBuckets.add(sp);
          await loadMoreBucket(sp, false);
        } else {
          state.expandedBuckets.delete(sp);
        }
      }
      render();
    });
  });
}

/** Each row's Confirm / Change species buttons. @param {HTMLElement} content @param {HighlightsBucket[]} buckets */
export function bindBucketActionButtons(content, buckets) {
  /** @type {NodeListOf<HTMLButtonElement>} */ (content.querySelectorAll('.bucket-action[data-action]')).forEach(function(btn) {
    btn.addEventListener('click', async function() {
      var action = btn.getAttribute('data-action');
      btn.disabled = true;
      try {
        if (action === 'prepare-photo') {
          const target = buckets.find(b => b.species === btn.dataset.species);
          if (target) await preparePhotos(btn, target);
        } else if (action === 'confirm-bucket') {
          var species = btn.getAttribute('data-species');
          var bucket = buckets.find(function(b) { return b.species === species; });
          if (!bucket) return;
          var confirmIds = await bucketPhotoIds(bucket);
          if (confirmIds) await confirmPhotoIds(confirmIds, bucket.species, btn);
        } else if (action === 'change-bucket') {
          var changeSpecies = btn.getAttribute('data-species');
          var changeBucket = buckets.find(function(b) { return b.species === changeSpecies; });
          if (changeBucket) {
            var changeIds = await bucketPhotoIds(changeBucket);
            if (!changeIds) return;
            showSpeciesModal(
              'Change species',
              changeIds.length + ' photo' + (changeIds.length === 1 ? '' : 's'),
              changeIds,
              changeBucket.species,
              changeBucket.species
            );
          }
        } else if (action === 'change-unidentified') {
          var ids = await unidPhotoIds();
          if (!ids) return;
          showSpeciesModal(
            'Set species',
            ids.length + ' unidentified photo' + (ids.length === 1 ? '' : 's'),
            ids,
            '',
            null
          );
        } else if (action === 'label-undecided' || action === 'change-undecided') {
          await undecidedAction(action, btn);
        }
      } finally {
        btn.disabled = false;
      }
    });
  });
}

/**
 * A button on a row Vireo cannot name: label all of its photos one of the
 * row's two species, or open the species dialog for another.
 * @param {string} action @param {HTMLButtonElement} btn
 */
async function undecidedAction(action, btn) {
  var key = btn.getAttribute('data-section-key');
  var section = (state.currentData?.undecided || []).find(function(s) { return s.key === key; });
  if (!section) return;
  var ids = await ensureFullBucketLoaded(section, null);
  if (!ids) return;
  if (action === 'label-undecided') {
    await labelPhotoIds(ids, btn.getAttribute('data-species') || '');
    return;
  }
  showSpeciesModal('Set species', ids.length + ' photo' + (ids.length === 1 ? '' : 's'), ids, '', null);
}

export function render() {
  var content = /** @type {HTMLElement} */ (document.getElementById('content'));
  var empty = /** @type {HTMLElement} */ (document.getElementById('emptyState'));
  var meta = /** @type {HTMLElement} */ (document.getElementById('meta'));
  var controls = /** @type {HTMLElement} */ (document.getElementById('controlsBar'));
  var data = /** @type {HighlightsData} */ (state.currentData);

  // Only bail to the empty state when NOTHING is renderable. Gating on
  // folders alone would hide unscored-only libraries (or subtrees): the
  // folder dropdown is sourced from get_folders_with_quality_data, which is
  // scored-only, but the highlights payload can still return eligible
  // buckets and unidentified photos from unscored candidates. The library
  // scope option is prepended unconditionally, so an empty folder list
  // remains navigable via that entry.
  var hasBuckets = (data.buckets || []).length > 0;
  var hasUnidentified = otherSections(data).some(function(section) { return !!section.photo_count; });
  var scopeSelect = /** @type {HTMLSelectElement} */ (document.getElementById('folderSelect'));
  if (scopeSelect.options.length <= 1 && !hasBuckets && !hasUnidentified && !data.meta.total_in_scope
      && !highlightsScopeParams().has('year') && !highlightsScopeParams().has('library_view')) {
    content.innerHTML = '';
    empty.style.display = 'block';
    meta.textContent = '';
    controls.style.display = 'none';
    renderSuggestionBar();
    return;
  }
  empty.style.display = 'none';
  controls.style.display = '';

  content.classList.toggle('single', /** @type {HTMLInputElement} */ (document.getElementById('perRowSlider')).value === '1');
  var buckets = sortedBuckets();
  updateComparisonCount(buckets);
  meta.textContent = highlightsMetaText(buckets.length);

  var html = buckets.map(renderBucket).join('') + renderOtherSections();
  content.innerHTML = html || '<div class="highlights-empty"><p>Nothing matches these filters.</p></div>';

  // Wire up clicks for cards and expand buttons.
  // Attach card clicks: pick the right photo set per section by walking sections in DOM order.
  // The rows under the species rows are drawn only while they hold photos.
  var rowPhotos = buckets.map(function(bucket) { return bucket.photos; })
    .concat(otherSections(data).filter(function(section) { return !!section.photo_count; })
      .map(function(section) { return section.photos; }));
  content.querySelectorAll('section.bucket').forEach(function(section, idx) {
    attachCardClicks(/** @type {HTMLElement} */ (section), rowPhotos[idx] || []);
    if (buckets[idx]) restoreReview(section, buckets[idx]);
  });
  attachHighlightOrderButtons(content);
  bindBucketExpandButtons(content);
  bindBucketActionButtons(content, buckets);
  attachSuggestionBadges(content);
  syncSuggestionReview();
  renderSuggestionBar();
  updateHighlightsLightboxControls(state.activeLightboxPhotoId);
  // Reads which of these photos have a suggested edit; asks once per set of
  // photos, and draws again only when the answer changes a card.
  refreshSuggestions();
}
