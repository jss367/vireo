// Encounter grid reconciliation and photo card rendering.
// ES module.

import { renderedAction } from './action-markup.js';
import { renderGroupRejectButton } from './flags.js';
import { activeReviewScopeFilter } from './scope.js';
import { escapeAttr, escapeHtml, thumbnailUrl } from './shared.js';
import {
  buildSpeciesConflictEvidence, encounterHasSpeciesSuggestion, formatSpeciesConfidence,
  photoMatchesPipelineFilter, renderBurstSpeciesConflict, renderEncounterSpeciesConflict,
  savedSpeciesConflict, speciesConflictTitle,
} from './species-conflicts.js';
import { burstSpeciesDiffersFromEncounter, closeAllDropdowns, renderSpeciesWidget } from './species-editor.js';
import { currentReviewResults, requireReviewValue, state } from './state.js';
import { missingTimestampBadge, renderAlgorithmTrace, setFocusedEncounter } from './summary.js';
import {
  encounterKey, encounterMatchesSearch, encounterSortOrder, formatEncounterTimeRange, hasQualityScore,
  isBurstConfirmed,
} from './view-controls.js';

// Compare the generated markup rather than object identity: review actions
// update photos and encounters in place. Retaining unchanged cards also keeps
// their decoded thumbnails and horizontal burst scroll positions intact.
/** @type {Map<number,{node: Element; html: string | null}>} */ export var pipelineReviewRenderedCards = new Map();

/** @param {HTMLElement} container @param {{html: string; index: number}[]} cards */
function reconcilePipelineReviewCards(container, cards) {
  /** @type {Map<number,{node: Element; html: string | null}>} */ var nextCards = new Map();
  /** @type {Set<Element>} */ var nextNodes = new Set();
  requireReviewValue(cards).forEach(function(entry) {
    var previous = pipelineReviewRenderedCards.get(entry.index);
    /** @type {Element} */ var card;
    if (previous && previous.html === entry.html && previous.node.parentNode === container) {
      card = previous.node;
    } else {
      var template = document.createElement('template');
      template.innerHTML = entry.html;
      card = requireReviewValue(template.content.firstElementChild);
    }
    nextCards.set(entry.index, {html: entry.html, node: card});
    nextNodes.add(card);
  });
  Array.from(container.children).forEach(function(card) {
    if (!nextNodes.has(card)) card.remove();
  });
  var cursor = container.firstElementChild;
  nextCards.forEach(function(entry) {
    if (entry.node === cursor) cursor = requireReviewValue(cursor).nextElementSibling;
    else container.insertBefore(entry.node, cursor);
  });
  pipelineReviewRenderedCards = nextCards;
}

export function renderResults() {
  clearTimeout(state.speciesFilterRenderTimer || undefined);
  state.speciesFilterRenderTimer = null;
  if (!state.pipelineResults) return;
  var container = /** @type {HTMLElement} */ (document.getElementById('encountersContainer'));
  if (!container) return;
  // Build photo lookup
  /** @type {Record<number,ReviewPhoto>} */ var photoMap = {};
  currentReviewResults().photos.forEach(function(p) { photoMap[p.id] = p; });
  var speciesConflictEvidence = buildSpeciesConflictEvidence(photoMap);
  // Folder/Collection scope: photos outside it are hidden like any other
  // filter, while pipelineResults keeps the whole saved review.
  var scopeIds = activeReviewScopeFilter();
  function inScope(/** @type {number} */ pid) { return !scopeIds || scopeIds.has(pid); }

  // Build the photo set for encounters matching the species/filename search.
  /** @type {Set<number> | null} */ var speciesVisibleIds = null;
  /** @type {Set<number> | null} */ var speciesVisibleEncounters = null;
  if (state.speciesFilter) {
    speciesVisibleIds = new Set();
    speciesVisibleEncounters = new Set();
    currentReviewResults().encounters.forEach(function(enc, ei) {
      if (encounterMatchesSearch(enc, photoMap, inScope)) {
        requireReviewValue(speciesVisibleEncounters).add(ei);
        (enc.photo_ids || []).forEach(function(pid) { requireReviewValue(speciesVisibleIds).add(pid); });
      }
    });
  }

  // Build set of photos hidden because their burst/encounter is confirmed
  /** @type {Set<number> | null} */ var confirmedHiddenIds = null;
  if (state.hideConfirmed) {
    confirmedHiddenIds = new Set();
    currentReviewResults().encounters.forEach(function(enc) {
      if (enc.bursts && enc.bursts.length > 0) {
        enc.bursts.forEach(function(burst) {
          if (isBurstConfirmed(enc, burst)) {
            var ids = burst.photo_ids || burst || [];
            ids.forEach(function(pid) { requireReviewValue(confirmedHiddenIds).add(pid); });
          }
        });
      } else if (enc.species_confirmed) {
        (enc.photo_ids || []).forEach(function(pid) { requireReviewValue(confirmedHiddenIds).add(pid); });
      }
    });
  }

  // This toggle mirrors the encounter-level species widget: if the header
  // would render "Add species", hide the entire encounter and exclude its
  // photos from the toolbar counts.
  /** @type {Set<number> | null} */ var withoutSuggestionHiddenIds = null;
  if (state.hideWithoutSuggestions) {
    withoutSuggestionHiddenIds = new Set();
    currentReviewResults().encounters.forEach(function(enc) {
      if (encounterHasSpeciesSuggestion(enc)) return;
      (enc.photo_ids || []).forEach(function(pid) { requireReviewValue(withoutSuggestionHiddenIds).add(pid); });
    });
  }

  // Update filter counts (respecting search and both hide toggles)
  /** @type {Record<string,number>} */ var counts = {all: 0, KEEP: 0, REVIEW: 0, REJECT: 0, SPECIES_CONFLICT: 0};
  currentReviewResults().photos.forEach(function(p) {
    if (!inScope(p.id)) return;
    if (speciesVisibleIds && !speciesVisibleIds.has(p.id)) return;
    if (confirmedHiddenIds && confirmedHiddenIds.has(p.id)) return;
    if (withoutSuggestionHiddenIds && withoutSuggestionHiddenIds.has(p.id)) return;
    counts.all = (counts.all || 0) + 1;
    if (p.label) counts[p.label] = (counts[p.label] || 0) + 1;
    if (speciesConflictEvidence[p.id] && requireReviewValue(speciesConflictEvidence[p.id]).severity) {
      counts.SPECIES_CONFLICT = (counts.SPECIES_CONFLICT || 0) + 1;
    }
  });
  var ce = /** @type {HTMLElement} */ (document.getElementById('countAll')); if (ce) ce.textContent = ' (' + (counts.all||0).toLocaleString() + ')';
  ce = /** @type {HTMLElement} */ (document.getElementById('countKeep')); if (ce) ce.textContent = ' (' + (counts.KEEP||0).toLocaleString() + ')';
  ce = /** @type {HTMLElement} */ (document.getElementById('countReview')); if (ce) ce.textContent = ' (' + (counts.REVIEW||0).toLocaleString() + ')';
  ce = /** @type {HTMLElement} */ (document.getElementById('countReject')); if (ce) ce.textContent = ' (' + (counts.REJECT||0).toLocaleString() + ')';
  ce = /** @type {HTMLElement} */ (document.getElementById('countSpeciesConflict')); if (ce) ce.textContent = ' (' + (counts.SPECIES_CONFLICT||0).toLocaleString() + ')';

  /** @type {{html: string; index: number}[]} */ var cards = [];
  // Track which encounter indices actually produced a card so focus
  // management below can pick a *visible* encounter (not one that was
  // filtered out by species filter, hide-confirmed, or label filter).
  /** @type {number[]} */ var renderedIndices = [];
  // Reset the click-time target cache; it's rebuilt below to mirror the exact
  // set of photos each Reject/Clear button represents on screen.
  state.pipelineReviewVisibleTargets = {};
  encounterSortOrder().forEach(function(ei) {
    const enc = requireReviewValue(currentReviewResults().encounters[ei]);
    var timeRange = formatEncounterTimeRange(requireReviewValue(enc).time_range);

    // Check if the encounter passes the species/filename search.
    if (speciesVisibleEncounters && !speciesVisibleEncounters.has(ei)) return;
    if (state.hideWithoutSuggestions && !encounterHasSpeciesSuggestion(enc)) return;

    // Build the set of photos this encounter will actually draw: skip
    // hide-confirmed photos and photos filtered out by the active label /
    // species-conflict filter. The encounter card is rendered only if this
    // set is non-empty, and the encounter-level Reject/Clear button targets
    // exactly this set so it can never flip flags on photos the user can't
    // see.
    var encPhotoIds = requireReviewValue(enc).photo_ids || [];
    var visibleEncIds = encPhotoIds.filter(function(pid) {
      var p = photoMap[pid];
      if (!p) return false;
      if (!inScope(pid)) return false;
      if (confirmedHiddenIds && confirmedHiddenIds.has(pid)) return false;
      return photoMatchesPipelineFilter(p, speciesConflictEvidence[pid]);
    });
    if (!visibleEncIds.length) return;
    state.pipelineReviewVisibleTargets['encounter:' + ei] = visibleEncIds;

    renderedIndices.push(ei);

    var encKey = encounterKey(enc);
    var isCollapsed = encKey != null && state.collapsedEncounters.has(encKey);
    function burstInScope(/** @type {ReviewBurst} */ burst) {
      return !scopeIds || (burst.photo_ids || burst || []).some(inScope);
    }
    var visibleBurstCount = requireReviewValue(enc).bursts && requireReviewValue(enc).bursts.length
      ? requireReviewValue(enc).bursts.filter(function(burst) {
        return (!state.hideConfirmed || !isBurstConfirmed(enc, burst)) && burstInScope(burst);
      }).length
      : visibleEncIds.length;
    var encMeta = encounterScopeMeta(enc, scopeIds, burstInScope);
    // Until an offscreen card is first laid out, estimate its height from the
    // visible rows and thumbnail size. The browser remembers its real height.
    var estimatedHeight = isCollapsed ? '48px'
      : 'calc(100px + ' + visibleBurstCount + ' * (var(--photo-card-size, 160px) * 2 / 3 + 60px))';
    var html = '<div class="encounter-card" data-encounter-index="' + ei +
      '" style="--encounter-estimated-height:' + estimatedHeight + '">';
    html += '<div class="encounter-header"' + renderedAction('click', 'setFocusedEncounter', {enc: ei}) + '>';
    html += '<span class="encounter-chevron' + (isCollapsed ? ' collapsed' : '') + '" id="encChev' + ei + '"' + renderedAction('click', 'toggleEncounter', {enc: ei}) + '>&#9660;</span>';
    html += renderSpeciesWidget(enc, ei, 'encounter', null);
    html += '<span class="encounter-meta"' + renderedAction('click', 'toggleEncounter', {enc: ei}) + ' style="cursor:pointer;flex:1;">';
    if (timeRange) encMeta += '<span>' + escapeHtml(timeRange) + '</span>';
    encMeta += missingTimestampBadge(enc);
    var savedConflict = savedSpeciesConflict(visibleEncIds, photoMap);
    if (savedConflict) encMeta += '<span>' + escapeHtml(savedConflict) + '</span>';
    encMeta += renderEncounterSpeciesConflict(enc, speciesConflictEvidence, confirmedHiddenIds, inScope);
    html += encMeta;
    html += '</span>';
    html += renderGroupRejectButton('encounter', ei, null, visibleEncIds, photoMap);
    html += '</div>';
    html += '<div class="encounter-body" id="encBody' + ei + '"' + (isCollapsed ? ' style="display:none;"' : '') + '>';

    if (requireReviewValue(enc).bursts && requireReviewValue(enc).bursts.length > 0) {
      requireReviewValue(enc).bursts.forEach(function(burst, bi) {
        if (state.hideConfirmed && isBurstConfirmed(enc, burst)) return;
        if (!burstInScope(burst)) return;
        var burstIds = burst.photo_ids || burst;
        // Narrow the burst's Reject/Clear target to photos that actually
        // render — the active label / species-conflict filter can hide
        // frames inside a burst even though the burst strip itself is drawn.
        var visibleBurstIds = burstIds.filter(function(pid) {
          var p = photoMap[pid];
          if (!p) return false;
          if (!inScope(pid)) return false;
          return photoMatchesPipelineFilter(p, speciesConflictEvidence[pid]);
        });
        state.pipelineReviewVisibleTargets['burst:' + ei + ':' + bi] = visibleBurstIds;
        html += '<div class="burst-strip">';
        html += renderBurstControls(enc, ei, burst, bi, {
          burstIds: visibleBurstIds, encounterIds: visibleEncIds, photoMap: photoMap,
          evidence: speciesConflictEvidence, inScope: inScope,
        });
        burstIds.forEach(function(pid) {
          var p = photoMap[pid];
          if (!p) return;
          if (!inScope(pid)) return;
          if (!photoMatchesPipelineFilter(p, speciesConflictEvidence[pid])) return;
          html += renderPhotoCard(p, ei, bi, speciesConflictEvidence[pid]);
        });
        html += '</div>';
      });
    } else {
      // No burst data — render flat
      encPhotoIds.forEach(function(pid) {
        var p = photoMap[pid];
        if (!p) return;
        if (!inScope(pid)) return;
        if (!photoMatchesPipelineFilter(p, speciesConflictEvidence[pid])) return;
        html += renderPhotoCard(p, null, null, speciesConflictEvidence[pid]);
      });
    }

    html += '</div></div>';
    cards.push({index: ei, html: html});
  });

  closeAllDropdowns();
  reconcilePipelineReviewCards(container, cards);

  // Focus management: only focus encounters that are actually rendered.
  // If we focused an index that got filtered out (species/hide-confirmed/
  // label filter), the trace panel would show data for a card the user
  // can't see, with no .focused highlight visible anywhere — confusing.
  if (renderedIndices.length === 0) {
    state.focusedEncounterIdx = null;
    renderAlgorithmTrace();
  } else if (state.focusedEncounterIdx === null || renderedIndices.indexOf(state.focusedEncounterIdx) === -1) {
    // No focus yet, or current focus is hidden — fall back to the first
    // visible encounter.
    setFocusedEncounter(requireReviewValue(renderedIndices[0]));
  } else {
    // Re-apply focus highlight (DOM was rebuilt) and refresh trace panel.
    setFocusedEncounter(state.focusedEncounterIdx);
  }
}

// One burst's controls, left of its photos. An encounter with one burst names
// its species and offers Reject in its header, so that burst's row repeats a
// control only when it would act on something else: a species the header does
// not show, or fewer photos than the header's button.
/** @param {ReviewEncounter} enc @param {number} ei @param {ReviewBurst} burst @param {number} bi @param {{burstIds: number[]; encounterIds: number[]; photoMap: Record<number,ReviewPhoto>; evidence: ReviewConflictEvidence; inScope: (photoId: number) => boolean}} visible */
function renderBurstControls(enc, ei, burst, bi, visible) {
  var soleBurst = enc.bursts.length === 1;
  var html = '<div class="burst-controls">';
  if (!soleBurst) html += '<span class="burst-label">B' + (bi + 1) + '</span>';
  if (!soleBurst || burstSpeciesDiffersFromEncounter(enc, burst)) {
    html += renderSpeciesWidget(enc, ei, 'burst', bi);
  }
  if (!burst.species_override && !soleBurst) {
    html += '<span class="burst-species-edit"' + renderedAction('click', 'toggleSpeciesDropdown', {enc: ei, burst: bi}) + '>&#9998;</span>';
  }
  html += renderBurstSpeciesConflict(enc, ei, burst, bi, visible.evidence, visible.inScope);
  if (!soleBurst || visible.burstIds.length !== visible.encounterIds.length) {
    html += renderGroupRejectButton('burst', ei, bi, visible.burstIds, visible.photoMap);
  }
  html += '<button class="detach-btn"' + renderedAction('click', 'detachBurst', {enc: ei, burst: bi}) + ' title="Detach burst">&times;</button>';
  return html + '</div>';
}

// Photo and burst counts for an encounter header. Under a Folder/Collection
// scope an encounter can be partly outside it; say so, since species
// confirmation still applies to the whole encounter or burst.
/** @param {ReviewEncounter} enc @param {Set<number> | null} scopeIds @param {(burst: ReviewBurst) => boolean} burstInScope */
function encounterScopeMeta(enc, scopeIds, burstInScope) {
  var photoTotal = enc.photo_count;
  var burstTotal = enc.burst_count;
  var photoLabel = photoTotal + (photoTotal === 1 ? ' photo' : ' photos');
  var burstLabel = burstTotal + (burstTotal === 1 ? ' burst' : ' bursts');
  var photosShown = scopeIds
    ? (enc.photo_ids || []).filter(function(pid) { return scopeIds.has(pid); }).length
    : photoTotal;
  if (!scopeIds || photosShown >= photoTotal) {
    return '<span>' + photoLabel + '</span>'
      + (burstTotal ? '<span>' + burstLabel + '</span>' : '');
  }
  var burstsShown = (enc.bursts || []).filter(burstInScope).length;
  var outside = photoTotal - photosShown;
  var title = outside + ' photo' + (outside === 1 ? ' in this encounter is' : 's in this encounter are')
    + ' outside the current scope and hidden. Species confirmation applies to the whole '
    + (burstTotal ? 'encounter or burst' : 'encounter') + ', including hidden photos.';
  var html = '<span class="encounter-scope-partial" title="' + escapeAttr(title) + '">'
    + photosShown + ' of ' + photoLabel + ' in scope</span>';
  if (burstTotal) html += '<span>' + burstsShown + ' of ' + burstLabel + '</span>';
  return html;
}

/** @param {ReviewPhoto} p @param {number | null} encIdx @param {number | null} [burstIdx] @param {ReviewConflict | null | undefined} [speciesConflict] */
function renderPhotoCard(p, encIdx, burstIdx, speciesConflict) {
  var label = (p.label || '').toLowerCase();
  var manualLabel = '';
  var visibleLabel;
  var visibleLabelClass = label;
  var hasQuality = hasQualityScore(p);
  var q = hasQuality ? Number(p.quality_composite) : null;
  var qPct = hasQuality ? Math.round(requireReviewValue(q) * 100) : 0;
  if (p.flag === 'flagged') {
    manualLabel = 'KEEP';
    visibleLabelClass = 'keep';
  } else if (p.flag === 'rejected') {
    manualLabel = 'REJECT';
    visibleLabelClass = 'reject';
  }
  visibleLabel = manualLabel || (state.showPhotoLabels ? (p.label || '') : '');
  var cardLabelClass = manualLabel ? visibleLabelClass : (state.showPhotoLabels ? label : '');
  var thumbUrl = thumbnailUrl(p);
  var html = '<div class="photo-card ' + cardLabelClass + '" data-photo-id="' + p.id + '">';
  html += '<img src="' + escapeAttr(thumbUrl) + '" loading="lazy" alt=""' + renderedAction('click', 'openInspect', {photo: p.id}) + '>';
  if (visibleLabel) html += '<span class="photo-label ' + visibleLabelClass + '">' + visibleLabel + '</span>';
  if (p.rarity_protected) html += '<span class="photo-rarity">protected</span>';
  if (p.is_species_representative) html += '<span class="photo-representative">Best of all time</span>';
  if (p.flag === 'flagged') html += '<span class="photo-flag-badge flag-flagged">P</span>';
  else if (p.flag === 'rejected') html += '<span class="photo-flag-badge flag-rejected">X</span>';
  if (encIdx != null && burstIdx != null) {
    html += '<button class="detach-btn"' + renderedAction('click', 'detachPhoto', {enc: encIdx, burst: burstIdx, photo: p.id, stop: true}) + ' title="Detach photo" style="position:absolute;top:2px;right:2px;">&times;</button>';
  }
  if (hasQuality) {
    html += '<div class="photo-score-bar"><div class="photo-score-fill" style="width:' + qPct + '%"></div></div>';
    html += '<div class="photo-info">' + escapeHtml(p.filename || '') + ' &middot; Q=' + requireReviewValue(q).toFixed(2) + '</div>';
  } else {
    html += '<div class="photo-info">' + escapeHtml(p.filename || '') + '</div>';
  }
  if (speciesConflict && speciesConflict.severity) {
    var conflictTitle = escapeAttr(speciesConflictTitle(speciesConflict));
    html += '<button class="species-conflict-badge photo-species-conflict ' + speciesConflict.severity +
      '" data-species-conflict="' + speciesConflict.severity + '"' +
      renderedAction('click', 'openInspect', {photo: p.id, stop: true}) + ' title="' + conflictTitle + '" aria-label="' + conflictTitle + '">';
    html += '<span aria-hidden="true">&#9888;</span><span class="species-conflict-label">' +
      escapeHtml(speciesConflict.alternativeSpecies) + ' ' +
      formatSpeciesConfidence(speciesConflict.alternativeSupport) + '</span></button>';
  }
  html += '</div>';
  return html;
}
