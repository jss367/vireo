// Rendering the analysis: the summary's decision stats and actions, and
// each species with its scene groups and photo cards.
// Buttons, species headers and cards name their action in
// `data-cull-action`; events.js handles the clicks.

import { cullCount, manualDecisionCount } from './decisions.js';
import { updateCullApplyButton } from './analysis.js';
import { cullCardHtml, cullFavoritesHtml, hasCullFilters, renderCullScope } from './favorites.js';
import { cullGroupsForSpecies, normalizeFocusedCullGroup } from './focus.js';
import { escapeAttr, escapeHtml } from './shared.js';
import { state } from './state.js';

/**
 * The photos the lightbox steps through when a card's View button opens
 * it: the card's scene group, keyed by species and group index. Rebuilt on
 * every render.
 *
 * @type {Map<string, {id: number, filename: string}[]>}
 */
var cullLightboxLists = new Map();

/** @param {number} si @param {number} pi */
export function cullLightboxPhotos(si, pi) {
  return cullLightboxLists.get(si + '_' + pi) || [];
}

function cullDecisionStatsHtml() {
  var data = /** @type {CullData} */ (state.cullData);
  var html = '';
  var pinned = data.pinned_count || 0;
  if (pinned) {
    html += '<div class="summary-stat" title="Decisions you made by hand. ' +
      'Recomputing keeps them exactly as they are; Apply writes them to the photos.">' +
      '<div class="num" style="color:var(--text-primary);">' + pinned + '</div>' +
      '<div class="label">Pinned by you</div></div>';
  }
  var confirmed = data.confirmed_count || 0;
  if (confirmed) {
    html += '<div class="summary-stat" title="Photos already flagged by a previous Apply. ' +
      'Their saved flag is shown instead of the fresh suggestion.">' +
      '<div class="num" style="color:var(--text-secondary);">' + confirmed + '</div>' +
      '<div class="label">Already applied</div></div>';
  }
  return html;
}

// Photos showing more than one species are listed under each, so the
// species' photo counts can add up to more than the Photos total.
function cullMultiSpeciesStatHtml() {
  var multi = /** @type {CullData} */ (state.cullData).multi_species_photos || 0;
  if (!multi) return '';
  return '<div class="summary-stat" title="These photos show more than one species and are listed under each. ' +
    'The Photos, Favorites, Undecided and Reject totals count each photo once.">' +
    '<div class="num" style="color:var(--text-secondary);">' + multi + '</div>' +
    '<div class="label">Under 2+ species</div></div>';
}

function cullDecisionActionsHtml() {
  var buttons = [];
  var pinnedTotal = manualDecisionCount();
  if (pinnedTotal) {
    var offscreen = /** @type {CullData} */ (state.cullData).pinned_offscreen || 0;
    var label = 'Clear ' + pinnedTotal + ' pinned';
    var title = 'Drop your manual decisions and go back to what the analysis suggests.';
    if (offscreen) {
      title += ' ' + offscreen + ' of them are on photos outside this view.';
    }
    buttons.push('<button class="summary-link" title="' + escapeAttr(title) +
      '" data-cull-action="clear-pinned">' + escapeHtml(label) + '</button>');
  }
  if (!buttons.length) return '';
  return '<div class="summary-actions">' + buttons.join('') + '</div>';
}

/** @param {CullData} data */
function cullSuggestionsHtml(data) {
  const picks = data.proposed_picks || 0;
  const rejects = data.proposed_rejects || 0;
  if (!picks && !rejects) return '';
  const parts = [];
  if (picks) parts.push(cullCount(picks, 'favorite'));
  if (rejects) parts.push(cullCount(rejects, 'reject'));
  return '<div class="cull-suggestions"><strong>Suggestions</strong> ' + parts.join(' · ') +
    ' <button class="summary-link" data-cull-action="accept-suggestions">Accept ' +
    cullCount(picks + rejects, 'suggestion') + '</button>' +
    '<span>Review individually or accept together. Apply saves your choices.</span></div>';
}

export function renderCulling() {
  if (!state.cullData || !state.cullData.species_groups || state.cullData.species_groups.length === 0) {
    /** @type {HTMLElement} */ (document.getElementById('cullSummary')).style.display = 'none';
    /** @type {HTMLButtonElement} */ (document.getElementById('applyBtn')).style.display = 'none';
    /** @type {HTMLElement} */ (document.getElementById('cullContent')).innerHTML =
      '<div class="cull-empty">' + (state.cullSourceResults && hasCullFilters() ? 'No photos match these species and dates. Try changing the filters.' : 'Choose Analyze for Culling above to compare similar photos and pick keepers.') + '</div>';
    renderCullScope();
    state.focusedCullGroup = { speciesIdx: null, groupIdx: null };
    return;
  }
  if (Object.keys(state.expandedSpecies).length === 0 && state.cullData.species_groups.length > 0) {
    state.expandedSpecies[0] = true;
  }
  normalizeFocusedCullGroup();
  renderCullScope();
  /** @type {Record<number, CullSourcePhoto>} */
  var rawPhotoMap = {};
  (state.pipelineResults && state.pipelineResults.photos || []).forEach(function(p) { rawPhotoMap[p.id] = p; });

  // Summary bar
  var summaryHtml = '<div class="summary-bar">' +
    '<div class="summary-stat"><div class="num">' + state.cullData.total_photos + '</div><div class="label">Photos</div></div>' +
    '<div class="summary-stat"><div class="num" style="color:var(--accent);">' + state.cullData.suggested_keepers + '</div><div class="label">Favorites</div></div>' +
    '<div class="summary-stat"><div class="num" style="color:var(--warning);">' + (state.cullData.suggested_reviews || 0) + '</div><div class="label">Undecided</div></div>' +
    '<div class="summary-stat"><div class="num" style="color:var(--danger);">' + state.cullData.suggested_rejects + '</div><div class="label">Reject</div></div>' +
    '<div class="summary-stat"><div class="num">' + state.cullData.species_groups.length + '</div><div class="label">Species</div></div>' +
    cullMultiSpeciesStatHtml() +
    cullDecisionStatsHtml() +
    cullDecisionActionsHtml() +
    '<button class="summary-link" id="cullReviewRejected" data-cull-action="review-rejected"' +
      (state.cullData.suggested_rejects ? '' : ' disabled') + '>Review rejected (' + state.cullData.suggested_rejects + ')</button>' +
  '</div>' + cullSuggestionsHtml(state.cullData);
  /** @type {HTMLElement} */ (document.getElementById('cullSummary')).innerHTML = summaryHtml;
  /** @type {HTMLElement} */ (document.getElementById('cullSummary')).style.display = '';
  /** @type {HTMLButtonElement} */ (document.getElementById('applyBtn')).style.display = '';
  updateCullApplyButton();

  // Species groups
  cullLightboxLists.clear();
  var html = '';
  state.cullData.species_groups.forEach(function(sg, si) {
    var keepCount = sg.keepers;
    var reviewCount = sg.reviews || 0;
    var rejectCount = sg.rejects;

    html += '<div class="species-section">';
    html += '<div class="species-header" data-cull-action="toggle-species" data-cull-species="' + si + '">';
    html += '<span class="species-name">' + escapeHtml(sg.species) + '</span>';
    html += '<span class="species-stats">' + cullCount(sg.photo_count, 'photo') + ' &middot; ';
    html += '<span class="species-keep">' + cullCount(keepCount, 'favorite') + '</span> &middot; ';
    html += '<span style="color:var(--warning);">' + reviewCount + ' undecided</span> &middot; ';
    html += '<span class="species-reject">' + rejectCount + ' reject</span>';
    html += '</span></div>';

    var isExpanded = state.expandedSpecies[si];
    html += '<div class="species-body" id="speciesBody' + si + '" style="display:' + (isExpanded ? '' : 'none') + ';">';

    var groups = cullGroupsForSpecies(sg);
    html += cullFavoritesHtml(sg, si);
    html += '<div class="cull-remaining-heading">Remaining photos <span class="cull-hint">Add a favorite, keep undecided, or reject.</span></div>';
    groups.forEach(function(pg, /** @type {number} */ pi) {
      var groupFocused = state.focusedCullGroup.speciesIdx === si && state.focusedCullGroup.groupIdx === pi;
      html += '<div class="pose-group' + (groupFocused ? ' focused' : '') + '" data-species-index="' + si + '" data-group-index="' + pi + '">';
      var groupLabel = pg.label || ('Scene ' + (pi + 1) + ' (' + cullCount(pg.photos.length, 'photo') + ')');
      html += '<div class="pose-label">' + escapeHtml(groupLabel) + '</div>';

      cullLightboxLists.set(si + '_' + pi, pg.photos.map(function(p) { return rawPhotoMap[p.photo_id] || {id: p.photo_id, filename: p.filename || ''}; }));

      html += '<div class="pose-strip">';
      var remaining = pg.photos.filter(function(p) { return !p.favorite; });
      remaining.forEach(function(photo) { html += cullCardHtml(photo, si, pi, false); });
      if (!remaining.length) html += '<p class="cull-hint">All photos in this encounter are in Favorites above.</p>';
      html += '</div></div>';
    });

    html += '</div></div>';
  });

  /** @type {HTMLElement} */ (document.getElementById('cullContent')).innerHTML = html;

}
