// Rendering the analysis: the summary's decision stats and actions, and
// each species with its scene groups and photo cards.
// Buttons, species headers and cards name their action in
// `data-cull-action`; events.js handles the clicks.

import { cullCount, manualDecisionCount } from './decisions.js';
import { updateCullApplyButton } from './analysis.js';
import { cullCardHtml, cullFavoritesHtml, hasCullFilters, renderCullCompareBadges, renderCullScope } from './favorites.js';
import { cullCandidateVisible, cullGroupsForSpecies, normalizeFocusedCullGroup } from './focus.js';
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
    html += '<div class="summary-stat" title="Decisions you made by hand. Saving writes these choices to the catalog.">' +
      '<div class="num" style="color:var(--text-primary);">' + pinned + '</div>' +
      '<div class="label">Pinned by you</div></div>';
  }
  var confirmed = data.confirmed_count || 0;
  if (confirmed) {
    html += '<div class="summary-stat" title="Photos with saved flags. The saved flag takes priority over new suggestions.">' +
      '<div class="num" style="color:var(--text-secondary);">' + confirmed + '</div>' +
      '<div class="label">Already saved</div></div>';
  }
  return html;
}

// Photos showing more than one species are listed under each, so the
// species' photo counts can add up to more than the Photos total.
function cullMultiSpeciesStatHtml() {
  var multi = /** @type {CullData} */ (state.cullData).multi_species_photos || 0;
  if (!multi) return '';
  return '<div class="summary-stat" title="These photos show more than one species and are listed under each. ' +
    'The review totals count each photo once.">' +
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

/** @param {typeof state.cullView} view @param {string} label @param {number} count */
function viewButton(view, label, count) {
  return '<button data-cull-action="view-queue" data-view="' + view + '" aria-pressed="' +
    (state.cullView === view) + '">' + label + ' <span>' + count + '</span></button>';
}

/** @param {CullData} data */
function cullSummaryHtml(data) {
  const picks = data.proposed_picks || 0;
  const rejects = data.proposed_rejects || 0;
  const accepted = (data.suggested_rejects || 0) - rejects;
  const view = state.cullView;
  const pending = data.pending_count || 0;
  const review = view === 'all' && rejects > 0 && !pending;
  const acceptCount = view === 'review' ? 0 : view === 'keep' ? picks : view === 'suggested' ? rejects : picks + rejects;
  const acceptLabel = view === 'keep' ? 'pick' : view === 'suggested' ? 'reject' : 'suggestion';
  const primary = pending ? 'btn btn-secondary' : 'btn btn-primary';
  const actions = [];
  if (review) {
    actions.push('<button class="' + primary + '" data-cull-action="view-queue" data-view="suggested">Review suggested rejects</button>');
  }
  if (acceptCount) {
    actions.unshift('<button class="' + (review ? 'summary-link' : primary) + '" data-cull-action="accept-suggestions">Accept ' +
      cullCount(acceptCount, acceptLabel) + '</button>');
  }
  if (accepted) {
    actions.push('<button class="summary-link" id="cullReviewRejected" data-cull-action="review-rejected">Review rejected (' + accepted + ')</button>');
  }
  const stats = cullMultiSpeciesStatHtml() + cullDecisionStatsHtml() + cullDecisionActionsHtml();
  return '<div class="summary-bar" role="group" aria-label="Review photos">' +
    viewButton('all', 'All photos', data.total_photos) +
    viewButton('keep', 'Keepers', data.suggested_keepers || 0) +
    (rejects || view === 'suggested' ? viewButton('suggested', 'Suggested rejects', rejects) : '') +
    viewButton('review', 'Undecided', data.suggested_reviews || 0) + '</div>' +
    actions.join('') +
    (stats ? '<div class="cull-stats">' + stats + '</div>' : '');
}

/** @param {CullSpeciesGroup} sg @param {number} si @param {boolean} expanded */
function speciesHeader(sg, si, expanded) {
  return '<button class="species-header" aria-expanded="' + expanded + '" aria-controls="speciesBody' + si +
    '" data-cull-action="toggle-species" data-cull-species="' + si + '">' +
    '<span class="species-name">' + escapeHtml(sg.species) + '</span>' +
    '<span class="species-stats">' + cullCount(sg.photo_count, 'photo') + ' · ' + cullCount(sg.keepers, 'keeper') +
    ' · ' + (sg.reviews || 0) + ' undecided · ' + cullCount(sg.rejects, 'reject') + '</span></button>';
}

/** @param {CullSpeciesGroup} sg @param {number} si */
function remainingGrid(sg, si) {
  if (state.cullView === 'keep') return '';
  const grouped = state.groupByEncounter;
  let html = grouped ? '' : '<div class="pose-strip">';
  cullGroupsForSpecies(sg).forEach(function(group, pi) {
    const remaining = group.photos.filter(cullCandidateVisible);
    if (grouped) {
      if (!remaining.length && state.cullView !== 'all') return;
      const focused = state.focusedCullGroup.speciesIdx === si && state.focusedCullGroup.groupIdx === pi;
      html += '<div class="pose-group' + (focused ? ' focused' : '') + '" data-species-index="' + si + '" data-group-index="' + pi + '">' +
        '<div class="pose-label">' + escapeHtml(group.label || 'Encounter ' + (pi + 1)) + '</div><div class="pose-strip">';
    }
    remaining.forEach(function(photo) { html += cullCardHtml(photo, si, pi, false); });
    if (grouped && !remaining.length) html += '<p class="cull-hint">All photos in this encounter are keepers.</p>';
    if (grouped) html += '</div></div>';
  });
  return html + (grouped ? '' : '</div>');
}

/** @param {CullData} data */
function speciesSections(data) {
  const raw = new Map((state.pipelineResults?.photos || []).map(p => [p.id, p]));
  let html = '';
  const single = data.species_groups.length === 1;
  const view = state.cullView;
  data.species_groups.forEach(function(sg, si) {
    const groups = cullGroupsForSpecies(sg);
    const visible = groups.some(g => g.photos.some(cullCandidateVisible));
    if (view === 'keep' ? !sg.keepers : view !== 'all' && !visible) return;
    groups.forEach(function(group, pi) {
      cullLightboxLists.set(si + '_' + pi, group.photos.map(p => raw.get(p.photo_id) || {id: p.photo_id, filename: p.filename || ''}));
    });
    const expanded = single || (state.expandedSpecies[si] ?? !html);
    state.expandedSpecies[si] = expanded;
    html += '<section class="species-section">';
    if (!single) html += speciesHeader(sg, si, expanded);
    html += '<div class="species-body" id="speciesBody' + si + '" style="display:' + (expanded ? '' : 'none') + ';">';
    const favorites = cullFavoritesHtml(sg, si);
    const showEmpty = view === 'all' && !sg.keepers;
    if (!showEmpty) html += favorites;
    if (visible || (view === 'all' && state.groupByEncounter)) {
      const heading = view === 'suggested' ? 'Suggested rejects' : view === 'review' ? 'Undecided' : 'Remaining photos';
      html += '<div class="cull-remaining-heading">' + (showEmpty ? favorites : '<h2>' + heading + '</h2>') +
        '<button class="summary-link" data-cull-action="group" aria-pressed="' + state.groupByEncounter + '">' +
        (state.groupByEncounter ? '✓ ' : '') + 'Group by encounter</button></div>' + remainingGrid(sg, si);
    }
    html += '</div></section>';
  });
  if (html) return html;
  const message = view === 'suggested' ? 'All suggested rejects reviewed.' :
    view === 'review' ? 'No undecided photos left.' : 'No keepers yet.';
  return '<div class="cull-empty">' + message + ' <button class="summary-link" data-cull-action="view-queue" data-view="all">Show all photos</button></div>';
}

export function renderCulling() {
  const data = state.cullData;
  const toolbar = /** @type {HTMLElement} */ (document.getElementById('cullToolbar'));
  const content = /** @type {HTMLElement} */ (document.getElementById('cullContent'));
  cullLightboxLists.clear();
  renderCullScope();
  renderCullCompareBadges();
  normalizeFocusedCullGroup();
  toolbar.hidden = !data?.species_groups?.length;
  if (!data?.species_groups?.length) {
    content.innerHTML = '<div class="cull-empty">' + (state.cullSourceResults && hasCullFilters()
      ? 'No photos match these species and dates. Try changing the filters.'
      : 'No photos available for this review. Check the selection or analyze again.') + '</div>';
    updateCullApplyButton();
    return;
  }
  /** @type {HTMLElement} */ (document.getElementById('cullSummary')).innerHTML = cullSummaryHtml(data);
  content.innerHTML = speciesSections(data);
  updateCullApplyButton();
}
