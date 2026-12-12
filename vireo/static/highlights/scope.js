// Score formatting and the request parameters: scope (workspace, folder or collection)
// and the filter controls.
// ES module.

import { VireoTextSearch, VireoViewPreferences } from './shared.js';
import { WORKSPACE_SCOPE } from './state.js';

/** @param {number | null | undefined} v */
export function formatScore(v) {
  return v == null ? '—' : Number(v).toFixed(2);
}

/** @param {number | null | undefined} v */
export function formatPercent(v) {
  return v == null ? '' : Math.round(Number(v) * 100) + '%';
}

/** @returns {{folder_id?: number, collection_id?: number, year?: string}} */
export function selectedScope() {
  var picker = /** @type {HTMLSelectElement} */ (document.getElementById('folderSelect'));
  var value = picker.value;
  if (!picker.options.length) {
    var saved = VireoViewPreferences.read('vireo.highlights.folder');
    if (typeof saved === 'string' && /^(?:collection:)?[1-9]\d*$/.test(saved)) value = saved;
  }
  var year = /** @type {HTMLSelectElement} */ (document.getElementById('yearSelect')).value;
  var dates = year ? {year} : {};
  if (!value || value === WORKSPACE_SCOPE) return dates;
  if (value.startsWith('collection:')) return { ...dates, collection_id: Number(value.slice('collection:'.length)) };
  return { ...dates, folder_id: Number(value) };
}

// Describe the set of photos the user just ordered.
export function selectedScopeName(scope = selectedScope()) {
  var name = scope.collection_id ? 'collection' : scope.folder_id ? 'folder' : '';
  var place = name ? 'this ' + name : '';
  return scope.year ? (place ? place + ' in ' : '') + scope.year : place;
}

// What a "make top highlight" click just claimed: how many other highlights
// of the species the photo was placed ahead of, and within what.
/** @param {number} overCount @param {string} scopeName */
export function topHighlightToast(overCount, scopeName) {
  if (!overCount) return 'Top highlight set' + (scopeName ? ' for ' + scopeName : '');
  return 'Top highlight set, ahead of ' + overCount + ' other highlight'
    + (overCount === 1 ? '' : 's') + (scopeName ? ' in ' + scopeName : '');
}

// What adding a highlight just claimed: it goes after the highlights the
// page was showing, and says nothing about the ones outside that scope.
/** @param {{added?: boolean, after?: number[]} | null | undefined} result @param {string} scopeName */
export function addedHighlightToast(result, scopeName) {
  if (result && result.added === false) return 'Already a highlight';
  var afterCount = result && result.after ? result.after.length : 0;
  if (!afterCount) return 'Added to Highlights';
  return 'Added to Highlights, after the other highlights' + (scopeName ? ' in ' + scopeName : '');
}

export function requestScopeParams() {
  var params = new URLSearchParams();
  var scope = selectedScope();
  if (scope.year) params.set('year', scope.year);
  if (scope.collection_id != null) params.set('collection_id', String(scope.collection_id));
  else if (scope.folder_id != null) params.set('folder_id', String(scope.folder_id));
  else {
    params.set('scope', 'workspace');
    params.set('view', 'cards');
  }
  params.set('min_quality', (parseInt(/** @type {HTMLInputElement} */ (document.getElementById('qualitySlider')).value) / 100).toFixed(2));
  params.set('confidence_threshold', (parseInt(/** @type {HTMLInputElement} */ (document.getElementById('confidenceSlider')).value) / 100).toFixed(2));
  params.set('confirmation', /** @type {HTMLSelectElement} */ (document.getElementById('confirmationFilter')).value || 'all');
  params.set('highlight_selection', /** @type {HTMLSelectElement} */ (document.getElementById('highlightSelectionFilter')).value || 'all');
  return params;
}

/** @param {URLSearchParams} params */
export function appendHighlightFilterParams(params) {
  var search = /** @type {HTMLInputElement} */ (document.getElementById('highlightSearch')).value.trim();
  var speciesSearch = /** @type {HTMLInputElement} */ (document.getElementById('speciesSearch')).value.trim();
  if (search) {
    params.set('q', search);
    VireoTextSearch.appendParams(
      params,
      VireoTextSearch.readOptions('highlightSearch'),
      'q_match_case',
      'q_whole_word'
    );
  }
  if (speciesSearch) {
    params.set('species', speciesSearch);
    VireoTextSearch.appendParams(
      params,
      VireoTextSearch.readOptions('highlightSpecies'),
      'species_match_case',
      'species_whole_word'
    );
  }
}

export function highlightsScopeParams() {
  var params = requestScopeParams();
  appendHighlightFilterParams(params);
  return params;
}
