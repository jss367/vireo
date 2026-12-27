// Score formatting and the request parameters: scope (the tab's Library view, or the
// page's own folder, collection and year) and the filter controls.
// ES module.

import { libraryScope, readsLibraryView } from './library-view.js';
import { speciesNavigation, VireoTextSearch, VireoViewPreferences } from './shared.js';
import { WORKSPACE_SCOPE } from './state.js';

/** @param {number | null | undefined} v */
export function formatScore(v) {
  return v == null ? '—' : Number(v).toFixed(2);
}

/** @param {number | null | undefined} v */
export function formatPercent(v) {
  return v == null ? '' : (Number(v) * 100).toFixed(2).replace(/\.00$/, '') + '%';
}

/** @returns {{folder_id?: number, collection_id?: number, year?: string}} */
function pickerScope() {
  var picker = /** @type {HTMLSelectElement} */ (document.getElementById('folderSelect'));
  var value = picker.value;
  if (!picker.options.length) {
    var saved = initialFolder();
    if (typeof saved === 'string' && /^(?:collection:)?[1-9]\d*$/.test(saved)) value = saved;
  }
  var year = /** @type {HTMLSelectElement} */ (document.getElementById('yearSelect')).value;
  var dates = year ? {year} : {};
  if (!value || value === WORKSPACE_SCOPE) return dates;
  if (value.startsWith('collection:')) return { ...dates, collection_id: Number(value.slice('collection:'.length)) };
  return { ...dates, folder_id: Number(value) };
}

export function initialFolder() {
  const base = speciesNavigation.selection()?.base;
  if (!base) return VireoViewPreferences.read('vireo.highlights.folder');
  return base.collection_id ? 'collection:' + base.collection_id : String(base.folder_id || WORKSPACE_SCOPE);
}

export function highlightSpeciesScope() {
  const picker = pickerScope();
  const {rules, visual, description} = speciesNavigation.selection()?.base || {};
  const label = [picker.year, description || (rules ? 'Browse filters' : ''),
    visual ? 'Visual search' : ''].filter(Boolean).join(' · ');
  return {...picker, rules, visual, label, description};
}

/** The photos a request or a highlight write covers: the tab's Library view,
 * or the folder, collection, year and species the page's own controls name.
 * @returns {{folder_id?: number, collection_id?: number, year?: string, rules?: object[], visual?: object,
 *   library_view?: Record<string, any>}} */
export function selectedScope() {
  if (readsLibraryView()) {
    const library_view = libraryScope();
    return library_view ? {library_view} : {};
  }
  const picker = pickerScope();
  const {rules, visual} = speciesNavigation.selection()?.base || {};
  const choices = speciesNavigation.rules();
  const filters = rules ? [rules] : [];
  if (choices.length) filters.push({mode: 'all', rules: choices});
  return {...picker, rules: filters.length ? filters : undefined, visual: visual || undefined};
}

// Describe the set of photos the user just ordered.
export function selectedScopeName(scope = selectedScope()) {
  if (readsLibraryView()) return scope.library_view ? 'this photo view' : '';
  var name = scope.collection_id ? 'collection' : scope.folder_id ? 'folder' : '';
  var place = name ? 'this ' + name : '';
  const period = scope.year ? (place ? place + ' in ' : '') + scope.year : place;
  const view = speciesNavigation.selection();
  return [period, view?.places?.label, view?.dates?.label, view?.choice?.label].filter(Boolean).join(' · ');
}

// A choice in a folder or filtered view only ranks the highlights in that scope.
export function bestPhotoLabel(make = false) {
  const scope = selectedScope();
  const place = scope.collection_id ? 'this collection' : scope.folder_id ? 'this folder' : '';
  const target = scope.library_view ? 'this photo view'
    : [place, scope.rules || scope.visual ? 'this selection' : ''].filter(Boolean).join(' · ');
  const period = scope.year || (target ? '' : 'all time');
  return (make ? 'Make best' : 'Best') + (period ? ' of ' + period : '') + (target ? ' in ' + target : '');
}

/** @param {number} overCount @param {string} label */
export function topHighlightToast(overCount, label) {
  return label + ' set' + (overCount ? ', ahead of ' + overCount + ' other highlight' + (overCount === 1 ? '' : 's') : '');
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
  if (scope.library_view) params.set('library_view', JSON.stringify(scope.library_view));
  if (scope.rules) params.set('rules', JSON.stringify(scope.rules));
  if (scope.visual) params.set('visual', JSON.stringify(scope.visual));
  if (scope.year) params.set('year', scope.year);
  if (scope.collection_id != null) params.set('collection_id', String(scope.collection_id));
  else if (scope.folder_id != null) params.set('folder_id', String(scope.folder_id));
  else {
    params.set('scope', 'workspace');
    params.set('view', 'cards');
  }
  params.set('min_quality', (parseInt(/** @type {HTMLInputElement} */ (document.getElementById('qualitySlider')).value) / 100).toFixed(2));
  params.set('confidence_threshold', (parseInt(/** @type {HTMLInputElement} */ (document.getElementById('confidenceSlider')).value) / 100).toFixed(2));
  const confirmation = /** @type {HTMLSelectElement} */ (document.getElementById('confirmationFilter')).value;
  const choice = /** @type {HTMLSelectElement} */ (document.getElementById('highlightSelectionFilter')).value;
  params.set('confirmation', confirmation === 'life' ? 'confirmed' : confirmation || 'all');
  if (confirmation === 'life') params.set('species_only', '1');
  params.set('highlight_selection', choice === 'only' ? 'all' : choice || 'all');
  if (choice === 'only') params.set('chosen_only', '1');
  if (!/** @type {HTMLInputElement} */ (document.getElementById('includeUnidentified')).checked) params.set('hide_unidentified', '1');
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
