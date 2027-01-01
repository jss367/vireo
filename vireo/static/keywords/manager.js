import { bindKeywordBulkApply, deleteSelectedKeywords } from './bulk.js';
import { bindKeywordContextMenu } from './context-menu.js';
import {
  bindKeywordFilterButtons, bindKeywordRecordToggles, bindKeywordSearch, bindKeywordSorting,
} from './filters.js';
import { bindDoubleNames, resetDoubleNames } from './double-names.js';
import { bindLinkPlaceControls } from './link-place.js';
import { bindLocationReview } from './location-review.js';
import { bindMergeDialog } from './merge-dialog.js';
import { bindMergeFieldDelegates } from './merge-fields.js';
import { mergeDialog } from './merge-state.js';
import { bindKeywordRename } from './rename.js';
import { render } from './render.js';
import { bindKeywordSelection } from './selection.js';
import { bindKeywordTypeBadges, closeDropdown } from './type-dropdown.js';
import { openExternalLink, VireoTextSearch } from './shared.js';

import { bindPlaceEditor } from './place-editor.js';
import { state } from './state.js';
import { loadKeywords } from './loading.js';

let bound = false;
/** @param {ShowKeywordPhotos} [showPhotos] */
export function bindManager(showPhotos) {
  if (bound) return;
  bound = true;
  bindPlaceEditor();
  bindKeywordRecordToggles();
  bindLocationReview();
  bindDoubleNames();
  bindKeywordSearch();
  // The search option buttons.
  /** @type {HTMLButtonElement} */ (document.getElementById('kwSearchMatchCaseBtn')).addEventListener('click', function() {
    VireoTextSearch.toggle('kwSearch', 'match_case', render);
  });
  /** @type {HTMLButtonElement} */ (document.getElementById('kwSearchWholeWordBtn')).addEventListener('click', function() {
    VireoTextSearch.toggle('kwSearch', 'whole_word', render);
  });
  bindKeywordFilterButtons();
  bindKeywordSorting();
  bindKeywordSelection();
  bindMergeFieldDelegates();
  bindMergeDialog();
  // The merge dialog's OpenStreetMap links (merge-helpers.js) open externally.
  mergeDialog.addEventListener('click', function(event) {
    const link = event.target instanceof Element && event.target.closest('a[data-external-link]');
    if (link) openExternalLink(event, /** @type {HTMLAnchorElement} */ (link).href);
  });
  bindKeywordTypeBadges();
  document.addEventListener('click', closeDropdown);
  bindKeywordRename();
  bindKeywordBulkApply();
  /** @type {HTMLButtonElement} */ (document.getElementById('kwBulkDelete')).addEventListener('click', deleteSelectedKeywords);
  bindKeywordContextMenu(showPhotos);
  bindLinkPlaceControls();
}

/** @param {string} name @param {ShowKeywordPhotos} showPhotos */
export async function showManager(name, showPhotos) {
  bindManager(showPhotos);
  state.selectedIds.clear();
  state.allKeywords = [];
  state.identityGroups = [];
  render();
  for (const id of ['kwTypeResult', 'kwLocationMatches']) document.getElementById(id)?.replaceChildren();
  const empty = /** @type {HTMLElement} */ (document.getElementById('kwEmpty'));
  empty.textContent = 'Loading keywords…';
  state.searchTerm = name;
  state.filterType = 'all';
  const search = /** @type {HTMLInputElement} */ (document.getElementById('kwSearch'));
  search.value = name;
  for (const btn of document.querySelectorAll('.kw-filter-btn')) {
    btn.classList.toggle('active', btn.getAttribute('data-type') === 'all');
  }
  const review = document.getElementById('kwLocationReview');
  if (review) review.hidden = true;
  resetDoubleNames();
  search.focus();
  search.select();
  await loadKeywords();
}
