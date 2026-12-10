// Page startup: the module the template loads. Registers the undo/redo page
// hooks, binds the template's data-cull-on controls, the delegated listeners
// on rendered markup and the group-focus arrow keys, and loads the page.

import { applyCulling } from './actions.js';
import { loadCullingResults, runCulling, toggleCullSettings } from './analysis.js';
import { loadCollections, loadPipelineSliderDefaults } from './collections.js';
import { bindCullRenderedMarkup } from './events.js';
import {
  clearCullFilters, clearCullSpecies, closeCullRejected, deleteCullRejected, initializeCullFavorites,
  onCullScopeChange, renderCullSpeciesOptions,
} from './favorites.js';
import { cullKeyTargetIsEditable, moveFocusedCullGroup } from './focus.js';
import { cullAfterHistoryChange, cullBeforeHistoryChange } from './history.js';
import { bindCullInspection } from './inspection.js';
import { closeCullOrphans, loadCullOrphans, reviewCullOrphans } from './keepers.js';
import {
  onGroupingChange, onScoringChange, resetGroupingDefaults, resetScoringDefaults, saveGroupingDefaults,
} from './settings.js';
import { bindBrowseCompareControls, registerPageHooks } from './shared.js';
import { state } from './state.js';

registerPageHooks({
  beforeHistoryChange: cullBeforeHistoryChange,
  afterHistoryChange: cullAfterHistoryChange,
});

/**
 * The template's controls name their handlers in
 * `data-cull-on="event:name"` instead of inline on*= attributes; an unknown
 * name throws so a typo fails loudly. Each handler gets the bound element,
 * which the sliders need.
 *
 * @type {Record<string, (element: HTMLElement) => unknown>}
 */
const CULL_HANDLERS = {
  renderCullSpeciesOptions: function() { renderCullSpeciesOptions(); },
  clearCullSpecies: function() { clearCullSpecies(); },
  onCullScopeChange: function() { onCullScopeChange(); },
  clearCullFilters: function() { clearCullFilters(); },
  runCulling: function() { return runCulling(); },
  toggleCullSettings: function() { toggleCullSettings(); },
  applyCulling: function() { return applyCulling(); },
  onScoringChange: function(el) { onScoringChange(/** @type {HTMLInputElement} */ (el)); },
  onGroupingChange: function(el) { onGroupingChange(/** @type {HTMLInputElement} */ (el)); },
  resetScoringDefaults: function() { resetScoringDefaults(); },
  resetGroupingDefaults: function() { resetGroupingDefaults(); },
  saveGroupingDefaults: function() { saveGroupingDefaults(); },
  closeCullRejected: function() { closeCullRejected(); },
  deleteCullRejected: function() { return deleteCullRejected(); },
  reviewCullOrphans: function() { reviewCullOrphans(); },
  closeCullOrphans: function() { closeCullOrphans(); },
};

function bindCullMarkup() {
  document.querySelectorAll('[data-cull-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.cullOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = CULL_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Cull handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function() { handler(el); });
    });
  });
}

bindCullInspection();
bindBrowseCompareControls(function() { return state.browseCompare; });
bindCullMarkup();
bindCullRenderedMarkup();

// Left/Right move the focused scene group.
document.addEventListener('keydown', function(e) {
  if (e.defaultPrevented) return;
  if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
  if (e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return;
  if (cullKeyTargetIsEditable(e.target)) return;
  if (document.querySelector('.lightbox-overlay.active, .pipeline-overlay.active, .similar-overlay.active, .modal-overlay.open, .grm-overlay.open, .inspect-overlay.open, .shortcuts-overlay.open, .help-overlay.active, .report-overlay.active, .browse-compare-overlay.active, #deleteModal.open, #cullRejectedDialog[open]')) return;
  if (moveFocusedCullGroup(e.key === 'ArrowRight' ? 1 : -1)) {
    e.preventDefault();
  }
});

// The first requests and the comparison setup run on DOMContentLoaded, after
// the listeners the navbar registered for it.
document.addEventListener('DOMContentLoaded', async function() {
  var defaultsReady = loadPipelineSliderDefaults();
  await Promise.all([loadCollections(), loadCullingResults(defaultsReady)]);
  await loadCullOrphans();
});
document.addEventListener('DOMContentLoaded', function() { initializeCullFavorites(); });
