// The collection picker that scopes the analysis, and the slider defaults
// from the pipeline config.

import { recomputeCulling } from './favorites.js';
import { applyGroupingDefaults, applyScoringDefaults } from './settings.js';
import { safeFetch, VireoPipelineConfig } from './shared.js';
import { state } from './state.js';

export async function loadCollections() {
  const requested = new URLSearchParams(location.search).get('collection_id');
  if (requested) {
    if (!/^[1-9][0-9]*$/.test(requested)) throw new Error('Invalid culling collection');
    state.selectedCollectionId = Number(requested);
    /** @type {HTMLElement} */ (document.getElementById('cullFilters')).hidden = true;
    document.getElementById('cullFiltersBtn')?.setAttribute('aria-expanded', 'false');
  }
  try {
    var options = /** @type {{collections: {id: number, name: string, degraded: boolean, has_visual: boolean}[]}} */ (
      await safeFetch('/api/dashboard/options'));
    var sel = /** @type {HTMLSelectElement} */ (document.getElementById('cullCollection'));
    options.collections.forEach(function(c) {
      var opt = document.createElement('option');
      opt.value = String(c.id);
      opt.textContent = c.name;
      // degraded means the picker couldn't resolve this collection's
      // rules — scoping the cull to it would just 400 the downstream /photos
      // fetch. Show it disabled so the state is visible instead of offering
      // a source that can't run.
      if (c.degraded) {
        opt.disabled = true;
        opt.textContent = c.name + ' (unavailable — edit rules to fix)';
        opt.title = "This collection's rules could not be resolved. Edit it in Browse to make it usable.";
      } else if (c.has_visual) {
        // Cull consumes the collection via get_collection_photos, which
        // is rules-only — picking a visual collection here would silently
        // scope the analysis to every metadata match. The regroup-live
        // endpoint 400s visual collections; disable the option so the
        // user sees why up front.
        opt.disabled = true;
        opt.textContent = c.name + ' (visual — open in Browse)';
        opt.title = 'Visual collections can only be used from Browse, where the filter bar resolves the visual-search clause.';
      }
      sel.appendChild(opt);
    });
    if (requested) {
      sel.value = requested;
      if (sel.value !== requested) sel.add(new Option('Collection unavailable', requested, true, true));
    }
    sel.addEventListener('change', onCullCollectionChange);
  } catch(e) { /* safeFetch shows the error. */ }
}

async function onCullCollectionChange() {
  var val = /** @type {HTMLSelectElement} */ (document.getElementById('cullCollection')).value;
  var parsed = val ? parseInt(val, 10) : NaN;
  state.selectedCollectionId = isFinite(parsed) ? parsed : null;
  state.cullView = 'all';
  state.expandedSpecies = {};
  // Re-run analysis whenever the scope changes so KEEP/REVIEW/REJECT
  // labels are computed against the selected collection's photos only.
  // Filtering the existing library-wide results client-side would
  // leave the labels influenced by photos outside the collection.
  if (state.pipelineResults || state.cullSourceResults) {
    state.cullScopeFailed = true;
    recomputeCulling('/api/pipeline/regroup-live', 'Analysis complete', true);
  }
}

export async function loadPipelineSliderDefaults() {
  try {
    var cfg = await safeFetch('/api/config', {}, { toast: false });
    var defaults = VireoPipelineConfig.buildSliderDefaults(cfg);
    state.scoringDefaults = defaults.scoring;
    state.groupingDefaults = defaults.grouping;
  } catch(e) {
    console.warn('Could not load processing settings:', e);
    var fallback = VireoPipelineConfig.buildSliderDefaults();
    state.scoringDefaults = fallback.scoring;
    state.groupingDefaults = fallback.grouping;
  }
  applyScoringDefaults();
  applyGroupingDefaults();
}
