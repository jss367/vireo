// Page startup: the module the template loads. Reads what the URL asks for,
// builds the map and its legend, binds the page's listeners, and starts the
// filter bar, whose first answer triggers the first load.

import { bindClusterPreview } from './cluster-preview.js';
import { bindBrokenImages } from './images.js';
import { createMap } from './leaflet-map.js';
import { addLegend } from './legend.js';
import { loadPhotos } from './loading.js';
import { mapSelectionScopeLabel, readMapSelectionIds } from './selection.js';
import { filterBar } from './shared.js';
import { bindSidebarScroll } from './sidebar.js';
import { state } from './state.js';

/** The photo a Browse "View on Map" deep link (`?photo_id=`) names, if any. */
function requestedPhotoIdFromUrl() {
  var raw = new URLSearchParams(window.location.search).get('photo_id');
  if (!raw) return null;
  var parsed = parseInt(raw, 10);
  return isNaN(parsed) ? null : parsed;
}

state.requestedPhotoId = requestedPhotoIdFromUrl();
state.selectionIds = readMapSelectionIds();

createMap();
addLegend();
bindBrokenImages();
bindSidebarScroll();
bindClusterPreview();

/* ── Universal filter bar ── */
// The first load waits for the filter bar to restore its rules, and runs
// even when the bar fails to start.
document.addEventListener('DOMContentLoaded', function() {
  var filter = /** @type {MapFilterController} */ (filterBar());
  filter.init({
    page: 'map',
    root: document.getElementById('vireoFilterBar'),
    scopeLabel: mapSelectionScopeLabel() || 'Map · Plottable locations',
    onChange: loadPhotos,
  }).then(loadPhotos).catch(function() { loadPhotos(); });
});
