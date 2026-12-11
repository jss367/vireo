/* Loading the photos the map shows: one /api/photos/geo request for the
   filter bar's rules (or the Browse selection, or a deep link's photo), then
   the markers, the sidebar, the legend and the status line from its answer. */

import { hideUnplottableFocusNotice, showUnplottableFocusNotice } from './focus.js';
import { mapView, markerGroup } from './leaflet-map.js';
import { updateLegend } from './legend.js';
import { renderPhotoMarkers } from './markers.js';
import { fetchMapSelection } from './selection.js';
import { filterBar, safeFetch } from './shared.js';
import { openPhotoMarker, renderSidebar } from './sidebar.js';
import { assignSpeciesColors } from './species.js';
import { state } from './state.js';
import { mapStatusHtml } from './status.js';

/* Every call bumps `state.loadPhotosEpoch`, and a response whose epoch is no
 * longer current is dropped. Fast rule edits or a slow visual query followed
 * by another filter change can otherwise let an earlier ``/api/photos/geo``
 * resolve after a newer one and overwrite the markers/sidebar/total with
 * stale data while the filter chips show the current rules. */
export async function loadPhotos() {
  var myEpoch = ++state.loadPhotosEpoch;
  var focusPhotoId = state.requestedPhotoId;
  state.requestedPhotoId = null;
  var params = new URLSearchParams();
  /** @type {unknown} */
  var rules = null;
  /** @type {unknown} */
  var visual = null;
  var filter = filterBar();
  // When the user follows a Browse "View on Map" deep link (``?photo_id=``),
  // skip any restored/persisted filter rules for this one load — otherwise a
  // saved rule that excludes the requested photo silently hides its marker
  // and the page reports "No map location found" even though the photo is
  // plottable. The filter chips stay on-screen and reapply on the next
  // filter-driven reload; only this focus-triggered request is unfiltered.
  if (focusPhotoId === null && filter && filter.getRules) {
    var filterRules = filter.getRules();
    var count = Array.isArray(filterRules) ? filterRules.length : (filterRules.rules || []).length;
    rules = count ? filterRules : null;
    if (rules) params.set('rules', JSON.stringify(rules));
    visual = filter.getVisual ? filter.getVisual() : null;
    if (visual) params.set('visual', JSON.stringify(visual));
  }
  if (focusPhotoId !== null) params.set('photo_id', String(focusPhotoId));

  var qs = params.toString();
  var url = '/api/photos/geo' + (qs ? '?' + qs : '');

  try {
    var data = state.selectionIds
      ? await fetchMapSelection(rules, visual)
      : await /** @type {Promise<MapGeoResponse>} */ (safeFetch(url));
    if (myEpoch !== state.loadPhotosEpoch) return;  // superseded — drop
    var resultBar = filterBar();
    if (resultBar && resultBar.setResultTotal) {
      resultBar.setResultTotal(data.total_filtered);
    }
    // Surface the visual clause's status so the filter bar can warn on
    // fallback (no model / no embeddings / encoding failed). Without
    // this, choosing "Visually similar…" on a map without a usable
    // visual index would silently show every metadata-matching photo.
    if (resultBar && resultBar.setVisualInfo) {
      resultBar.setVisualInfo(data.visual || null);
    }
    hideUnplottableFocusNotice();
    var markers = markerGroup();
    markers.clearLayers();
    state.photoMarkers = {};
    state.activePhotoId = null;

    if (data.photos.length === 0) {
      renderSidebar([]);
      var emptyStatus = /** @type {HTMLElement} */ (document.getElementById('mapStatus'));
      if (focusPhotoId !== null && !data.selection) {
        showUnplottableFocusNotice(data.unplottable_focus, loadPhotos);
      } else {
        emptyStatus.innerHTML = mapStatusHtml(data);
      }
      updateLegend({});
      return;
    }

    assignSpeciesColors(data.photos);
    updateLegend(state.speciesColorMap);
    renderSidebar(data.photos);
    if (!await renderPhotoMarkers(data.photos, myEpoch)) return;
    mapView().fitBounds(markers.getBounds(), { padding: [30, 30] });
    if (focusPhotoId !== null) openPhotoMarker(focusPhotoId);

    if (data.selection || focusPhotoId === null || state.photoMarkers[focusPhotoId]) {
      /** @type {HTMLElement} */ (document.getElementById('mapStatus')).innerHTML = mapStatusHtml(data);
    }
  } catch (e) {
    if (myEpoch !== state.loadPhotosEpoch) return;  // superseded — drop
    /** @type {HTMLElement} */ (document.getElementById('mapStatus')).textContent = 'Failed to load photos.';
  }
}
