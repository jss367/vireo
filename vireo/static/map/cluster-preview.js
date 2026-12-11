/* The cluster preview: hovering a cluster shows the thumbnails of up to six of
   its photos beside it, and how many more it holds. */

import { mapView, markerGroup } from './leaflet-map.js';
import { escapeAttr, photoThumbnailUrl } from './shared.js';

function clusterPreviewElement() {
  return /** @type {HTMLElement} */ (document.getElementById('clusterPreview'));
}

/** @param {L.MarkerClusterEvent} e */
function showClusterPreview(e) {
  var cluster = e.layer;
  var childMarkers = cluster.getAllChildMarkers();
  var previewCount = Math.min(childMarkers.length, 6);

  var gridHtml = '<div class="preview-grid">';
  for (var i = 0; i < previewCount; i++) {
    var p = /** @type {L.Marker} */ (childMarkers[i])._photoData;
    if (p && p.id != null) {
      gridHtml += '<img src="' + escapeAttr(photoThumbnailUrl(p)) + '"'
        + ' alt="" data-if-broken="hide">';
    } else {
      gridHtml += '<div style="width:56px;height:56px;background:var(--bg-tertiary,#14374E);border-radius:3px"></div>';
    }
  }
  gridHtml += '</div>';
  if (childMarkers.length > 6) {
    gridHtml += '<div class="preview-more">+' + (childMarkers.length - 6) + ' more</div>';
  }

  var preview = clusterPreviewElement();
  preview.innerHTML = gridHtml;
  preview.style.display = 'block';

  var pt = mapView().latLngToContainerPoint(cluster.getLatLng());
  var mapRect = /** @type {HTMLElement} */ (document.getElementById('map')).getBoundingClientRect();
  preview.style.left = (mapRect.left + pt.x + 20) + 'px';
  preview.style.top = (mapRect.top + pt.y - 30) + 'px';
}

function hideClusterPreview() {
  clusterPreviewElement().style.display = 'none';
}

export function bindClusterPreview() {
  var markers = markerGroup();
  markers.on('clustermouseover', showClusterPreview);
  markers.on('clustermouseout', hideClusterPreview);
  markers.on('clusterclick', hideClusterPreview);
}
