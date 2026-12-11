/* The Leaflet map: its tile layers, the layer switcher and the marker cluster
   group every photo marker goes into. boot.js calls createMap() once; the
   other modules reach the two objects through mapView() and markerGroup(). */

import { createMapWithContainerResize } from './container-size.js';
import { leaflet } from './shared.js';
import { state } from './state.js';

/* Build the map in `#map`, starting on the street layer and a view of the
 * whole world, with the layer switcher and an empty marker cluster group. */
export function createMap() {
  var L = leaflet();
  var streetLayer = L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', {
    attribution: '&copy; OpenStreetMap contributors',
    maxZoom: 19,
  });
  var satelliteLayer = L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', {
    attribution: '&copy; Esri',
    maxZoom: 19,
  });
  var terrainLayer = L.tileLayer('https://{s}.tile.opentopomap.org/{z}/{x}/{y}.png', {
    attribution: '&copy; OpenTopoMap',
    maxZoom: 17,
  });

  var map = createMapWithContainerResize('map', { layers: [streetLayer] }).setView([20, 0], 2);
  L.control.layers({ 'Street': streetLayer, 'Satellite': satelliteLayer, 'Terrain': terrainLayer }).addTo(map);

  var markers = L.markerClusterGroup();
  map.addLayer(markers);

  state.map = map;
  state.markers = markers;
}

/** The page's map. @returns {L.Map} */
export function mapView() {
  if (!state.map) throw new Error('The map has not been created');
  return state.map;
}

/** The cluster group holding every photo marker. @returns {L.MarkerClusterGroup} */
export function markerGroup() {
  if (!state.markers) throw new Error('The map has not been created');
  return state.markers;
}
