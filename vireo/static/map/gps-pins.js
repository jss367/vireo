// Labeled map pins shared by the GPS Jumps reviews.
import { mapView } from './leaflet-map.js';
import { escapeAttr, escapeHtml, leaflet, photoThumbnailUrl } from './shared.js';

/** @param {GpsPoint} point @returns {L.LatLngTuple} */
export function position(point) {
  return [point.latitude, point.longitude];
}

/** @param {GpsPoint} a @param {GpsPoint} b */
export function same(a, b) {
  return a.latitude === b.latitude && a.longitude === b.longitude;
}

/** @param {string} filename @param {number} [id] */
export function photoPopup(filename, id) {
  if (!id) return escapeHtml(filename);
  return '<div class="photo-popup"><img data-if-broken="collapse" alt="" src="' +
    escapeAttr(photoThumbnailUrl({id})) + '"><div class="popup-title">' + escapeHtml(filename) + '</div></div>';
}

/** @param {GpsPoint} point @param {string} role @param {string} label @param {string} popup @param {boolean} [below] */
export function pin(point, role, label, popup, below = false) {
  const L = leaflet();
  const icon = L.divIcon({
    className: 'gps-pin gps-' + role + (below ? ' gps-below' : ''), html: '<span>' + escapeHtml(label) + '</span>',
    iconSize: [18, 18], iconAnchor: [9, 9], popupAnchor: [0, -10],
  });
  return L.marker(position(point), {icon}).addTo(mapView()).bindPopup(popup);
}
