/* Photo markers and their popups. Leaflet clustering is efficient once
   markers exist, but creating thousands of markers in one JavaScript turn
   blocks navigation and animation, so they are created and added in batches
   with a frame between batches. */

import { buildStars, formatDate } from './format.js';
import { markerGroup } from './leaflet-map.js';
import { escapeAttr, escapeHtml, leaflet, photoThumbnailUrl } from './shared.js';
import { setActiveCard } from './sidebar.js';
import { getSpeciesColor, makeCircleIcon } from './species.js';
import { state } from './state.js';

var MAP_RENDER_BATCH_SIZE = 100;

function nextMapRenderFrame() {
  return new Promise(function(resolve) { requestAnimationFrame(resolve); });
}

/** @param {MapPhoto} p */
function makePhotoMarker(p) {
  var thumbSrc = photoThumbnailUrl(p);
  var imgTag = thumbSrc
    ? '<img src="' + escapeAttr(thumbSrc) + '" alt="" loading="lazy" decoding="async" data-if-broken="collapse">'
    : '';
  var speciesLine = p.species
    ? '<div class="popup-species">' + escapeHtml(p.species) + '</div>'
    : '';

  var provenanceLine = '';
  if (p.coord_source === 'keyword' && p.keyword_location_name) {
    provenanceLine = '<div class="popup-provenance">\u{1F4CD} from assigned location: '
      + escapeHtml(p.keyword_location_name) + '</div>';
  } else if (p.review_source === 'gpx' || p.review_source === 'pin') {
    const label = p.review_source === 'pin' ? 'Manual pin' : 'GPX track';
    const place = p.keyword_location_name ? ' · ' + escapeHtml(p.keyword_location_name) : '';
    provenanceLine = '<div class="popup-provenance">' + label + place + '</div>';
  } else if (p.coord_source === 'reviewed_gps') {
    provenanceLine = '<div class="popup-provenance">Reviewed GPS correction</div>';
  } else if (p.coord_source === 'exif') {
    provenanceLine = '<div class="popup-provenance">\u{1F4CD} from EXIF GPS</div>';
  }

  var popup = '<div class="photo-popup">'
    + imgTag
    + '<div class="popup-title">' + escapeHtml(p.filename) + '</div>'
    + '<div class="popup-meta">' + escapeHtml(formatDate(p.timestamp)) + ' ' + buildStars(p.rating) + '</div>'
    + speciesLine
    + '<a class="popup-link" href="/library?photo_id=' + p.id + '">View in Browse &rarr;</a>'
    + provenanceLine
    + '</div>';

  var marker = leaflet().marker([p.latitude, p.longitude], {
    icon: makeCircleIcon(getSpeciesColor(p.species)),
  });
  marker.bindPopup(popup);
  marker._photoData = p;
  marker.on('click', function() { setActiveCard(p.id); });
  return marker;
}

/* Add a marker for each photo to the cluster group and to
 * `state.photoMarkers`, reporting progress in the status line. Resolves false
 * when a newer loadPhotos() call took over while this one was plotting. */
/** @param {MapPhoto[]} photos @param {number} epoch */
export async function renderPhotoMarkers(photos, epoch) {
  var markers = markerGroup();
  for (var offset = 0; offset < photos.length; offset += MAP_RENDER_BATCH_SIZE) {
    if (epoch !== state.loadPhotosEpoch) return false;
    var end = Math.min(offset + MAP_RENDER_BATCH_SIZE, photos.length);
    /** @type {L.Marker[]} */
    var markerBatch = [];

    for (var i = offset; i < end; i++) {
      var p = /** @type {MapPhoto} */ (photos[i]);
      var marker = makePhotoMarker(p);
      state.photoMarkers[p.id] = marker;
      markerBatch.push(marker);
    }

    /* addLayers() lets MarkerCluster process a bounded batch together.
     * Adding the markers one at a time makes its clustering and layout work
     * monopolize the UI thread for large libraries. */
    if (markers.addLayers) {
      markers.addLayers(markerBatch);
    } else {
      markerBatch.forEach(function(marker) { markers.addLayer(marker); });
    }

    /** @type {HTMLElement} */ (document.getElementById('mapStatus')).textContent =
      'Plotting ' + end + ' of ' + photos.length + ' photos…';
    if (end < photos.length) await nextMapRenderFrame();
  }
  return epoch === state.loadPhotosEpoch;
}
