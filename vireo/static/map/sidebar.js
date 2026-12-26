/* The sidebar: one card per photo on the map, kept in step with the markers.
   Clicking a card opens its marker; clicking a marker highlights its card.

   A sidebar DOM node (and thumbnail) for every result can exhaust the webview
   on large libraries, so the list is virtualized: a spacer gives it the full
   scroll height and only the cards in view, plus an overscan, exist. */

import { formatDate } from './format.js';
import { mapView, markerGroup } from './leaflet-map.js';
import { escapeAttr, escapeHtml, photoThumbnailUrl } from './shared.js';
import { getSpeciesColor } from './species.js';
import { state } from './state.js';

/** @type {(photo: MapPhoto) => void} */
let onSelect = photo => openPhotoMarker(photo.id);

var SIDEBAR_CARD_HEIGHT = 69;
var SIDEBAR_OVERSCAN = 8;

/* Highlight the card of `photoId` and clear the previous highlight, scrolling
 * the list to render the card first when it lies outside the rendered window. */
/** @param {number | null} photoId */
export function setActiveCard(photoId) {
  if (state.activePhotoId !== null) {
    var prev = document.querySelector('.sidebar-card[data-id="' + state.activePhotoId + '"]');
    if (prev) prev.classList.remove('active');
  }
  state.activePhotoId = photoId;
  if (photoId !== null) {
    var card = document.querySelector('.sidebar-card[data-id="' + photoId + '"]');
    if (!card && Object.prototype.hasOwnProperty.call(state.sidebarPhotoIndexes, photoId)) {
      var list = /** @type {HTMLElement} */ (document.getElementById('sidebarList'));
      list.scrollTop = Math.max(0,
        (state.sidebarPhotoIndexes[photoId] || 0) * SIDEBAR_CARD_HEIGHT
          - Math.floor(list.clientHeight / 2));
      renderSidebarWindow();
      card = document.querySelector('.sidebar-card[data-id="' + photoId + '"]');
    }
    if (card) {
      card.classList.add('active');
      card.scrollIntoView({ block: 'nearest' });
    }
  }
}

/* Highlight the photo's card, zoom until its marker is out of its cluster,
 * and open its popup. False when the photo has no marker on the map. */
/** @param {number} photoId */
export function openPhotoMarker(photoId) {
  var found = state.photoMarkers[photoId];
  if (!found) return false;
  var marker = found;
  setActiveCard(photoId);
  markerGroup().zoomToShowLayer(marker, function() {
    var map = mapView();
    map.setView(marker.getLatLng(), Math.max(map.getZoom(), 14));
    marker.openPopup();
  });
  return true;
}

/* ── Virtualized sidebar rendering ── */
/** @param {MapPhoto} p @param {number} index */
function makeSidebarCard(p, index) {
    var card = document.createElement('div');
    card.className = 'sidebar-card';
    if (p.id === state.activePhotoId) card.classList.add('active');
    card.setAttribute('data-id', String(p.id));
    card.style.top = (index * SIDEBAR_CARD_HEIGHT) + 'px';

    var thumbSrc = photoThumbnailUrl(p);
    var color = getSpeciesColor(p.species);
    var speciesHtml = p.species
      ? '<div class="card-species"><span class="species-dot" style="background:' + color + '"></span>'
        + escapeHtml(p.species) + '</div>'
      : '';

    card.innerHTML =
      (thumbSrc ? '<img src="' + escapeAttr(thumbSrc) + '" alt="" loading="lazy" decoding="async" data-if-broken="hide">' : '<div style="width:56px;height:56px;background:var(--bg-tertiary,#14374E);border-radius:4px;flex-shrink:0"></div>')
      + '<div class="card-info">'
      + '<div class="card-filename">' + escapeHtml(p.filename) + '</div>'
      + speciesHtml
      + '<div class="card-meta">' + escapeHtml(formatDate(p.timestamp)) + '</div>'
      + '</div>';

    card.addEventListener('click', function() {
      onSelect(p);
    });

    return card;
}

function renderSidebarWindow() {
  var spacer = state.sidebarSpacer;
  if (!spacer) return;
  var list = /** @type {HTMLElement} */ (document.getElementById('sidebarList'));
  var visibleCount = Math.max(1, Math.ceil(list.clientHeight / SIDEBAR_CARD_HEIGHT));
  var start = Math.max(0,
    Math.floor(list.scrollTop / SIDEBAR_CARD_HEIGHT) - SIDEBAR_OVERSCAN);
  var end = Math.min(state.sidebarPhotos.length,
    start + visibleCount + SIDEBAR_OVERSCAN * 2);
  var fragment = document.createDocumentFragment();

  for (var i = start; i < end; i++) {
    fragment.appendChild(makeSidebarCard(/** @type {MapPhoto} */ (state.sidebarPhotos[i]), i));
  }
  spacer.replaceChildren(fragment);
}

/** @param {MapPhoto[]} photos @param {(photo: MapPhoto) => void} [select] */
export function renderSidebar(photos, select) {
  onSelect = select || (photo => openPhotoMarker(photo.id));
  var list = /** @type {HTMLElement} */ (document.getElementById('sidebarList'));
  list.innerHTML = '';
  list.scrollTop = 0;
  state.sidebarPhotos = photos;
  /** @type {Record<string, number>} */
  var indexes = {};
  photos.forEach(function(p, index) { indexes[p.id] = index; });
  state.sidebarPhotoIndexes = indexes;
  /** @type {HTMLElement} */ (document.getElementById('sidebarHeader')).textContent = photos.length + ' photo' + (photos.length !== 1 ? 's' : '');

  if (photos.length === 0) {
    state.sidebarSpacer = null;
    return;
  }

  var spacer = document.createElement('div');
  spacer.className = 'sidebar-virtual-spacer';
  spacer.style.height = (photos.length * SIDEBAR_CARD_HEIGHT) + 'px';
  state.sidebarSpacer = spacer;
  list.appendChild(spacer);
  renderSidebarWindow();
}

/* Re-render the window of cards as the list scrolls, at most once a frame. */
export function bindSidebarScroll() {
  /** @type {HTMLElement} */ (document.getElementById('sidebarList')).addEventListener('scroll', function() {
    if (state.sidebarRenderFrame !== null) return;
    state.sidebarRenderFrame = requestAnimationFrame(function() {
      state.sidebarRenderFrame = null;
      renderSidebarWindow();
    });
  });
}
