// Load map tiles only when the photographer asks to see the route.
import { loadLeaflet } from './map.js';
import { leaflet } from './shared.js';

/** @param {number} longitude @param {number} reference */
function nearestLongitude(longitude, reference) {
  return longitude + 360 * Math.round((reference - longitude) / 360);
}

/** @param {GpxPreview['paths']} paths @param {number} reference */
function routeLines(paths, reference) {
  // Leaflet draws a straight line between the given longitudes. Put a crossing
  // of the date line in one world copy so it doesn't span the entire map.
  return paths.map(path => {
    let last = reference;
    return path.map(([lat, lng]) => {
      last = nearestLongitude(lng, last);
      return /** @type {[number, number]} */ ([lat, last]);
    });
  });
}

/** @param {L.Map} map @param {[number,number]} point @param {string} color @param {string} fillColor @param {number} radius */
function focusDot(map, point, color, fillColor, radius) {
  return leaflet().circleMarker(point, {
    color, weight:2, fillColor, fillOpacity:1, radius, interactive:false,
  }).addTo(map);
}

/** @param {(id:number|null) => void} highlight */
export function createGpxMap(highlight) {
  const pane = /** @type {HTMLElement} */ (document.getElementById('gpxMapPane'));
  const toggle = /** @type {HTMLButtonElement} */ (document.getElementById('gpxShowMap'));
  const info = /** @type {HTMLElement} */ (document.getElementById('gpxMapInfo'));
  const fit = /** @type {HTMLButtonElement} */ (document.getElementById('gpxFit'));
  /** @type {L.Map|null} */ let map = null;
  /** @type {L.Path[]} */ let markers = [];
  /** @type {GpxMatch[]} */ let page = [];
  /** @type {GpxPreview['paths']} */ let paths = [];
  let generation = 0;

  /** @param {GpxMatch|null} focus */
  function draw(focus) {
    if (!map) return;
    markers.forEach(marker => marker.remove());
    markers = [];
    const reference = paths[0]?.[0]?.[1] ?? 0;
    /** @param {{latitude:number;longitude:number}} point @returns {[number,number]} */
    const position = point => [point.latitude, nearestLongitude(point.longitude, reference)];
    for (const match of page) {
      const dot = leaflet().circleMarker(position(match), {
        color: '#fff', weight: 1, fillColor: '#08786a', fillOpacity: 1, radius: 5, interactive: true,
      }).addTo(map);
      markers.push(dot.on('click', () => draw(match)));
    }
    highlight(focus?.id ?? null);
    if (!focus) {
      info.textContent = 'Green dots show matches on this page. Choose a dot or Locate to inspect a photo.';
      map.invalidateSize().fitBounds(paths.flat(), {padding:[24,24], maxZoom:17});
      return;
    }
    const points = [position(focus)];
    const camera = focus.camera_point;
    if (camera) {
      points.push(position(camera));
      markers.push(focusDot(map, position(camera), '#5c1420', '#e0475b', 9));
    }
    const place = focus.assigned_place;
    if (place) {
      points.push(position(place));
      markers.push(focusDot(map, position(place), '#5e3406', '#ffbe46', 10));
    }
    markers.push(focusDot(map, position(focus), '#fff', '#08786a', 7));
    info.textContent = focus.filename + ' · Green point on track' + (camera ? ' · Red point from camera GPS' : '') + (place ? ' · Gold point at ' + place.name : '');
    map.invalidateSize().fitBounds(points, {padding:[34,34], maxZoom:17});
  }

  function hide() {
    generation++;
    map?.remove();
    map = null;
    markers = [];
    pane.hidden = true;
    toggle.textContent = 'Show route';
    toggle.setAttribute('aria-expanded', 'false');
    highlight(null);
  }

  /** @param {GpxMatch|null} focus */
  async function open(focus) {
    const request = ++generation;
    pane.hidden = false;
    toggle.textContent = 'Hide route';
    toggle.setAttribute('aria-expanded', 'true');
    if (!map) {
      fit.hidden = true;
      info.textContent = 'Loading route…';
      try {
        const L = await loadLeaflet();
        if (request !== generation) return;
        if (!L) throw new Error('Leaflet unavailable');
        const street = L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',
          {attribution:'&copy; OpenStreetMap contributors', maxZoom:19});
        map = L.map('gpxMap', {layers:[street]});
        L.polyline(paths, {color:'#2663ce', weight:3, interactive:false}).addTo(map);
        fit.hidden = false;
      } catch {
        if (request === generation) info.textContent = 'Map unavailable. You can still review coordinates in the list.';
        return;
      }
    }
    draw(focus);
  }

  toggle.addEventListener('click', () => pane.hidden ? open(null) : hide());
  fit.addEventListener('click', () => draw(null));
  return {
    locate: open,
    /** @param {GpxPreview['paths']} lines */
    setPaths(lines) { paths = routeLines(lines, lines[0]?.[0]?.[1] ?? 0); },
    /** @param {GpxMatch[]} matches */
    showPage(matches) { page = matches; if (!pane.hidden) open(null); },
    clear() { hide(); paths = []; page = []; },
  };
}
