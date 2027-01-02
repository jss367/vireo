// Interactive placement is optional. The coordinate field stays usable offline.
function pinLeaflet() {
  return /** @type {{L?: PinLeaflet}} */ (/** @type {unknown} */ (window)).L;
}

/** @type {Promise<PinLeaflet>|null} */
let loading = null;

export async function loadMapLibrary() {
  // Library Map, the place editor and this dialog can share a page.
  const existing = pinLeaflet();
  if (existing) return existing;
  if (!loading) {
    const css = document.createElement('link');
    css.rel = 'stylesheet';
    css.href = 'https://unpkg.com/leaflet@1.9.4/dist/leaflet.css';
    const script = document.createElement('script');
    script.src = 'https://unpkg.com/leaflet@1.9.4/dist/leaflet.js';
    script.integrity = 'sha256-20nQCchB9co0qIjJZRGuk2/Z9VM+kNiyxNV1lvTlZBo=';
    script.crossOrigin = 'anonymous';
    loading = Promise.all([css, script].map(element => new Promise((resolve, reject) => {
      element.addEventListener('load', resolve);
      element.addEventListener('error', reject);
      document.head.appendChild(element);
    }))).then(() => {
      const L = pinLeaflet();
      if (!L) throw new Error('Leaflet unavailable');
      return L;
    }).catch(error => {
      loading = null;
      css.remove();
      script.remove();
      throw error;
    });
  }
  return loading;
}

/** @param {BrowsePinPoint} point @returns {PinPair} */
function pair(point) {
  return [point.latitude, point.longitude];
}

/** @param {PinTileLayer} layer @param {HTMLElement} warning */
function monitorTiles(layer, warning) {
  layer.on('tileerror', () => { warning.hidden = false; });
  layer.on('tileload', () => { warning.hidden = true; });
}

/** What the gold reference point shows. Camera GPS takes priority over a saved place. @param {BrowsePinPhoto|undefined} photo */
function referenceName(photo) {
  if (!photo?.center) return photo?.filename;
  if (photo.source === 'camera' || (photo.pin && photo.camera_gps)) return 'the camera GPS of ' + photo.filename;
  return photo.source === 'assigned' || photo.pin ? photo.place : photo.filename;
}

/**
 * @param {BrowsePinPhoto|undefined} photo
 * @param {(point:BrowsePinPoint) => void} change
 */
export function createPinMap(photo, change) {
  const reference = photo?.center ?? photo?.pin;
  const canvas = /** @type {HTMLElement} */ (document.getElementById('pinMap'));
  const note = /** @type {HTMLElement} */ (document.getElementById('pinMapNote'));
  const satellite = /** @type {HTMLButtonElement} */ (document.getElementById('pinSatellite'));
  const center = /** @type {HTMLButtonElement} */ (document.getElementById('pinCenter'));
  /** @type {PinMap|null} */ let map = null;
  /** @type {PinMarker|null} */ let marker = null;
  /** @type {BrowsePinPoint|null} */ let point = null;
  const controller = new AbortController();

  /** @param {PinLatLng} location */
  function place(location) {
    const {lat, lng} = location.wrap();
    change({latitude: Number(lat.toFixed(7)), longitude: Number(lng.toFixed(7))});
  }

  /** @param {BrowsePinPoint|null} value @param {boolean} [focus] */
  function update(value, focus = false) {
    point = value;
    const L = pinLeaflet();
    if (!map || !L) return;
    if (!value) {
      marker?.remove();
      marker = null;
      return;
    }
    if (!marker) {
      const icon = L.divIcon({className:'photo-pin-marker', iconSize:[28,36], iconAnchor:[14,36]});
      marker = L.marker(pair(value), {draggable:true, icon, title:'Drag to move the pin'}).addTo(map);
      marker.on('dragend', () => { if (marker) place(marker.getLatLng()); });
    } else {
      marker.setLatLng(pair(value));
    }
    if (focus) map.setView(pair(value), Math.max(15, map.getZoom()), {animate:false});
  }

  note.textContent = 'Loading map…';
  const warning = /** @type {HTMLElement} */ (document.getElementById('pinTiles'));
  warning.hidden = true;
  center.hidden = satellite.hidden = true;
  canvas.hidden = false;
  loadMapLibrary().then(L => {
    if (controller.signal.aborted) return;
    const start = point || reference;
    map = L.map(canvas, {worldCopyJump:true, zoomAnimation:false}).setView(start ? pair(start) : [20,0], start ? 15 : 2);
    const street = L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png',
      {attribution:'&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors', maxZoom:19});
    const imagery = L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}',
      {attribution:'&copy; Esri', maxZoom:19});
    monitorTiles(street, warning);
    monitorTiles(imagery, warning);
    street.addTo(map);
    center.hidden = satellite.hidden = false;
    satellite.textContent = 'Satellite';
    let showSatellite = false;
    satellite.addEventListener('click', () => {
      if (!map) return;
      showSatellite = !showSatellite;
      (showSatellite ? street : imagery).remove();
      (showSatellite ? imagery : street).addTo(map);
      satellite.textContent = showSatellite ? 'Street' : 'Satellite';
    }, {signal:controller.signal});
    if (reference) L.circleMarker(pair(reference), {
      color:'#623c09', fillColor:'#ffbe46', fillOpacity:1, weight:2, radius:8, interactive:false,
    }).addTo(map);
    const name = referenceName(photo);
    note.textContent = 'Click the map or drag the pin.' + (name ? ' Gold marks ' + name + '.' : '');
    map.on('click', event => place(event.latlng));
    update(point);
  }).catch(() => {
    if (controller.signal.aborted) return;
    canvas.hidden = true;
    center.hidden = satellite.hidden = true;
    note.textContent = 'Map unavailable. Enter coordinates below to place a pin.';
  });

  return {
    update,
    close() {
      controller.abort();
      map?.remove();
    },
  };
}
