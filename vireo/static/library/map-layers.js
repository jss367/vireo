// Both maps use the photo pin editor's Leaflet download. Only the full map needs clustering.
import {node, select} from './controls.js';
import {loadMapLibrary} from './shared.js';

const bases = new Map([
  ['Street', {url:'https://tile.openstreetmap.org/{z}/{x}/{y}.png', maxZoom:19,
    attribution:'© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'}],
  ['Satellite', {url:'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}',
    maxZoom:19, attribution:'Imagery © Esri'}],
  ['Terrain', {url:'https://{s}.tile.opentopomap.org/{z}/{x}/{y}.png', maxZoom:17,
    attribution:'© OpenStreetMap contributors, SRTM · <a href="https://opentopomap.org/">OpenTopoMap</a> (CC-BY-SA)'}],
]);

/** @type {Promise<void> | undefined} */
let clusters;
let mapLayer = 'Street';
async function loadClusters() {
  const base = 'https://unpkg.com/leaflet.markercluster@1.5.3/dist/';
  const link = node('link');
  link.rel = 'stylesheet';
  link.href = base + 'MarkerCluster.css';
  const script = node('script');
  script.src = base + 'leaflet.markercluster.js';
  try {
    await Promise.all([link, script].map(element => new Promise((resolve, reject) => {
      element.addEventListener('load', resolve, {once:true});
      element.addEventListener('error', reject, {once:true});
      document.head.append(element);
    })));
  } catch (error) {
    link.remove();
    script.remove();
    clusters = undefined;
    throw error;
  }
}

/** @param {HTMLElement} element @param {AbortSignal} signal @param {boolean} mini */
export async function startMap(element, signal, mini) {
  const L = /** @type {LibraryLeaflet} */ (/** @type {unknown} */ (await loadMapLibrary()));
  if (signal.aborted) return;
  if (!mini) await (clusters ??= loadClusters());
  if (signal.aborted) return;
  element.replaceChildren();
  // A selection change can remove a map before a pending zoom transition ends.
  const map = L.map(element, {scrollWheelZoom:!mini, zoomAnimation:false, worldCopyJump:true, maxZoom:19});
  // Leaflet focuses the entire canvas on mousedown. In a scrolled Library,
  // that can move the marker away from the pointer before mouseup.
  element.addEventListener('mousedown', event => {
    if (event.target instanceof Element && event.target.closest('.leaflet-marker-icon')) {
      element.focus({preventScroll:true});
    }
  }, {capture:true, signal});
  const observer = new ResizeObserver(() => {
    if (!signal.aborted) map.invalidateSize({pan:!mini});
  });
  observer.observe(element);
  signal.addEventListener('abort', () => {
    observer.disconnect();
    map.remove();
  }, {once:true});
  return {L, map};
}

/**
 * @param {LibraryLeaflet} L @param {LibraryMap} map
 * @param {HTMLElement} warning @param {HTMLElement} [controls]
 */
export function addLayers(L, map, warning, controls) {
  /** @type {LibraryTiles | undefined} */ let active;
  /** @param {string} name */
  function show(name) {
    const base = bases.get(name);
    if (!base) return;
    warning.hidden = true;
    active?.remove();
    const layer = L.tileLayer(base.url, {attribution:base.attribution, maxZoom:19, maxNativeZoom:base.maxZoom});
    active = layer;
    layer.on('tileerror', () => { if (active === layer) warning.hidden = false; });
    layer.on('tileload', () => { if (active === layer) warning.hidden = true; });
    layer.addTo(map);
  }
  show(controls ? mapLayer : 'Street');
  if (controls) {
    const switcher = select('Map layer', Array.from(bases.keys(), name => [name,name]));
    switcher.value = mapLayer;
    switcher.addEventListener('change', () => {
      mapLayer = switcher.value;
      show(mapLayer);
    });
    controls.append(switcher);
  }
}

/** @param {LibraryGps} point */
export function positionCaption(point) {
  const label = {camera:'Camera GPS',reviewed:'Reviewed GPS',pin:'Manual pin',gpx:'GPX track',assigned:'Saved place'};
  return [label[point.source], point.place].filter(Boolean).join(' · ');
}

/** @param {LibraryGps} point */
export function coordinates(point) {
  return point.lat.toFixed(6) + ', ' + point.lng.toFixed(6);
}
