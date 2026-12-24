import {node,button,el,results,failure} from './controls.js';

/** @type {Promise<any>|undefined} */
let loading;
async function loadMap() {
  const base = 'https://unpkg.com/';
  const leaflet = 'leaflet@1.9.4/dist/leaflet';
  const cluster = 'leaflet.markercluster@1.5.3/dist/';
  for (const path of [leaflet + '.css',cluster + 'MarkerCluster.css']) {
    if (document.getElementById(path)) continue;
    const css = node('link');
    css.id = path;
    css.rel = 'stylesheet';
    css.href = base + path;
    document.head.append(css);
  }
  for (const path of [leaflet,cluster + 'leaflet.markercluster']) {
    if (document.getElementById(path)) continue;
    await new Promise((resolve,reject) => {
      const js = node('script');
      js.id = path;
      js.src = base + path + '.js';
      js.addEventListener('load',resolve);
      js.addEventListener('error',()=>{ js.remove(); reject(new Error('Map offline')); },{once:true});
      document.head.append(js);
    });
  }
  return /** @type {any} */ (window).L;
}

/** @param {Record<string, any>} result @param {(id:number)=>Promise<void>} detail @param {AbortSignal} signal */
export async function mapView(result,detail,signal) {
  const {points,located,limit} = result;
  el('toolSummary').textContent = located + ' with coordinates · ' + points.length + ' shown · limit ' + limit;
  if (!located) {
    results.append(node('p','These photos have no coordinates. Choose photos with GPS or assign a location first.'));
    return;
  }
  const map = node('div','Loading map…','lv-map');
  const fallback = node('details');
  fallback.append(node('summary','Photos with coordinates'));
  fallback.addEventListener('toggle',()=>{
    if (!fallback.open || fallback.childElementCount > 1) return;
    for (const p of points) fallback.append(button(p.filename + ' · ' + p.lat + ', ' + p.lng,()=>detail(p.id)));
  });
  results.append(map,fallback);
  try {
    loading ??= loadMap();
    const L = await loading;
    if (signal.aborted) return;
    map.replaceChildren();
    const layer = L.map(map);
    signal.addEventListener('abort',()=>layer.remove(),{once:true});
    L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',{attribution:'© OpenStreetMap contributors'}).addTo(layer);
    const group = L.markerClusterGroup({iconCreateFunction:/** @param {any} cluster */ cluster =>
      L.divIcon({className:'lv-cluster',html:String(cluster.getChildCount()),iconSize:[32,32]})});
    for (const p of points) group.addLayer(L.marker([p.lat,p.lng]).on('click',()=>detail(p.id).catch(failure)));
    layer.addLayer(group);
    layer.fitBounds(group.getBounds(),{maxZoom:12});
  } catch {
    loading = undefined;
    if (signal.aborted) return;
    map.replaceWith(node('p','The map is unavailable. Photos with coordinates are listed below.'));
    fallback.open = true;
  }
}
