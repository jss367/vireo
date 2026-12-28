import {node, button, el, results} from './controls.js';
import {addLayers, startMap} from './map-layers.js';
import {dot, photoList, popup, speciesLegend, thumbnail} from './map-list.js';

/** @param {LibraryLeaflet} L @param {LibraryMap} map @param {LibraryClusters} group
 * @param {Map<LibraryMarker,LibraryMapPhoto>} photos @param {LibraryMapMedia} media */
function previews(L, map, group, photos, media) {
  const tooltip = L.tooltip({direction:'top',offset:[0,-15],opacity:1,className:'lv-map-cluster-preview'});
  group.on('clustermouseover', ({layer}) => {
    const preview = node('div');
    const children = layer.getAllChildMarkers();
    for (const marker of children.slice(0,6)) {
      const point = photos.get(marker);
      if (point) preview.append(thumbnail(point,media));
    }
    if (children.length > 6) preview.append(node('strong','+' + (children.length-6) + ' more'));
    tooltip.setContent(preview).setLatLng(layer.getLatLng()).addTo(map);
  });
  const hide = () => tooltip.remove();
  group.on('clustermouseout',hide);
  group.on('clusterclick',hide);
  map.on('zoomstart',hide);
  map.on('movestart',hide);
}

/** @param {LibraryLeaflet} L @param {LibraryMap} map */
function clusters(L, map) {
  const group = L.markerClusterGroup({
    iconCreateFunction: cluster => L.divIcon({className:'lv-cluster',html:String(cluster.getChildCount()),iconSize:[36,36]}),
    showCoverageOnHover:false, zoomToBoundsOnClick:false, spiderfyOnMaxZoom:false,
  });
  return group.addTo(map);
}

/** @param {Record<string,any>} result @param {LibraryMapDetail} detail @param {AbortSignal} signal
 * @param {LibraryMapMedia} media @param {()=>void} missing */
export async function mapView(result,detail,signal,media,missing) {
  const {points,located,limit} = /** @type {LibraryMapResult} */ (result);
  const status = el('toolSummary');
  status.textContent = located.toLocaleString() + ' with coordinates · ' + points.length.toLocaleString() +
    ' shown · limit ' + limit.toLocaleString();
  if (result.total > located) status.append(' ',button('Browse photos without coordinates',missing));
  if (!points.length) {
    results.append(node('p','These photos have no coordinates. Choose photos with GPS or assign a location first.'));
    return;
  }
  const container = node('div','','lv-map-view');
  const tools = node('div','','lv-map-tools');
  const warning = node('small','Map tiles unavailable. Switch layers or open photos from the list.');
  warning.hidden = true;
  warning.setAttribute('role','status');
  const layout = node('div','','lv-map-layout');
  const canvas = node('div','Loading map…','lv-map');
  canvas.setAttribute('aria-label','Photo map');
  const {legend,color} = speciesLegend(points);
  /** @type {(p:LibraryMapPhoto)=>void} */
  let reveal = point => detail(point.id);
  const list = photoList(points,media,color,detail,point => reveal(point));
  layout.append(canvas,list.panel);
  tools.append(legend);
  container.append(tools,warning,layout);
  results.append(container);

  const controller = new AbortController();
  signal.addEventListener('abort',()=>controller.abort(),{once:true});
  try {
    const view = await startMap(canvas,controller.signal,false);
    if (!view) return;
    const {L, map} = view;
    const bounds = points.map(p => [p.lat,p.lng]);
    const fit = () => map.fitBounds(bounds,{padding:[32,32],maxZoom:14});
    fit();
    tools.append(button('Fit all',() => { map.closePopup(); list.show(); fit(); }));
    addLayers(L,map,warning,tools);
    const group = clusters(L,map);
    /** @type {Map<LibraryMarker,LibraryMapPhoto>} */ const photos = new Map();
    previews(L,map,group,photos,media);
    // A single saved place can have thousands of photos. Keep them in the
    // paged list instead of drawing a separate spider leg for every marker.
    group.on('clusterclick', ({layer}) => {
      const members = new Set(layer.getAllChildMarkers().map(marker => photos.get(marker)));
      const selected = points.filter(point => members.has(point));
      if (!selected.length) return;
      map.closePopup();
      map.fitBounds(selected.map(p => [p.lat,p.lng]), {padding:[32,32], maxZoom:19});
      list.show(selected);
    });
    reveal = point => {
      /** @type {PinPair} */ const center = [point.lat,point.lng];
      map.setView(center,Math.max(15,map.getZoom()),{animate:false});
      map.openPopup(popup(point,media,detail),center,{offset:[0,-10]});
    };
    // Keep navigation responsive and only create the popup and image on demand.
    for (let start=0; start<points.length; start+=100) {
      if (signal.aborted) return;
      const batch = points.slice(start,start+100);
      group.addLayers(batch.map(p => {
        const icon = L.divIcon({className:'lv-map-marker', html:dot(color(p)),iconSize:[16,16],popupAnchor:[0,-8]});
        const marker = L.marker([p.lat,p.lng],{icon,title:p.filename,alt:p.filename});
        marker.bindPopup(() => popup(p,media,detail));
        marker.on('click',()=>list.highlight(p));
        photos.set(marker,p);
        return marker;
      }));
      if (start+100<points.length) await new Promise(resolve => requestAnimationFrame(resolve));
    }
  } catch {
    controller.abort();
    if (signal.aborted) return;
    tools.replaceChildren(legend);
    warning.textContent = 'The map is unavailable. Open photos from the list below.';
    warning.hidden = false;
    canvas.remove();
    reveal = point => detail(point.id);
  }
}
