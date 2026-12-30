import {button, node} from './controls.js';
import {openPinEditor, request} from './shared.js';
import {addLayers, coordinates, positionCaption, startMap} from './map-layers.js';

/** @param {Record<string,any>} scope @param {number[]} ids @param {Element|null} [opener] */
export function openPhotoPins(scope, ids, opener) {
  // Review and save the same selection, even if an import refreshes the grid.
  const target = structuredClone(scope);
  return openPinEditor(ids, {
    thumbnail: id => '/api/library/media/' + encodeURIComponent(target.view.catalog) + '/' + id + '/thumbnail',
    post: (action, data) => request('location-review/pins/' + action, {...data, library_scope:target}),
    saved: (_, message) => {
      window.showToast?.(message, 'success');
      document.dispatchEvent(new Event('photo:metadatachanged'));
    },
  }, opener);
}

/** @param {HTMLElement} panel @param {LibraryGps} point @param {AbortSignal} signal */
function preview(panel, point, signal) {
  // Request external tiles only when someone explicitly opens the map.
  const section = node('details','','li-gps-preview');
  const canvas = node('div','Loading map…','li-gps-map');
  const warning = node('small','Map tiles unavailable. Coordinates are still available.');
  warning.hidden = true;
  section.append(node('summary','Show map'),canvas,warning);
  panel.append(section);
  const controller = new AbortController();
  signal.addEventListener('abort', () => controller.abort(), {once:true});
  section.addEventListener('toggle', async () => {
    if (!section.open || signal.aborted) return;
    try {
      const view = await startMap(canvas, controller.signal, true);
      if (!view) return;
      const {map, L} = view;
      /** @type {PinPair} */ const center = [point.lat,point.lng];
      map.setView(center, 15);
      if (point.accuracy_m) {
        const circle = L.circle(center, {radius:point.accuracy_m, weight:2, color:'#1673bb'}).addTo(map);
        map.fitBounds(circle.getBounds(), {padding:[9,9], maxZoom:18});
      }
      addLayers(L, map, warning);
      L.circleMarker(center, {radius:6, color:'white', weight:2, fillColor:'#04765f', fillOpacity:1}).addTo(map);
    } catch {
      controller.abort();
      canvas.replaceWith(node('small','Map unavailable. You can still read the coordinates.'));
    }
  }, {once:true,signal});
}

/**
 * @param {Record<string,any>} scope @param {number} id @param {LibraryGps|null} point
 * @param {AbortSignal} signal
 */
export function gpsPanel(scope, id, point, signal) {
  const panel = node('div','','li-gps');
  if (point) {
    panel.append(node('strong',positionCaption(point)), node('span',coordinates(point),'li-coordinate'),
      node('small',point.accuracy_m ? 'Accuracy radius · ' + point.accuracy_m.toLocaleString() + ' m' : 'Accuracy unknown'));
    preview(panel,point,signal);
  } else panel.append(node('small','No coordinates on this photo.'));
  if (!point || point.source === 'pin' || point.source === 'assigned') {
    const edit = button(point?.source === 'pin' ? 'Edit photo pin…' : 'Set photo pin…', () => {
      if (!signal.aborted) return openPhotoPins(scope,[id],edit);
    });
    edit.title = 'Change the position of this photo only. Saved places stay unchanged.';
    panel.append(edit);
  }
  return panel;
}

// Only send camera coordinates to the configured geocoder on request.
// The inspector owns the selection and cancels a lookup if it changes.
/** @param {LibraryGps} point @param {AbortSignal} signal @param {import('./inspector-tags.js').Save} save
 * @param {number} [count] @param {string} [name] */
export function placeSuggestion(point,signal,save,count=0,name='') {
  const row = node('div','','li-gps');
  const status = node('small');
  status.setAttribute('role','status');
  const find = button(count ? 'Suggest a shared place from GPS' : 'Suggest place from GPS',async()=>{
    find.disabled = true;
    status.textContent = 'Looking up coordinates…';
    try {
      const params = new URLSearchParams({lat:String(point.lat),lng:String(point.lng)});
      const data = await request('places/reverse-geocode?' + params,undefined,signal);
      if (signal.aborted) return;
      if (!data.place_id || !data.summary) {
        status.textContent = 'No match. Check the Google Maps key in Settings or enter a place name.';
        return;
      }
      const accept = button(count ? 'Fill missing locations…' : 'Accept place',()=>save('location',
        {place_id:data.place_id,only_unlocated:true}, count ? {
          title:'Use “' + data.summary + '” for ' + count.toLocaleString() + (count === 1 ? ' photo?' : ' photos?'),
          message:'This suggestion uses the coordinates of ' + name + ' only. Existing place tags will stay unchanged.',
          confirmLabel:'Fill missing locations',
        } : undefined));
      row.replaceChildren(node('strong',data.summary),accept);
    } catch (error) {
      if (!signal.aborted) status.textContent = error instanceof Error ? error.message : 'Place lookup failed.';
    } finally { find.disabled = false; }
  });
  status.textContent = count ? 'Use the camera coordinates of ' + name + ' for selected photos missing a place.' : 'Look up this photo’s coordinates with Google Maps.';
  row.append(find,status);
  return row;
}
