// Review photos that repeat a position recorded long before they were taken.
// The camera has no better position to offer, so the user picks one: a pinned
// place the photos are tagged with, typed coordinates, or a click on the map.
import { checkCorrectable, saveCorrection } from './gps-correction.js';
import { photoPopup, pin, position, same } from './gps-pins.js';
import { mapView } from './leaflet-map.js';
import { captureDateTime, safeFetch } from './shared.js';
import { renderSidebar, setActiveCard } from './sidebar.js';

/** @param {string} id */
function element(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @param {GpsPoint} point */
function coordinates(point) {
  return point.latitude.toFixed(6) + ', ' + point.longitude.toFixed(6);
}

/** @param {number} count */
function photoCount(count) {
  return count.toLocaleString() + (count === 1 ? ' photo' : ' photos');
}

/** @param {GpsStuck} f */
function describe(f) {
  /** @param {string} text @param {string} [role] */
  function line(text, role) {
    const row = document.createElement('p');
    if (role) {
      const dot = document.createElement('span');
      dot.className = 'gps-dot gps-' + role;
      row.append(dot);
    }
    row.append(text);
    element('gpsEvidence').append(row);
  }
  line((f.first === f.last ? f.first : f.first + ' – ' + f.last) + ' (' + photoCount(f.ids.length) + ')');
  line('Recorded ' + captureDateTime(f.measured) + ' · ' + coordinates(f.original), 'recorded');
  if (f.after && f.after_point) {
    line('Next position · ' + f.after + ', ' + (f.after_distance || 0).toLocaleString() + ' m away', 'after');
  }
  line('The camera kept repeating this position. ' + (f.ids.length === 1 ? 'This photo was taken ' : 'These photos were taken ') +
    (f.start === f.end ? captureDateTime(f.start) : 'from ' + captureDateTime(f.start) + ' to ' + captureDateTime(f.end)) + '.');
  if (f.reviewed && f.suggested) {
    line(same(f.suggested, f.original) ? 'You kept the camera position.' : 'In use · ' + coordinates(f.suggested), 'suggested');
  }
}

/** @param {GpsStuck} f @returns {L.Marker} */
function plot(f) {
  const points = [f.original];
  if (f.after_point) {
    points.push(f.after_point);
    pin(f.after_point, 'after', 'Next position', photoPopup(f.after || '', f.after_id || undefined), true);
  }
  if (f.reviewed && f.suggested && !same(f.suggested, f.original)) {
    points.push(f.suggested);
    pin(f.suggested, 'suggested', 'In use', photoPopup(f.first, f.ids[0]));
  }
  const recorded = pin(f.original, 'recorded', 'Recorded', photoPopup(f.first, f.ids[0]));
  mapView().fitBounds(points.map(position), {padding:[100, 64], maxZoom:13});
  return recorded;
}

/** The point the user is considering, shown on the map and in the coordinates field. @param {GpsStuck} f */
function chooser(f) {
  const field = /** @type {HTMLInputElement} */ (element('gpsPoint'));
  const use = /** @type {HTMLButtonElement} */ (element('gpsAction'));
  /** @type {L.Marker | null} */ let marker = null;
  /** @type {GpsPoint | null} */ let chosen = null;
  use.textContent = 'Use for ' + photoCount(f.ids.length);
  /** @param {GpsPoint | null} point */
  function show(point) {
    if (marker) mapView().removeLayer(marker);
    marker = point && pin(point, 'suggested', 'Chosen', 'Chosen location');
    chosen = point;
    use.disabled = !point;
  }
  field.addEventListener('input', () => {
    const match = /^\s*(-?\d+(?:\.\d+)?)[,\s]+(-?\d+(?:\.\d+)?)\s*$/.exec(field.value);
    const point = match && {latitude:Number(match[1]), longitude:Number(match[2])};
    const valid = point && Math.abs(point.latitude) <= 90 && Math.abs(point.longitude) <= 180;
    show(valid ? point : null);
    if (valid) mapView().setView(position(point), 14);
  });
  return {
    chosen: () => chosen,
    /** @param {GpsPoint} point */
    choose(point) {
      field.value = coordinates(point);
      show(point);
    },
  };
}

/** @param {GpsStuck} f @param {(point: GpsPoint) => void} choose */
async function offerPlaces(f, choose) {
  const query = new URLSearchParams({folder_id:String(f.folder_id), key:f.key});
  const places = /** @type {GpsPlace[]} */ (await safeFetch('/api/audit/gps-jumps/places?' + query, {}, {toast:false}));
  element('gpsPlaces').replaceChildren(...places.map(place => {
    const {latitude, longitude} = place;
    const tagged = place.name + ' · ' + photoCount(place.photos);
    if (latitude === null || longitude === null) {
      const row = document.createElement('p');
      const link = document.createElement('a');
      link.href = '/keywords?link_place=' + encodeURIComponent(place.id);
      link.textContent = 'Link it to a place';
      row.append(tagged + '. This tag has no map point. ', link);
      return row;
    }
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'btn';
    button.textContent = tagged;
    button.addEventListener('click', () => {
      choose({latitude, longitude});
      mapView().setView([latitude, longitude], 14);
    });
    return button;
  }));
}

/** @param {GpsStuck} f @param {string} jobId @param {string | null} review */
export async function openStuckReview(f, jobId, review) {
  element('gpsHeading').textContent = 'Stuck GPS position';
  describe(f);
  const recorded = plot(f);
  renderSidebar(f.ids.map((id, i) => ({id, filename:f.filenames[i], ...f.original})), photo => {
    setActiveCard(photo.id);
    recorded.bindPopup(photoPopup(photo.filename || '', photo.id)).openPopup();
  });
  await checkCorrectable(f, jobId, review);
  const use = /** @type {HTMLButtonElement} */ (element('gpsAction'));
  use.hidden = false;
  if (f.reviewed) {
    use.textContent = 'Restore camera GPS';
    use.addEventListener('click', () => saveCorrection(f, jobId, review, [use]));
    return;
  }
  const keep = /** @type {HTMLButtonElement} */ (element('gpsKeep'));
  const {chosen, choose} = chooser(f);
  use.disabled = true;
  keep.hidden = element('gpsChoose').hidden = false;
  mapView().on('click', event => {
    // Panning past the date line gives longitudes beyond 180 degrees.
    const {lat, lng} = event.latlng.wrap();
    choose({latitude:lat, longitude:lng});
  });
  use.addEventListener('click', () => {
    const point = chosen();
    if (point) return saveCorrection(f, jobId, review, [use, keep], point);
  });
  keep.addEventListener('click', () => saveCorrection(f, jobId, review, [use, keep], f.original));
  try {
    await offerPlaces(f, choose);
  } catch (error) {
    // The map and coordinates still work without the tagged places.
    element('gpsMessage').textContent = error instanceof Error ? error.message : String(error);
  }
}
