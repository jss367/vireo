// The saved point belongs to the named place, independent of any one photo.
import { state } from './state.js';
import { loadKeywords } from './loading.js';
import { loadLeaflet } from './merge-map.js';
import { leaflet, showToast } from './shared.js';

/** @param {string} id */
function element(id) { return /** @type {HTMLElement} */ (document.getElementById(id)); }
const dialog = /** @type {HTMLDialogElement} */ (element('kwPoint'));
const coords = /** @type {HTMLInputElement} */ (element('kwPointCoords'));
const radius = /** @type {HTMLInputElement} */ (element('kwPointRadius'));
const center = /** @type {HTMLButtonElement} */ (element('kwPointCenter'));
const save = /** @type {HTMLButtonElement} */ (element('kwPointSave'));
const remove = /** @type {HTMLButtonElement} */ (element('kwPointRemove'));
const error = element('kwPointError');
const note = element('kwPointNote');
const canvas = element('kwPointMap');
/** @type {KeywordRecord | null} */ let current = null;
/** @type {KeywordLeafletMap | null} */ let map = null;
/** @type {KeywordPin | null} */ let pin = null;
/** @type {KeywordCircle | null} */ let circle = null;
let generation = 0;
let saving = false;
/** @type {() => void} */ let onSaved;
let bound = false;

/** @returns {[number,number] | null} */
function point() {
  const parts = coords.value.trim().split(/\s*,\s*|\s+/);
  if (parts.length !== 2 || !parts.every(v => /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(v))) return null;
  const [lat, lng] = parts.map(Number);
  if (lat == null || lng == null || Math.abs(lat) > 90 || Math.abs(lng) > 180) return null;
  return [lat, lng];
}

/** @param {KeywordPoint} value */
function place(value) {
  if (saving) return;
  const {lat, lng} = value.wrap();
  coords.value = Number(lat.toFixed(7)) + ', ' + Number(lng.toFixed(7));
  update();
}

function update(focus = false) {
  const p = point();
  const meters = Number(radius.value);
  const invalid = radius.value.trim() && (!Number.isInteger(meters) || meters < 1 || meters > 20015087);
  error.textContent = invalid ? 'Enter a whole number from 1 to 20,015,087 meters or leave it blank.'
    : !p && coords.value ? 'Use decimal degrees. Latitude must be within ±90 and longitude within ±180.' : '';
  save.disabled = !p || !!invalid || saving;
  center.disabled = !p || !map;
  const L = leaflet();
  if (!map || !L) return;
  circle?.remove();
  circle = null;
  if (!p) {
    pin?.remove();
    pin = null;
    return;
  }
  if (pin) pin.setLatLng(p);
  else {
    const icon = L.divIcon({className:'kw-pin', iconSize:[18,18]});
    pin = L.marker(p, {draggable:true, icon, title:'Drag to move the pin'});
    pin.addTo(map);
    pin.on('dragend', () => { if (pin) place(pin.getLatLng()); });
  }
  if (meters && !invalid) {
    circle = L.circle(p, {radius:meters, weight:2, color:'#1673bb', interactive:false});
    circle.addTo(map);
  }
  if (focus) {
    if (circle) map.fitBounds(circle.getBounds(), {padding:[16,16], maxZoom:18});
    else map.setView(p, 16);
  }
}

async function startMap() {
  const request = ++generation;
  canvas.hidden = false;
  note.textContent = 'Loading map…';
  try {
    const L = await loadLeaflet();
    if (request !== generation || !dialog.open) return;
    // Closing the dialog during a zoom would leave Leaflet using a removed map pane.
    map = L.map(canvas, {attributionControl:true, zoomAnimation:false});
    map.setView([20,0], 2);
    const tiles = L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
      attribution:'© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors', maxZoom:19,
    });
    tiles.on('tileerror', () => {
      if (request === generation) note.textContent = 'Map tiles unavailable. You can still enter coordinates.';
    });
    tiles.addTo(map);
    map.on('click', e => place(e.latlng));
    note.textContent = 'Click the map, drag the pin or paste coordinates below.';
    update(true);
  } catch {
    if (request !== generation) return;
    canvas.hidden = true;
    note.textContent = 'Map unavailable. You can still enter coordinates.';
  }
}

/** @param {KeywordRecord} record @param {() => void} saved */
export function editPoint(record, saved) {
  if (saving || dialog.open) return;
  bindPlaceEditor();
  onSaved = saved;
  current = record;
  element('kwPointTitle').textContent = record.name;
  const count = record.direct_photo_count;
  const scope = count == null ? 'This changes the saved place across the catalog.' :
    count.toLocaleString() + (count === 1 ? ' photo has' : ' photos have') + ' this tag across the catalog.';
  element('kwPointScope').textContent = scope +
    ' A saved pin supplies missing coordinates. Camera GPS and reviewed positions take priority.';
  const located = record.latitude != null && record.longitude != null;
  coords.value = located ? record.latitude + ', ' + record.longitude : '';
  radius.value = String(record.accuracy_m ?? '');
  remove.hidden = !located;
  remove.textContent = 'Remove pin';
  dialog.showModal();
  update();
  void startMap();
  coords.focus();
  coords.select();
}

async function write(clear = false) {
  const record = current;
  const p = clear ? null : point();
  if (saving || !record || (!clear && (!p || save.disabled))) return;
  const {name, place_id, latitude, longitude, accuracy_m} = record;
  saving = true;
  element('kwPointForm').inert = true;
  try {
    const response = await fetch('/api/keywords/' + record.id, {
      method:'PUT', headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        expected:{name, place_id, latitude, longitude, accuracy_m},
        latitude:p?.[0] ?? null, longitude:p?.[1] ?? null,
        accuracy_m:p && radius.value.trim() ? Number(radius.value) : null,
      }),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not save this location.');
    dialog.close();
    showToast(clear ? 'Removed the saved pin.' : 'Saved the location pin.', 'success');
    onSaved();
  } catch (e) {
    error.textContent = e instanceof Error ? e.message : 'Could not save this location.';
  } finally {
    element('kwPointForm').inert = false;
    saving = false;
  }
}

export function bindPlaceEditor() {
  if (bound) return;
  bound = true;
  element('kwBody').addEventListener('click', e => {
    if (!(e.target instanceof Element)) return;
    const id = Number(e.target.closest('[data-point-id]')?.getAttribute('data-point-id'));
    const record = state.allKeywords.find(row => row.id === id);
    if (record) editPoint(record, loadKeywords);
  });
  coords.addEventListener('input', () => update());
  radius.addEventListener('input', () => update());
  center.addEventListener('click', () => update(true));
  element('kwPointForm').addEventListener('submit', e => { e.preventDefault(); void write(); });
  remove.addEventListener('click', () => {
    if (remove.textContent === 'Confirm removal') void write(true);
    else remove.textContent = 'Confirm removal';
  });
  element('kwPointCancel').addEventListener('click', () => dialog.close());
  dialog.addEventListener('cancel', e => { if (saving) e.preventDefault(); });
  dialog.addEventListener('close', () => {
    generation++;
    map?.remove();
    map = pin = circle = current = null;
  });
}
