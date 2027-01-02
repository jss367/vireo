// The dialog owns one reviewed selection. The host supplies scoped requests and a refresh.
import { createPinMap } from './map.js';
export { loadMapLibrary } from './map.js';

/**
 * @typedef {{post:(action:string, data:object)=>Promise<any>, thumbnail:(id:number)=>string,
 *   saved:(ids:number[], message:string)=>Promise<void>|void}} PinHost
 */
/** @type {PinHost} */ let host;
let bound = false;

/** @param {string} id */
function el(id) { return /** @type {HTMLElement} */ (document.getElementById(id)); }
/** @param {string} id */
function button(id) { return /** @type {HTMLButtonElement} */ (el(id)); }

const input = /** @type {HTMLInputElement} */ (el('pinCoordinates'));
const dialog = window.VireoDialog.create(el('pinModal'), {initialFocus:el('pinTitle'), onDismiss:closePinEditor});
const controls = /** @type {HTMLFieldSetElement} */ (el('pinControls'));
const save = button('pinSave'), remove = button('pinRemove');
/** @type {ReturnType<typeof createPinMap>|null} */ let map = null;
/** @type {BrowsePinPreview|null} */ let preview = null;
const selected = /** @type {Set<number>} */ (new Set());
let generation = 0;
let saving = false;
let confirming = false;
const PAGE_SIZE = 40;
let start = 0;

function coordinates() {
  const parts = input.value.trim().split(/\s*,\s*|\s+/);
  if (parts.length !== 2 || !parts.every(s => /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(s))) return null;
  const latitude = Number(parts[0]), longitude = Number(parts[1]);
  if (Math.abs(latitude) > 90 || Math.abs(longitude) > 180) return null;
  return {latitude, longitude};
}

/** @param {BrowsePinPoint} point */
function formatPoint(point) {
  return point.latitude.toFixed(7) + ', ' + point.longitude.toFixed(7);
}

/** @param {BrowsePinPoint} point */
function setPoint(point) {
  if (saving || confirming) return;
  input.value = formatPoint(point);
  update();
}

/** @param {BrowsePinPhoto} photo @param {boolean} single @param {boolean} editable */
function photoRow(photo, single, editable) {
  const row = document.createElement('div');
  row.className = 'pin-photo';
  const label = document.createElement('label');
  const check = document.createElement('input');
  check.type = 'checkbox';
  check.disabled = !photo.can_pin;
  check.checked = selected.has(photo.id);
  check.addEventListener('change', () => {
    if (check.checked) selected.add(photo.id);
    else selected.delete(photo.id);
    update();
  });
  const image = document.createElement('img');
  image.alt = '';
  image.loading = 'lazy';
  image.src = host.thumbnail(photo.id);
  image.addEventListener('error', () => { image.hidden = true; });
  const details = document.createElement('span');
  const name = document.createElement('strong');
  name.textContent = photo.filename;
  const source = {pin:photo.camera_gps ? 'Manual pin over camera GPS' : 'Manual pin',
    assigned:'Saved place', none:'No coordinates', camera:'Camera GPS',
    gpx:'GPX track · protected', reviewed:'Reviewed GPS · protected'}[photo.source];
  details.append(name, [source, photo.place].filter(Boolean).join(' · '));
  const point = photo.pin || photo.center;
  if (point) details.append(document.createElement('br'), formatPoint(point));
  if (!single) label.append(check);
  label.append(image, details);
  row.append(label);
  if (!single && point && editable) {
    const use = document.createElement('button');
    use.type = 'button';
    use.textContent = 'Use point';
    use.title = 'Copy this position to the coordinate field';
    use.addEventListener('click', () => { setPoint(point); map?.update(point, true); });
    row.append(use);
  }
  return row;
}

function showPage() {
  if (!preview) return;
  const photos = preview.photos;
  const page = photos.slice(start, start + PAGE_SIZE);
  const editable = photos.some(p => p.can_pin);
  const list = el('pinPhotos');
  list.replaceChildren(...page.map(p => photoRow(p, photos.length === 1, editable)));
  list.scrollTop = 0;
  const end = start + page.length;
  el('pinPages').hidden = photos.length <= PAGE_SIZE;
  el('pinRange').textContent = (start + 1) + '–' + end;
  button('pinPrevious').disabled = start === 0;
  button('pinNext').disabled = end === photos.length;
  el('pinChoose').hidden = photos.length === 1 || !photos.some(p => p.can_pin);
}

/** What saving replaces. Photos with neither a pin nor camera GPS only gain a position. @param {BrowsePinPhoto[]} photos */
function replaced(photos) {
  const pins = photos.filter(p => p.pin).length;
  const camera = photos.filter(p => p.source === 'camera').length;
  const changes = [];
  if (pins && preview && preview.photos.length > 1) changes.push('move ' + pins + ' existing manual ' + (pins === 1 ? 'pin' : 'pins'));
  if (camera) changes.push('use this pin instead of the camera GPS on ' + camera + (camera === 1 ? ' photo' : ' photos'));
  if (!changes.length) return '';
  return 'Saving will ' + changes.join(' and ') + '.' + (camera ? ' Remove the pin to use the camera GPS again.' : '');
}

function update() {
  if (!preview) return;
  const photos = preview.photos.filter(p => selected.has(p.id));
  const count = photos.length;
  const pins = photos.filter(p => p.pin).length;
  const point = coordinates();
  const invalid = !!input.value.trim() && !point;
  input.setAttribute('aria-invalid', String(invalid));
  el('pinInvalid').hidden = !invalid;
  button('pinCenter').disabled = !point;
  map?.update(point);
  el('pinCount').textContent = preview.photos.length === 1 ? 'Photo' : count + ' of ' + preview.photos.length + ' selected';
  save.disabled = !point || !count || photos.some(p => !p.can_pin);
  save.hidden = confirming || !preview.photos.some(p => p.can_pin);
  save.textContent = count > 1 ? 'Save to ' + count + ' photos' : 'Save pin';
  remove.hidden = !pins;
  remove.textContent = (confirming ? 'Confirm removal' : 'Remove ' + (pins === 1 ? 'pin' : pins + ' pins'));
  button('pinCancel').textContent = confirming ? 'Back' : 'Cancel';
  controls.disabled = confirming;
  el('pinHint').textContent = confirming
    ? 'Remove ' + pins + (pins === 1 ? ' manual pin?' : ' manual pins?') + ' Photos revert to their camera GPS, saved place, or no coordinates.'
    : replaced(photos) || 'Saved place names, originals, and sidecars stay unchanged.';
}

/** @param {BrowsePinPreview} data */
function render(data) {
  preview = data;
  const single = data.photos.length === 1;
  const editable = data.photos.some(p => p.can_pin);
  const pin = single ? data.photos[0]?.pin : null;
  input.value = pin && editable ? formatPoint(pin) : '';
  for (const p of data.photos) {
    if (single ? p.can_pin : p.source === 'none') selected.add(p.id);
  }
  start = 0;
  showPage();
  el('pinLayout').classList.toggle('pin-readonly', !editable);
  el('pinEditor').hidden = !editable;
  el('pinIntro').textContent = editable
    ? 'Save one position for the selected photos on the map and in location-enabled exports.'
    : 'GPX tracks and Audit corrections are protected. Remove them in Audit before you set a pin.';
  controls.hidden = false;
  if (editable) {
    const reference = data.photos.find(p => p.center || p.pin);
    map = createPinMap(reference, setPoint);
    input.focus({preventScroll:true});
  }
  update();
}

export function closePinEditor() {
  if (saving) return;
  generation++;
  dialog.close();
  preview = null;
  confirming = false;
  selected.clear();
  map?.close();
  map = null;
  el('pinPhotos').replaceChildren();
}

/** @param {number[]} ids @param {PinHost} owner @param {Element|null} [opener] */
export async function openPinEditor(ids, owner, opener) {
  if (!ids.length || el('pinModal').classList.contains('open')) return;
  host = owner;
  if (!bound) bindControls();
  const request = ++generation;
  el('pinIntro').textContent = 'Checking photo positions…';
  el('pinError').textContent = el('pinHint').textContent = '';
  controls.hidden = save.hidden = remove.hidden = true;
  button('pinCancel').textContent = 'Cancel';
  dialog.open(opener);
  try {
    const data = await host.post('preview', {photo_ids:ids});
    if (request === generation) render(data);
  } catch (error) {
    if (request !== generation) return;
    el('pinIntro').textContent = 'Could not review these photos.';
    el('pinError').textContent = error instanceof Error ? error.message : 'Check the selection and try again.';
  }
}

/** @param {boolean} clear */
async function apply(clear) {
  if (!preview || saving) return;
  const ids = preview.photos.map(p => p.id);
  const targets = preview.photos.filter(p => selected.has(p.id) && (!clear || p.pin)).map(p => p.id);
  const point = clear ? null : coordinates();
  if (!targets.length || (!clear && !point)) return;
  saving = true;
  controls.disabled = save.disabled = remove.disabled = button('pinCancel').disabled = true;
  el('pinError').textContent = '';
  try {
    await host.post(clear ? 'remove' : 'save', {photo_ids:ids, selected:targets, token:preview.token, ...point});
  } catch (error) {
    el('pinError').textContent = error instanceof Error ? error.message : 'Could not save these changes.';
    return;
  } finally {
    saving = false;
    button('pinCancel').disabled = remove.disabled = false;
    update();
  }
  closePinEditor();
  const message = clear ? (targets.length === 1 ? 'Removed the pin from ' : 'Removed pins from ') : 'Saved a pin for ';
  await host.saved(targets, message + targets.length + (targets.length === 1 ? ' photo.' : ' photos.'));
}

function bindControls() {
  bound = true;
  button('pinNext').addEventListener('click', () => { start += PAGE_SIZE; showPage(); });
  button('pinPrevious').addEventListener('click', () => { start -= PAGE_SIZE; showPage(); });
  button('pinAll').addEventListener('click', () => {
    for (const photo of preview?.photos ?? []) if (photo.can_pin) selected.add(photo.id);
    showPage();
    update();
  });
  button('pinNone').addEventListener('click', () => { selected.clear(); showPage(); update(); });
  button('pinCancel').addEventListener('click', () => {
    if (!confirming) return closePinEditor();
    confirming = false;
    update();
  });
  input.addEventListener('input', update);
  const focus = () => map?.update(coordinates(), true);
  button('pinCenter').addEventListener('click', focus);
  input.addEventListener('keydown', event => { if (event.key === 'Enter') focus(); });
  save.addEventListener('click', () => apply(false));
  remove.addEventListener('click', () => {
    if (confirming) return apply(true);
    confirming = true;
    update();
  });
}
