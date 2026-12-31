// Keep selection across pages while only loading thumbnails for the current page.
import { distanceBetween, formatDistance, formatNumber } from './format.js';
import { displayTime } from './gpx-clock.js';
import { createGpxMap } from './gpx-map.js';

const PAGE_SIZE = 40;
const FAR_METERS = 100;

/** @param {GpxMatch} match */
function cameraDistance(match) {
  const point = match.camera_point;
  return point ? distanceBetween(point.latitude, point.longitude, match.latitude, match.longitude) : 0;
}

/**
 * Photos that already have a position start unchecked, so say what checking
 * them replaces.
 * @param {GpxMatch[]} matches
 */
function existingPositionHint(matches) {
  const camera = matches.filter(match => match.camera_point);
  const places = matches.filter(match => match.assigned_place && !match.camera_point).length;
  const parts = [];
  if (camera.length) {
    const far = camera.filter(match => cameraDistance(match) > FAR_METERS).length;
    parts.push(formatNumber(camera.length) + (camera.length === 1 ? ' photo has' : ' photos have') + ' camera GPS' +
      (far ? ', and the track is more than ' + formatDistance(FAR_METERS) + ' away' +
        (camera.length === 1 ? '' : ' for ' + formatNumber(far) + ' of them') : '') +
      '. Check photos to use the track position instead. The camera GPS is kept and returns if you remove the track position.');
  }
  if (places) {
    parts.push(formatNumber(places) + (places === 1 ? ' photo uses' : ' photos use') +
      ' a saved place. Check a photo to use its track position and keep the place name.');
  }
  return parts.join(' ');
}

/** @param {HTMLElement} details @param {GpxMatch} match */
function appendTimes(details, match) {
  const captured = displayTime(match.captured);
  const br = () => document.createElement('br');
  if (match.camera) details.append(match.camera, br());
  if (match.before_shift === undefined) {
    details.append(captured, br());
    return;
  }
  const result = document.createElement('span');
  result.className = 'gpx-shift-result';
  const before = match.before_shift;
  if (before) {
    const meters = distanceBetween(before.latitude, before.longitude, match.latitude, match.longitude);
    result.textContent = meters < 0.3 ? 'Same position' : formatDistance(meters) + ' from uncorrected point';
  } else {
    result.textContent = 'New match after correction';
  }
  details.append('Camera · ' + captured, br(), 'Match · ' + displayTime(match.matched_at), br(), result, br());
}

/** @param {number|null|undefined} meters */
function reportedRadius(meters) {
  return meters == null ? 'not reported' : meters.toLocaleString(undefined, {maximumSignificantDigits: 3}) + ' m';
}

/** @param {GpxMatch} match */
function accuracyText(match) {
  if (match.method === 'exact') {
    return match.reported_accuracy_meters === undefined
      ? 'Horizontal accuracy not reported'
      : 'Reported horizontal radius · ' + reportedRadius(match.reported_accuracy_meters) + ' (68% confidence, not a bound)';
  }
  const radii = match.endpoint_accuracy_meters || [null, null];
  return 'Interpolated accuracy unknown · endpoint radii: ' + reportedRadius(radii[0]) +
    ' / ' + reportedRadius(radii[1]) + ' (68% per reported fix)';
}

/** @param {GpxMatch} match @param {boolean} selected @param {() => void} locate */
function matchRow(match, selected, locate) {
  const row = document.createElement('div');
  row.className = 'gpx-match';
  row.dataset.id = String(match.id);
  const label = document.createElement('label');
  const check = document.createElement('input');
  check.type = 'checkbox';
  check.checked = selected;
  check.value = String(match.id);
  const image = document.createElement('img');
  image.alt = '';
  image.loading = 'lazy';
  image.addEventListener('error', () => { image.hidden = true; });
  image.src = '/thumbnails/' + match.id + '.jpg';
  const details = document.createElement('span');
  const title = document.createElement('strong');
  title.textContent = match.filename;
  details.append(title);
  appendTimes(details, match);
  details.append(match.latitude.toFixed(6) + ', ' + match.longitude.toFixed(6) + ' (' + match.method + ')');
  if (match.approximate_source) {
    const warning = document.createElement('span');
    warning.className = 'gpx-source-warning';
    warning.textContent = match.method === 'exact'
      ? 'Approximate location · Wi-Fi and cell towers (exact time match)'
      : 'Approximate location · interpolation uses Wi-Fi/cell fallback';
    details.append(document.createElement('br'), warning);
  }
  const accuracy = document.createElement('span');
  accuracy.className = 'gpx-accuracy-evidence';
  accuracy.textContent = accuracyText(match);
  details.append(document.createElement('br'), accuracy);
  if (match.camera_point) {
    const meters = cameraDistance(match);
    details.append(document.createElement('br'), 'Camera GPS · ' +
      (meters < 0.3 ? 'Same position' : formatDistance(meters) + ' away'));
  }
  const place = match.assigned_place;
  if (place) {
    const meters = distanceBetween(place.latitude, place.longitude, match.latitude, match.longitude);
    details.append(document.createElement('br'), place.name + ' · ' +
      (meters < 0.3 ? 'Same position' : formatDistance(meters) + ' from saved point'));
  }
  label.append(check, image, details);
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'location-review-button';
  button.textContent = 'Locate';
  button.setAttribute('aria-label', 'Locate ' + match.filename + ' on route');
  button.addEventListener('click', locate);
  row.append(label, button);
  return row;
}

/**
 * When a correction spans different cameras, start with nothing checked.
 * The save request only includes checked IDs from the current camera view.
 * @param {GpxPreview} preview
 * @param {(scope:GpxMatch[],mixed:boolean) => void} show
 */
function cameraChoices(preview, show) {
  const picker = /** @type {HTMLSelectElement} */ (document.getElementById('gpxCamera'));
  const row = /** @type {HTMLElement} */ (document.getElementById('gpxCameraRow'));
  const hint = /** @type {HTMLElement} */ (document.getElementById('gpxCameraHint'));
  /** @type {Map<string|null,GpxMatch[]>} */
  const groups = new Map();
  for (const match of preview.matches) {
    const group = groups.get(match.camera);
    if (group) group.push(match);
    else groups.set(match.camera, [match]);
  }
  const choices = [preview.matches, ...groups.values()];
  row.hidden = groups.size < 2;
  picker.replaceChildren(new Option('All cameras (' + formatNumber(preview.matches.length) + ')'));
  for (const [name, photos] of groups) {
    picker.add(new Option((name || 'Unknown camera') + ' (' + formatNumber(photos.length) + ')'));
  }
  function choose() {
    const mixed = groups.size > 1 && picker.selectedIndex === 0 && !!preview.clock_shift_seconds;
    hint.textContent = mixed ? 'Cameras may have different clock errors. Choose a camera or check the photos to save.'
      : 'Changing cameras resets the selection. Photos without a serial number are grouped by model.';
    show(choices[picker.selectedIndex] || [], mixed);
  }
  picker.addEventListener('change', choose);
  choose();
  return () => { picker.removeEventListener('change', choose); picker.replaceChildren(); };
}

/** @param {HTMLButtonElement} apply */
export function bindGpxMatches(apply) {
  /** @param {string} id */
  const element = id => /** @type {HTMLElement} */ (document.getElementById(id));
  const list = element('gpxMatches');
  const previous = /** @type {HTMLButtonElement} */ (element('gpxPrevious'));
  const next = /** @type {HTMLButtonElement} */ (element('gpxNext'));
  /** @type {Set<number>} */
  const selected = new Set();
  /** @type {GpxMatch[]} */
  let matches = [];
  let start = 0;
  /** @type {(() => void)|null} */ let clearCameras = null;
  const route = createGpxMap(id => {
    for (const row of list.querySelectorAll('.gpx-match')) {
      const active = row.getAttribute('data-id') === String(id);
      row.classList.toggle('active', active);
      if (active) row.scrollIntoView({block: 'nearest'});
    }
  });

  function updateSelection() {
    element('gpxSelection').textContent = formatNumber(selected.size) + ' of ' + formatNumber(matches.length) + ' selected';
    apply.disabled = !selected.size;
  }

  function renderPage() {
    const page = matches.slice(start, start + PAGE_SIZE);
    const end = start + page.length;
    list.replaceChildren(...page.map(match => matchRow(match, selected.has(match.id), () => route.locate(match))));
    list.scrollTop = 0;
    element('gpxPaging').hidden = matches.length <= PAGE_SIZE;
    element('gpxRange').textContent = formatNumber(start + 1) + '–' + formatNumber(end) + ' of ' + formatNumber(matches.length);
    previous.disabled = start === 0;
    next.disabled = end === matches.length;
    route.showPage(page);
    updateSelection();
  }

  previous.addEventListener('click', () => { start -= PAGE_SIZE; renderPage(); });
  next.addEventListener('click', () => { start += PAGE_SIZE; renderPage(); });
  list.addEventListener('change', event => {
    const check = event.target;
    if (!(check instanceof HTMLInputElement)) return;
    if (check.checked) selected.add(Number(check.value));
    else selected.delete(Number(check.value));
    updateSelection();
  });
  /** @param {boolean} all */
  function selectMatches(all) {
    selected.clear();
    if (all) for (const match of matches) selected.add(match.id);
    for (const check of list.querySelectorAll('input')) check.checked = all;
    updateSelection();
  }
  element('gpxSelectAll').addEventListener('click', () => selectMatches(true));
  element('gpxSelectNone').addEventListener('click', () => selectMatches(false));

  return {
    selected,
    clear() {
      clearCameras?.();
      clearCameras = null;
      selected.clear();
      matches = [];
      list.replaceChildren();
      route.clear();
    },
    /** @param {GpxPreview} preview */
    show(preview) {
      preview.matches.sort((a, b) => Date.parse(a.matched_at) - Date.parse(b.matched_at) || a.id - b.id);
      route.setPaths(preview.paths);
      clearCameras = cameraChoices(preview, (scope, mixed) => {
        matches = scope;
        selected.clear();
        start = 0;
        for (const match of matches) {
          if (!match.assigned_place && !match.camera_point && !mixed) selected.add(match.id);
        }
        const hint = element('gpxPlaceHint');
        hint.textContent = existingPositionHint(matches);
        hint.hidden = !hint.textContent;
        renderPage();
      });
    },
  };
}
