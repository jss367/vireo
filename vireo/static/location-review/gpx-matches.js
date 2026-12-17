// Keep selection across pages while only loading thumbnails for the current page.
import { distanceBetween, formatDistance, formatNumber } from './format.js';
import { createGpxMap } from './gpx-map.js';

const PAGE_SIZE = 40;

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
  const captured = match.captured.replace('T', ' ').replace(/([+-]\d\d:\d\d)$/, ' UTC$1');
  details.append(title, captured, document.createElement('br'),
    match.latitude.toFixed(6) + ', ' + match.longitude.toFixed(6) + ' (' + match.method + ')');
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
      selected.clear();
      matches = [];
      list.replaceChildren();
      route.clear();
    },
    /** @param {GpxPreview} preview */
    show(preview) {
      matches = preview.matches.sort((a, b) => Date.parse(a.captured) - Date.parse(b.captured) || a.id - b.id);
      start = 0;
      for (const match of matches) {
        if (!match.assigned_place) selected.add(match.id);
      }
      const count = matches.length - selected.size;
      const hint = element('gpxPlaceHint');
      hint.hidden = !count;
      hint.textContent = formatNumber(count) + (count === 1 ? ' photo uses' : ' photos use') +
        ' a saved place. Check a photo to use its track position and keep the place name.';
      route.setPaths(preview.paths);
      renderPage();
    },
  };
}
