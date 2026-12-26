import {safeFetch} from '../navbar-shared-helpers.js';
import {bindPublicationPreviews, publicationPreview} from './inat-preview.js';

/** iNaturalist accepts up to 20 photos in one observation; the server enforces the same limit. */
const MAX_VIEWS = 20;

/** @param {InatQueueItem} item @param {boolean} editable */
function viewsHtml(item, editable) {
  const extra = item.additional_photo_ids;
  if (!editable && !extra.length) return '';
  const full = 1 + extra.length >= MAX_VIEWS;
  return `<div class="inat-views">
    ${extra.length ? `<div class="inat-view-list">${extra.map((id, i) => `<span class="inat-view">
      <img src="/thumbnails/${id}.jpg" alt="View ${i + 2}">
      ${editable ? `<button type="button" class="inat-view-remove" data-inat-remove-view="${id}"
        aria-label="Remove view ${i + 2}" title="Remove this view">×</button>` : ''}</span>`).join('')}</div>
      <span>${1 + extra.length} views of one individual</span>` : ''}
    ${editable ? `<button type="button" class="inat-secondary" data-inat-add-view${full ? ' disabled' : ''}
      title="${full ? 'One observation can include up to 20 photos.' : 'Add another photo of this animal to this observation'}">Add view</button>` : ''}
  </div>`;
}

/**
 * Show the extra views with remove buttons and an Add view button that calls
 * ``addView`` with a function that redraws the list.
 * @param {HTMLElement} card @param {InatQueueItem} item
 * @param {(item: InatQueueItem, redraw: () => void) => void} addView
 */
export function bindViews(card, item, addView) {
  function redraw() {
    const views = card.querySelector('.inat-views');
    if (!views) return;
    views.outerHTML = viewsHtml(item, true);
    bind();
  }
  function bind() {
    const views = /** @type {HTMLElement} */ (card.querySelector('.inat-views'));
    views.querySelector('[data-inat-add-view]')?.addEventListener('click', () => addView(item, redraw));
    views.querySelectorAll('[data-inat-remove-view]').forEach(button => button.addEventListener('click', () => {
      const id = Number(/** @type {HTMLElement} */ (button).dataset.inatRemoveView);
      item.additional_photo_ids = item.additional_photo_ids.filter(view => view !== id);
      redraw();
      /** @type {HTMLElement | null} */ (card.querySelector('[data-inat-add-view]'))?.focus();
    }));
  }
  bind();
}

/**
 * The original and the photo that will be sent, followed by the extra views.
 * @param {InatQueueItem} item @param {boolean} [editable]
 */
export function photoPreview(item, editable = false) {
  return `<div class="inat-photo">
    ${publicationPreview(item, item.cardIndex, '')}
    ${viewsHtml(item, editable)}
  </div>`;
}

/**
 * Load the preview images and let "Keep editing" open the suggestion in the editor.
 * @param {HTMLElement} card @param {InatQueueItem} item @param {(item: InatQueueItem) => void} edit
 */
export function bindPreview(card, item, edit) {
  bindPublicationPreviews(card, idx => (idx === item.cardIndex ? item : undefined), edit);
}

/** @param {HTMLElement} card @param {InatQueueItem} item @param {boolean} quick */
export function bindTags(card, item, quick) {
  const section = /** @type {HTMLElement} */ (card.querySelector('.inat-tags'));
  section.innerHTML = `<label for="inatTag${item.cardIndex}">${quick ? 'JPEG tags' : 'Tags'}</label>
    <div class="inat-tag-list"></div>
    <form><input id="inatTag${item.cardIndex}" placeholder="Add a tag" aria-label="New tag" autocomplete="off" maxlength="256">
      <button class="inat-secondary" type="submit">Add</button></form>
    <div class="inat-card-status error" role="alert"></div>`;
  const list = /** @type {HTMLElement} */ (section.querySelector('.inat-tag-list'));
  const input = /** @type {HTMLInputElement} */ (section.querySelector('input'));
  const add = /** @type {HTMLButtonElement} */ (section.querySelector('form button'));

  const problem = /** @type {HTMLElement} */ (section.querySelector('[role=alert]'));
  function validate() {
    const selected = item.tags.filter(tag => tag.included).map(tag => tag.name);
    problem.textContent = selected.some(name => [...name].length > 256 || /[\r\n\0]/.test(name))
      ? 'Use single-line tags of up to 256 characters.'
      : [...selected.join(', ')].length > 750 ? 'Shorten the selected tags to 750 characters in total.' : '';
  }

  /** @param {InatQueueItem['tags'][number]} tag */
  function chip(tag) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'inat-tag';
    button.textContent = tag.name;
    button.setAttribute('aria-label', tag.name);
    function refresh() {
      button.setAttribute('aria-pressed', String(tag.included));
      button.title = tag.included ? 'Included · Click to omit' : 'Omitted · Click to include';
    }
    refresh();
    button.addEventListener('click', () => {
      tag.included = !tag.included;
      refresh();
      validate();
    });
    list.append(button);
  }
  item.tags.forEach(chip);
  validate();
  add.disabled = true;
  input.addEventListener('input', () => { add.disabled = !input.value.trim(); });
  section.querySelector('form')?.addEventListener('submit', event => {
    event.preventDefault();
    const name = input.value.trim();
    if (!name || add.disabled) return;
    const existing = item.tags.findIndex(tag => tag.name.toLowerCase() === name.toLowerCase());
    if (existing < 0) {
      const tag = {name, included: true};
      item.tags.push(tag);
      chip(tag);
    } else if (!item.tags[existing]?.included) {
      /** @type {HTMLButtonElement} */ (list.children[existing]).click();
    }
    validate();
    input.value = '';
    add.disabled = true;
    input.focus();
  });
}

/** @param {InatQueueItem} item */
export function directFields(item) {
  const idx = item.cardIndex;
  return `<div class="inat-field-row">
      <label>Species / Taxon<input id="inatTaxon${idx}" value="${escapeAttr(item.taxon_name)}"></label>
      <label>Date observed<input id="inatDate${idx}" type="date" value="${escapeAttr(item.observed_on)}"></label>
    </div>
    <div class="inat-tags"></div>
    <label>Notes<textarea id="inatDesc${idx}" placeholder="Optional" rows="2">${escapeHtml(item.description)}</textarea></label>
    <div class="inat-coordinates">
      <label><input type="checkbox" id="inatIncludeLocation${idx}" checked> Include coordinates</label>
      <div class="inat-geo-fields">
        <label>Latitude<input id="inatLat${idx}" inputmode="decimal" aria-describedby="inatGeoHint${idx}" value="${escapeAttr(item.latitude)}"></label>
        <label>Longitude<input id="inatLng${idx}" inputmode="decimal" aria-describedby="inatGeoHint${idx}" value="${escapeAttr(item.longitude)}"></label>
        <label>Accuracy radius (m)<input id="inatRadius${idx}" inputmode="numeric" placeholder="Unknown"
          aria-describedby="inatGeoHint${idx}" value="${escapeAttr(item.positional_accuracy ?? '')}"></label>
        <label>Geoprivacy<select id="inatGeo${idx}" aria-describedby="inatGeoHint${idx}">
          <option value="open">Open</option><option value="obscured">Obscured</option><option value="private">Private</option>
        </select></label>
      </div>
      <div class="inat-hint" id="inatGeoHint${idx}" aria-live="polite"></div>
    </div>`;
}

/** @param {number} meters */
export function validRadius(meters) {
  return Number.isInteger(meters) && meters >= 1 && meters <= 20015087;
}

/** @param {HTMLElement} card @param {InatQueueItem} item @param {boolean} quick */
export function bindCoordinates(card, item, quick) {
  const box = /** @type {HTMLInputElement} */ (card.querySelector('input[id^="inatIncludeLocation"]'));
  const hint = /** @type {HTMLElement} */ (card.querySelector('.inat-hint'));
  if (quick) {
    const refresh = () => {
      hint.hidden = !box.checked;
      const link = card.querySelector('a[data-inat-upload]');
      // Remove cached coordinates even for the browser's Copy Link action.
      if (link instanceof HTMLAnchorElement && !box.checked) link.href = link.href.split('?')[0] || link.href;
    };
    box.addEventListener('change', refresh);
    refresh();
    return;
  }
  const latitude = /** @type {HTMLInputElement} */ (card.querySelector('input[id^="inatLat"]'));
  const longitude = /** @type {HTMLInputElement} */ (card.querySelector('input[id^="inatLng"]'));
  const radius = /** @type {HTMLInputElement} */ (card.querySelector('input[id^="inatRadius"]'));
  // A manually changed point needs a fresh estimate.
  for (const field of [latitude, longitude]) field.addEventListener('input', () => { radius.value = ''; });
  const privacy = /** @type {HTMLSelectElement} */ (card.querySelector('select[id^="inatGeo"]'));
  box.checked = item.latitude !== '' || item.longitude !== '';
  function refresh() {
    latitude.disabled = longitude.disabled = !box.checked;
    const lat = latitude.value.trim();
    const lng = longitude.value.trim();
    const empty = !box.checked || (!lat && !lng);
    const badLat = !empty && !(lat && Math.abs(Number(lat)) <= 90);
    const badLng = !empty && !(lng && Math.abs(Number(lng)) <= 180);
    radius.disabled = empty || badLat || badLng;
    const badRadius = !radius.disabled && !!radius.value.trim() && !validRadius(Number(radius.value));
    radius.setAttribute('aria-invalid', String(badRadius));
    const invalid = badLat || badLng || badRadius;
    privacy.disabled = empty || invalid;
    latitude.setAttribute('aria-invalid', String(badLat));
    longitude.setAttribute('aria-invalid', String(badLng));
    hint.classList.toggle('error', invalid);
    hint.textContent = badRadius ? 'Enter a whole number from 1 to 20,015,087 meters or leave accuracy blank.'
      : invalid ? 'Enter a valid latitude and longitude or clear both.'
      : empty ? 'No coordinates will be sent.'
      : privacy.value === 'private' ? 'iNaturalist receives the exact location and hides it from public view.'
      : privacy.value === 'obscured' ? 'iNaturalist receives the exact location and shows a nearby point publicly.'
      : 'Anyone may see the exact location.';
  }
  for (const field of [box, latitude, longitude, radius, privacy]) field.addEventListener('input', refresh);
  refresh();
}

/** @typedef {{id: number, filename: string, timestamp?: string}} LibraryPhoto */

/**
 * What the library picker offers. ``folderId`` and ``focusId`` open it on one
 * folder in shot order at the page holding that photo; the user can widen it
 * to the whole library.
 * @typedef {{used: Set<number>, prompt: string, folderId?: number | null, focusId?: number,
 *   returnFocus?: () => HTMLElement | null}} PickerOptions
 */

/**
 * Keep the review controls mounted so switching to the library cannot reset edits.
 * @param {HTMLButtonElement} add @param {InatQueueItem[]} queue
 * @param {(photoId: number) => Promise<InatQueueItem>} prepare
 * @param {(item: InatQueueItem) => void} append
 */
export function chooseObservation(add, queue, prepare, append) {
  const used = new Set(queue.flatMap(item => [item.photo_id, ...item.additional_photo_ids]));
  choosePhoto(add, {used, prompt: 'Choose a photo for a new observation.'}, prepare, append);
}

/**
 * One thumbnail in the library picker.
 * @param {LibraryPhoto} photo @param {boolean} used @param {boolean} inFolder
 * @param {() => void} onSelect
 */
function libraryButton(photo, used, inFolder, onSelect) {
  const button = document.createElement('button');
  button.type = 'button';
  button.disabled = used;
  // Frames in one folder usually share a date, so show their time there.
  const when = inFolder ? photo.timestamp?.slice(11, 19) : photo.timestamp?.slice(0, 10);
  button.innerHTML = `<img src="/thumbnails/${photo.id}.jpg" alt=""><span>${escapeHtml(photo.filename)}</span>
    <small>${used ? 'Already added' : escapeHtml(when || '')}</small>`;
  button.addEventListener('click', onSelect);
  return button;
}

/**
 * Replace the review with a page of library photos. ``add`` becomes the
 * Back to review button until a photo is chosen or the user goes back.
 * @template T
 * @param {HTMLButtonElement} add @param {PickerOptions} options
 * @param {(photoId: number) => Promise<T>} prepare @param {(value: T) => void} accept
 */
export function choosePhoto(add, options, prepare, accept) {
  const label = add.textContent;
  const reopen = add.onclick;
  const scoped = options.folderId != null;
  const panel = document.createElement('div');
  panel.id = 'inatPicker';
  panel.innerHTML = `<form><input type="search" placeholder="Search by filename" aria-label="Search by filename">
    <button class="inat-secondary">Search</button></form>
    ${scoped ? '<label class="inat-scope"><input type="checkbox" checked> Only photos from the same folder</label>' : ''}
    <p role="status"></p><div class="inat-library"></div>
    <div class="inat-pages"><button class="inat-secondary">Previous</button>
      <button class="inat-secondary">Next</button></div>`;
  document.getElementById('inatCards')?.before(panel);
  // The caller may have hidden or disabled ``add`` (e.g. after a partial
  // submission); the picker still needs a working way back to the review.
  const wasHidden = add.hidden;
  const wasDisabled = add.disabled;
  add.hidden = false;
  add.disabled = false;
  add.textContent = 'Back to review';
  const search = /** @type {HTMLInputElement} */ (panel.querySelector('input'));
  const folder = /** @type {HTMLInputElement | null} */ (panel.querySelector('.inat-scope input'));
  const status = /** @type {HTMLElement} */ (panel.querySelector('p'));
  const grid = /** @type {HTMLElement} */ (panel.querySelector('.inat-library'));
  const previous = /** @type {HTMLButtonElement} */ (panel.querySelector('.inat-pages button'));
  const next = /** @type {HTMLButtonElement} */ (panel.querySelector('.inat-pages button:last-child'));
  let page = 1;
  let query = '';
  let request = 0;
  function back() {
    panel.remove();
    add.textContent = label;
    add.onclick = reopen;
    add.hidden = wasHidden;
    add.disabled = wasDisabled;
    (options.returnFocus?.() || add).focus();
  }
  add.onclick = back;

  /** @param {number} id */
  async function select(id) {
    panel.inert = true;
    status.textContent = 'Preparing photo for review…';
    try {
      const value = await prepare(id);
      if (!panel.isConnected) return;
      back();
      accept(value);
    } catch (error) {
      status.textContent = error instanceof Error ? error.message : 'Could not prepare this photo.';
      panel.inert = false;
    }
  }

  /** @param {number} target @param {boolean} [focus] */
  async function load(target, focus = false) {
    const current = ++request;
    previous.disabled = next.disabled = true;
    grid.replaceChildren();
    status.textContent = 'Loading library…';
    const rules = query ? [{field: 'filename', op: 'contains', value: query}] : [];
    const inFolder = scoped && folder?.checked;
    try {
      const result = await /** @type {Promise<{photos: LibraryPhoto[], total: number, page?: number}>} */ (safeFetch('/api/photos/query', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({
          rules, page: target, per_page: 12, sort: inFolder ? 'date' : 'date_desc',
          ...(inFolder ? {folder_id: options.folderId} : {}),
          ...(focus && options.focusId != null ? {focus_photo_id: options.focusId} : {}),
        }),
      }, {toast: false}));
      if (current !== request || !panel.isConnected) return;
      page = result.page || target;
      previous.disabled = page === 1;
      next.disabled = page * 12 >= result.total;
      panel.querySelector('.inat-pages')?.toggleAttribute('hidden', previous.disabled && next.disabled);
      status.textContent = result.total ? options.prompt : 'No matching photos.';
      for (const photo of result.photos) {
        grid.append(libraryButton(photo, options.used.has(photo.id), Boolean(inFolder), () => select(photo.id)));
      }
    } catch (error) {
      if (current === request) status.textContent = error instanceof Error ? error.message : 'Could not load photos.';
    }
  }
  panel.querySelector('form')?.addEventListener('submit', event => {
    event.preventDefault();
    query = search.value.trim();
    load(1);
  });
  folder?.addEventListener('change', () => load(1, true));
  previous.onclick = () => load(page - 1);
  next.onclick = () => load(page + 1);
  search.focus();
  load(1, true);
}
