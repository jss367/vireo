/* Merge clips into the loaded photo window without changing photo indices,
   selection, stack membership, or the server's photo pagination. */
import { pagination } from './pagination.js';
import { state } from './state.js';
import { VireoFilter, VireoTextSearch } from './shared.js';

/** @typedef {import('./videos.js').Clip} Clip */
/** @type {Clip[]} */
let library = [];
let libraryStatus = 'Loading videos…';
/** @type {Clip[]} */
let ordered = [];
/** @type {WeakMap<Clip, HTMLButtonElement>} */
let buttons = new WeakMap();
/** @type {(clip: Clip, ordered: Clip[]) => void} */
let play;
const container = /** @type {HTMLElement} */ (document.getElementById('gridContainer'));
const grid = /** @type {HTMLElement} */ (document.getElementById('grid'));

/** @param {Clip[]} clips @param {typeof play} open */
export function setGridVideos(clips, open) {
  library = clips;
  libraryStatus = '';
  buttons = new WeakMap();
  play = open;
  renderVideoCards();
  // Species pickers list clip sightings, so recompute them whenever the
  // library changes (first load, rescan, review or sighting edits).
  VireoFilter?.refresh();
}

/** @param {number | undefined} seconds */
export function clipDuration(seconds) {
  if (!seconds) return '';
  return Math.floor(seconds / 60) + ':' + String(Math.floor(seconds % 60)).padStart(2, '0');
}

/** @param {Clip} clip @param {BrowseRule} rule */
function matchesRule(clip, rule) {
  const {field, op, value} = rule;
  if (field === 'species' || field === 'has_species') {
    if (!clip.sightings) return false;
    if (field === 'has_species') return !!clip.sightings.length === Boolean(Number(value));
    const names = (Array.isArray(value) ? value : [value]).map(v => String(v).toLowerCase());
    const contains = op === 'contains' || op === 'not_contains';
    const match = clip.sightings.some(({species}) => {
      const name = species.toLowerCase();
      return contains ? names.some(term => name.includes(term)) : names.includes(name);
    });
    return op === 'not_in' || op === 'is not' || op === 'not_contains' ? !match : match;
  }
  if (field === 'flag') {
    const match = Array.isArray(value) ? value.includes(clip.flag) : value === clip.flag;
    return op === 'not_in' || op === 'is not' ? !match : match;
  }
  if (field === 'capture_period') {
    // Dates navigation picks a year, month or day id, or 'none' for no capture time.
    if (op === 'unassigned') return !clip.captured;
    return !!clip.captured && clip.captured.replace(' ', 'T').startsWith(String(value));
  }
  const [low, high] = Array.isArray(value) ? value : [value];
  if (field === 'timestamp') {
    if (!clip.captured) return false;
    const date = clip.captured.replace(' ', 'T');
    const start = date.slice(0, String(low).length);
    if (op === 'between') return start >= String(low) && date.slice(0, String(high).length) <= String(high);
    return op === '>=' ? start >= String(low) : start <= String(low);
  }
  switch (op) {
    case '>=': return clip.rating >= Number(low);
    case '<=': return clip.rating <= Number(low);
    case 'is': return clip.rating === Number(low);
    case 'is not': return clip.rating !== Number(low);
    case 'between': return clip.rating >= Number(low) && clip.rating <= Number(high);
    default: return false;
  }
}

/** @param {Clip} clip @param {BrowseRule} node @returns {boolean} */
function matchesNode(clip, node) {
  if (!Array.isArray(node.rules)) return matchesRule(clip, node);
  const test = (/** @type {BrowseRule} */ rule) => matchesNode(clip, rule);
  if (node.mode === 'none') return !node.rules.some(test);
  return node.mode === 'any' ? node.rules.some(test) : node.rules.every(test);
}

// Filter pickers wrap an Any/None remainder in a nested group, so groups
// are supported when every rule inside them is.
/** @param {BrowseRule} rule @returns {boolean} */
function supported(rule) {
  if (Array.isArray(rule.rules)) return ['all', 'any', 'none'].includes(rule.mode || 'all') && rule.rules.every(supported);
  const op = rule.op || '';
  return (rule.field === 'species' && ['is', 'is not', 'contains', 'not_contains', 'in', 'not_in'].includes(op)) ||
    (rule.field === 'has_species' && op === 'is') ||
    (rule.field === 'flag' && ['is', 'is not', 'in', 'not_in'].includes(op)) ||
    (rule.field === 'rating' && ['>=', '<=', 'is', 'is not', 'between'].includes(op)) ||
    (rule.field === 'timestamp' && ['>=', '<=', 'between'].includes(op)) ||
    (rule.field === 'capture_period' && (op === 'under' || (op === 'unassigned' && rule.value === 'none')));
}

/** @param {BrowseRuleGroup | null} [group] */
function filteredClips(group = VireoFilter?.getRules()) {
  // A photo-specific scope must never reveal unrelated workspace clips.
  const rules = group?.rules || [];
  if (state.activeCollectionId || state.openedCollectionId || state.activeKeyword ||
      VireoFilter?.getVisual() || rules.some(rule => !supported(rule))) return null;
  const folder = state.browseFolderRows.find(f => f.id === state.activeFolderId);
  const prefix = (folder?.path || '').replaceAll('\\', '/').replace(/\/$/, '') + '/';
  return library.filter(clip => {
    if (state.activeFolderId && (!folder || !clip.path.replaceAll('\\', '/').startsWith(prefix))) return false;
    return !group || !rules.length || matchesNode(clip, group);
  });
}

// The server's filter values describe photos. Use the same scope as the
// grid for clip names, counting each species just once per matching clip.
/** @param {BrowseRuleGroup} rules @param {string} query */
export function videoSpecies(rules, query) {
  const mode = VireoFilter.getMediaType();
  const only = mode === 'videos';
  const clips = mode === 'photos' ? [] : filteredClips(rules) || [];
  const term = query.trim();
  /** @type {Map<string, {value: string, count: number}>} */
  const names = new Map();
  for (const clip of clips) {
    const seen = new Set();
    for (const {species} of clip.sightings || []) {
      const key = species.toLowerCase();
      if (seen.has(key) || (term && !VireoTextSearch.matchesFields(species, term))) continue;
      seen.add(key);
      const entry = names.get(key) || {value: species, count: 0};
      entry.count++;
      names.set(key, entry);
    }
  }
  // Return every species: the filter bar merges these with photo counts and
  // applies its own limit, so cutting here could drop a species whose photos
  // would lift it into the combined ranking.
  const values = [...names.values()].sort((a, b) => b.count - a.count || a.value.localeCompare(b.value));
  return {only, values};
}

/** @param {string} a @param {string} b */
function compare(a, b) { return a < b ? -1 : a > b ? 1 : 0; }

/** @param {Clip} clip @param {BrowsePhoto | Clip} item @param {string} sort */
function order(clip, item, sort) {
  const photo = 'filename' in item;
  const byName = compare(clip.name, photo ? item.filename : item.name);
  if (sort === 'name' || sort === 'name_desc') return sort === 'name' ? byName : -byName;
  if (sort === 'rating') return (item.rating || 0) - clip.rating || byName;
  const a = clip.captured;
  const b = photo ? item.timestamp : item.captured;
  if (!a || !b) return Number(!a) - Number(!b) || byName;
  // Catalog timestamps represent local clock time. Keep the recorded wall
  // time even if the browser runs in a different time zone.
  const date = compare(a.slice(0, 19).replace(' ', 'T'), b.slice(0, 19).replace(' ', 'T'));
  return (sort === 'date_desc' ? -date : date) || byName;
}

/** @param {string} className @param {string} text */
function label(className, text) {
  const span = document.createElement('span');
  span.className = className;
  span.textContent = text;
  return span;
}

/** @param {Clip} clip */
function videoCard(clip) {
  const cached = buttons.get(clip);
  if (cached) return cached;
  const card = document.createElement('button');
  card.type = 'button';
  card.className = 'browse-video-card';
  card.title = clip.path;
  const thumb = label('grid-card-img-wrap', '');
  if (!clip.warning) {
    const poster = document.createElement('img');
    poster.loading = 'lazy';
    poster.alt = '';
    poster.src = '/api/videos/' + clip.id + '/poster?v=' + clip.version;
    thumb.append(poster);
  }
  thumb.append(label('video-duration', '▶ ' + (clipDuration(clip.duration) || 'Video')));
  const info = label('grid-card-info', '');
  info.append(label('grid-card-name', clip.name));
  const meta = label('grid-card-meta', clip.warning ? 'Preview unavailable' : 'Video');
  if (clip.rating) meta.append(label('grid-card-rating', '★'.repeat(clip.rating)));
  if (clip.flag !== 'none') meta.append(label('video-flag', clip.flag === 'flagged' ? 'Pick' : 'Reject'));
  info.append(meta);
  const names = new Set(clip.sightings?.map(s => s.species));
  if (names.size) info.append(label('grid-card-name', [...names].join(' · ')));
  card.append(thumb, info);
  card.addEventListener('click', () => play(clip, ordered));
  buttons.set(clip, card);
  return card;
}

export function videoLibraryUnavailable(message = 'Videos unavailable. Open Manage videos to try again.') {
  if (!libraryStatus) return;
  libraryStatus = message;
  renderVideoCards();
}

function renderVideoActions(/** @type {boolean} */ only, /** @type {Clip[] | null} */ scoped) {
  const manage = document.getElementById('openVideos');
  if (manage) manage.hidden = !only;
  const empty = document.getElementById('noVideos');
  if (!empty) return;
  empty.hidden = !only || !!scoped?.length;
  if (empty.hidden) return;
  // Older templates have just the empty-state container.
  let message = document.getElementById('noVideosMessage');
  if (!message) {
    message = document.createElement('p');
    message.id = 'noVideosMessage';
    message.setAttribute('role', 'status');
    empty.prepend(message);
  }
  const scan = document.getElementById('scanVideos');
  if (scan) scan.hidden = !!libraryStatus || library.length > 0;
  message.textContent = libraryStatus || (!library.length ? 'No videos in this workspace yet.' :
    !scoped ? 'Clear photo-only filters or collections to see videos.' : 'No videos match this view.');
}

export function renderVideoCards() {
  const mode = VireoFilter.getMediaType();
  const only = mode === 'videos';
  const scoped = mode === 'photos' ? [] : filteredClips();
  const clips = scoped || [];
  if (only) VireoFilter.setVideoTotal(clips.length);
  const sort = /** @type {HTMLSelectElement} */ (document.getElementById('sortSelect')).value;
  clips.sort((a, b) => order(a, b, sort));
  container.dataset.media = mode;
  container.classList.toggle('has-videos', clips.length > 0);
  renderVideoActions(only, scoped);
  ordered = clips;
  const unused = new Set(grid.querySelectorAll('.browse-video-card'));
  grid.querySelector('.video-group')?.remove();
  placeCards(clips, sort, only, unused);
  unused.forEach(el => el.remove());
}

/** @param {Clip[]} clips @param {string} sort @param {boolean} only @param {Set<Element>} unused */
function placeCards(clips, sort, only, unused) {
  if (!clips.length) return;
  const photos = only ? [] : state.photos;
  const cards = grid.querySelectorAll(':scope > .grid-card');
  // Clips have no photo group. Keep them together before the first
  // heading so they never appear to share a photo's location or species.
  if (photos[0]?.browse_group) {
    const heading = document.createElement('h3');
    heading.className = 'browse-group video-group';
    heading.textContent = 'Videos';
    const chunk = document.createDocumentFragment();
    chunk.append(heading);
    for (const clip of clips) {
      const card = videoCard(clip);
      unused.delete(card);
      chunk.append(card);
    }
    grid.prepend(chunk);
    return;
  }
  const mixedSort = ['date', 'date_desc', 'name', 'name_desc', 'rating'].includes(sort);
  // For photo-only quality scores, put clips together after the last photo.
  let index = mixedSort ? 0 : photos.length;
  let lastIndex = -1;
  let previous = null;
  for (const clip of clips) {
    while (index < photos.length && order(clip, /** @type {BrowsePhoto} */ (photos[index]), sort) >= 0) index++;
    if (!only && index === 0 && pagination.offset > 0) continue;
    if (!only && index === photos.length && !pagination.allLoaded) break;
    const card = videoCard(clip);
    unused.delete(card);
    if (index !== lastIndex) {
      previous = cards[index - 1] || null;
      if (previous?.nextElementSibling?.classList.contains('browse-stack-tray')) previous = previous.nextElementSibling;
    }
    if (card.parentNode !== grid || card.previousElementSibling !== previous) {
      grid.insertBefore(card, previous ? previous.nextElementSibling : grid.firstElementChild);
    }
    previous = card;
    lastIndex = index;
  }
}
