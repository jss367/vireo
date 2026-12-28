import {button, caption, contactSheet, matchControls} from './review.js';
import {closeInatModal, estimateSuffix, openExternalLink, openLightbox, safeFetch, showPhotoMenu, submitToInat, thumbnail, timeAgo} from './shared.js';

/** @typedef {{login: string, taxon_ids: number[], refreshed_at: string}} Observer */
/** @typedef {{species: string, scientific_name: string, common_name: string, inat_id: number,
 * taxon_id: number, taxon_rank: string, best: CandidatePhoto, photo_count: number, preparation?: PreparedSpecies}} QueueEntry */

// Reuse the comparison controls between Library refreshes. The panel is
// detached when switching tools, so it cannot intercept other pages' events.
const template = /** @type {HTMLTemplateElement|null} */ (document.getElementById('inatTemplate'));
const panel = /** @type {HTMLElement} */ ((template?.content || document).querySelector('#inatComparison'));
/** @type {Record<string,unknown>|undefined} */ let source;
/** @type {AbortSignal|undefined} */ let signal;

const form = /** @type {HTMLFormElement} */ (panel.querySelector('#account'));
const input = /** @type {HTMLInputElement} */ (panel.querySelector('#login'));
const status = /** @type {HTMLElement} */ (panel.querySelector('#status'));
const summary = /** @type {HTMLElement} */ (panel.querySelector('#summary'));
const queue = /** @type {HTMLElement} */ (panel.querySelector('#queue'));
const receipt = /** @type {HTMLElement} */ (panel.querySelector('#receipt'));
const batch = /** @type {HTMLElement} */ (panel.querySelector('#inatBatch'));
const prepareAll = /** @type {HTMLButtonElement} */ (panel.querySelector('#inatPrepareAll'));
const counts = /** @type {HTMLElement} */ (panel.querySelector('#inatBatchCounts'));
const progress = /** @type {HTMLElement} */ (panel.querySelector('#inatBatchProgress'));
/** @type {WeakMap<QueueEntry, () => void>} */ const updateRow = new WeakMap();
/** @type {WeakMap<QueueEntry, HTMLElement>} */ const rowOf = new WeakMap();
let reviewJump = -1;
/** @type {QueueEntry[]} */ let shown = [];
/** @type {number | null} */ let batchGeneration = null;
let showBatchResult = false;
const storageKey = 'vireo.inaturalist.observer';
/** @type {Observer | undefined} */ let snapshot;
/** @type {QueueEntry[] | undefined} */ let entries;
let generation = 0;
let preparation = 0;
let pendingLogin = '';

/** @param {string} id */
function select(id) { return /** @type {HTMLSelectElement} */ (panel.querySelector('#' + id)); }
/** @param {string} id */
function date(id) { return /** @type {HTMLInputElement} */ (panel.querySelector('#' + id)); }
const classic = template ? null : {folder:select('folder'), start:date('date-from'), end:date('date-to')};
// Templates stay Jinja-free, so the shared markup is adapted here: the Library
// supplies folder and date scope itself and uses the location only for nearby checks.
const hint = template ? /** @type {HTMLElement} */ (panel.querySelector('#comparisonScope')) : null;
const area = template ? /** @type {HTMLElement} */ (panel.querySelector('#comparisonArea')) : null;
let comparisonPhotos = '';
const location = select('location');
const view = select('view');
if (hint && area) {
  hint.hidden = false;
  /** @type {HTMLButtonElement} */ (form.querySelector('button')).textContent = 'Refresh observations';
  for (const filter of panel.querySelectorAll('[data-classic-filter]')) filter.remove();
  /** @type {HTMLLabelElement} */ (area.querySelector('label')).textContent = 'Check observations within 10 km of';
  location.replaceChildren(new Option('Choose a location…', ''));
  area.hidden = true;
  panel.querySelector('#comparisonView')?.after(area);
}
/** @type {Set<number>} */ let nearby = new Set();

function tripParams() {
  const params = new URLSearchParams({trip: '1'});
  // In the Library the area picker only scopes the observer lookup.
  if (!classic) return params;
  const {folder, start, end} = classic;
  for (const [key, value] of Object.entries({folder_id: folder.value, location_id: location.value,
    date_from: start.value, date_to: end.value})) if (value) params.set(key, value);
  return params;
}

/** @param {string} message */
function report(message) { status.textContent = message; }

/** @template T @param {string} url @returns {Promise<T>} */
function tripList(url) {
  return safeFetch(url, source ? {
    method:'POST', headers:{'Content-Type':'application/json'}, signal,
    body:JSON.stringify({library_source:source}),
  } : undefined);
}

/** @returns {Promise<{species: QueueEntry[]}>} */
function tripSpecies() {
  return tripList('/api/life-list?photos_per_species=1&' + tripParams());
}

/** A review row waits for the photographer unless a second run could change it. @param {QueueEntry} entry */
function awaitsChoice(entry) {
  return entry.preparation?.state === 'review' && entry.preparation.retry === false;
}

/** Scroll to the next row that needs review, cycling through them. */
function jumpToReview() {
  const rows = shown.filter(e => e.preparation?.state === 'review');
  if (!rows.length) return;
  reviewJump = (reviewJump + 1) % rows.length;
  const target = rows[reviewJump];
  const row = target && rowOf.get(target);
  row?.scrollIntoView({block: 'center', behavior: 'smooth'});
  /** @type {HTMLElement | null | undefined} */ (row?.querySelector('.preparation'))?.focus({preventScroll: true});
}

/** Include reviews skipped by Prepare all and follow later choices in the same view.
 * @param {number} ready @param {QueueEntry[]} reviews */
function batchResult(ready, reviews) {
  const [first] = reviews;
  if (first && reviews.length === 1) {
    return (first.common_name || first.species) + ' needs your attention. Select “Needs review” to see why.';
  }
  if (reviews.length) return reviews.length + ' species need your attention. Select “Needs review” to check each one.';
  if (ready < shown.length) return 'Some comparisons are still pending. Select “Prepare all” to finish them.';
  return 'Preparation complete. Review each observation before sending.';
}

function updateBatch() {
  batch.hidden = !shown.length;
  const ready = shown.filter(e => e.preparation?.state === 'ready').length;
  const reviews = shown.filter(e => e.preparation?.state === 'review');
  const review = reviews.length;
  const changed = shown.filter(e => e.preparation?.state === 'changed' || e.preparation?.state === 'new').length;
  counts.replaceChildren(ready + ' of ' + shown.length + ' species ready');
  if (review) {
    const jump = button('Needs review (' + review + ')', jumpToReview);
    jump.className = 'link-button';
    jump.title = review === 1 ? 'Show the species that needs review' : 'Show the next species that needs review';
    counts.append(' · ', jump);
  }
  const unprepared = shown.length - ready - review - changed;
  if (changed) counts.append(' · ' + changed + ' to update');
  if (unprepared) counts.append(' · ' + unprepared + ' to prepare');
  prepareAll.disabled = batchGeneration !== null || shown.every(e => e.preparation?.state === 'ready' || awaitsChoice(e));
  if (batchGeneration !== null && batchGeneration !== generation) {
    progress.textContent = 'Preparation is running for an earlier selection. See Jobs for progress.';
  } else if (showBatchResult) {
    progress.textContent = batchResult(ready, reviews);
  }
}

/** @param {QueueEntry} entry @param {PreparedSpecies} rec */
function showRecommendation(entry, rec) {
  entry.preparation = rec;
  updateRow.get(entry)?.();
}

// A fast job may finish before the stream opens. Recheck missing rows against
// the current view without resetting photo choices or contacting iNaturalist.
/** @param {Map<number, QueueEntry>} targets */
async function recoverRecommendations(targets) {
  const current = generation;
  const missing = shown.filter(e => targets.has(e.taxon_id) && e.preparation?.state !== 'ready');
  if (!missing.length) return;
  const life = await tripSpecies();
  if (current !== generation) return;
  const fresh = new Map(life.species.map(e => [e.taxon_id, e]));
  for (const entry of missing) {
    const row = fresh.get(entry.taxon_id);
    if (row?.preparation && row.species === entry.species && row.best.id === entry.best.id
        && row.photo_count === entry.photo_count) showRecommendation(entry, row.preparation);
  }
}

prepareAll.addEventListener('click', async () => {
  const pending = shown.filter(e => e.preparation?.state !== 'ready' && !awaitsChoice(e));
  if (batchGeneration !== null || !pending.length) return;
  const targets = new Map(pending.map(entry => [entry.taxon_id, entry]));
  const current = generation;
  const scope = tripParams();
  const active = () => current === generation && panel.isConnected && String(scope) === String(tripParams());
  batchGeneration = current;
  showBatchResult = false;
  updateBatch();
  progress.textContent = 'Finding photos for ' + pending.length + ' species…';

  /** @param {string} [message] */
  function finish(message) {
    batchGeneration = null;
    if (!active()) message = '';
    showBatchResult = message === undefined;
    progress.textContent = message ?? '';
    updateBatch();
  }
  try {
    const entries = pending.map(e => ({species: e.species, taxon_id: e.taxon_id, photo_id: e.best.id}));
    /** @type {{job_id:string}} */
    const job = await safeFetch('/api/jobs/prepare-inat?' + scope, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({entries, library_source: source}),
    });
    window.safeEventSource('/api/jobs/' + encodeURIComponent(job.job_id) + '/stream', {
      onProgress: p => {
        if (!active()) return;
        const entry = p.taxon_id && targets.get(p.taxon_id);
        if (entry && p.recommendation) {
          showRecommendation(entry, p.recommendation);
          targets.delete(entry.taxon_id);
          updateBatch();
        }
        const photo = p.photo_count ? ' (' + p.photos_checked + ' checked out of ' + p.photo_count + ')' : '';
        progress.textContent = p.current + ' of ' + p.total + ' species processed'
          + (p.current_file ? ' · ' + p.current_file + photo : '') + estimateSuffix(p) + ' · Pause or cancel in Jobs';
      },
      onComplete: async done => {
        try {
          await recoverRecommendations(targets);
        } catch {
          finish('Could not refresh the comparison. Refresh this view to see saved results.');
          return;
        }
        if (done.status === 'cancelled') finish('Preparation canceled. Completed comparisons are saved.');
        else if (done.status === 'completed') finish();
        else finish((done.result?.summary || done.errors?.[0] || done.error || 'Preparation stopped.') + ' Check Jobs for details.');
      },
      quietError: true,
      onError: () => finish('Lost contact with preparation. Check Jobs before starting again.'),
    });
  } catch (error) { finish(error instanceof Error ? error.message : String(error)); }
});

async function tripOptions() {
  /** @type {[{id: number, path: string}[], {id: number, name: string, located: boolean}[]]} */
  const [folders, places] = await Promise.all([template ? [] : safeFetch('/api/folders'), safeFetch('/api/inat/locations')]);
  for (const f of folders) classic?.folder.add(new Option(f.path, String(f.id)));
  for (const p of places) {
    if (!classic && !p.located) continue;
    const option = new Option(p.name, String(p.id));
    option.dataset.located = String(p.located);
    location.add(option);
  }
  if (!classic && location.options.length === 1) {
    location.replaceChildren(new Option('No locations with coordinates', ''));
    location.disabled = true;
  }
}

function comparisonMode() {
  if (!hint || !area) return;
  const regional = view.value === 'places';
  area.toggleAttribute('hidden', !regional);
  if (view.value === 'unmatched') {
    hint.textContent = 'Review labels in ' + comparisonPhotos + ' that need an iNaturalist match.';
  } else {
    hint.textContent = 'Comparing ' + comparisonPhotos + ' with your all-time iNaturalist observations' +
      (regional ? ' near the selected location.' : '.');
  }
}

function readSnapshot() {
  try {
    const stored = JSON.parse(localStorage.getItem(storageKey) || 'null');
    if (stored?.login && Array.isArray(stored.taxon_ids)) return stored;
  } catch { /* A refresh restores an unavailable cache. */ }
}

/** Fill in the username saved in config.json when this browser has no observer cache. */
async function restoreSavedLogin() {
  try {
    const config = /** @type {{inat_login?: unknown}} */ (await safeFetch('/api/config'));
    const login = typeof config.inat_login === 'string' ? config.inat_login : '';
    if (!login || input.value.trim() || !panel.isConnected || signal?.aborted) return;
    input.value = login;
    load(false);
  } catch { /* The user can still type the username. */ }
}

function saveSnapshot() {
  try { localStorage.setItem(storageKey, JSON.stringify(snapshot)); } catch { /* Session still works. */ }
}

/** @param {HTMLElement} panel @param {PreparedSpecies} rec @param {number} selected
 * @param {(id: number) => void} selectPhoto */
function appendChoices(panel, rec, selected, selectPhoto) {
  const choices = (rec.photos || []).slice().sort((a, b) => Number(b.id === rec.inat) - Number(a.id === rec.inat));
  for (const photo of choices) {
    const choice = button('', () => {
      if (choices.length === 1) return openLightbox(photo.id, photo.filename, choices);
      selectPhoto(photo.id);
      for (const item of panel.querySelectorAll('.choice')) item.setAttribute('aria-pressed', String(item === choice));
    });
    choice.className = 'choice';
    if (choices.length > 1) choice.setAttribute('aria-pressed', String(selected === photo.id));
    const image = document.createElement('img');
    image.src = thumbnail(photo);
    image.alt = '';
    image.loading = 'lazy';
    const name = rec.alternative ? (photo.id === rec.alternative ? 'Alternative · ' : 'Recommended · ')
      : rec.primary === rec.inat ? '' : photo.id === rec.inat ? 'iNaturalist · ' : 'Website · ';
    choice.append(image, name + caption(photo));
    panel.append(choice);
  }
}

/** Say why a row needs review and offer the photo Vireo held back, if any.
 * @param {HTMLElement} panel @param {PreparedSpecies} rec @param {(ids: number[]) => unknown} send */
function appendReview(panel, rec, send) {
  const state = document.createElement('span');
  state.className = 'details problem';
  state.textContent = 'Needs review · ' + (rec.problem || 'Choose a photo manually or retry');
  panel.append(state);
  const photos = rec.photos || [];
  const initial = photos.find(p => p.id === rec.inat) || photos.find(p => p.id === rec.primary);
  if (initial) {
    let held = initial;
    const sendHeld = button('Send ' + held.filename + ' anyway', () => send([held.id]));
    appendChoices(panel, rec, held.id, id => {
      held = photos.find(p => p.id === id) || held;
      sendHeld.textContent = 'Send ' + held.filename + ' anyway';
    });
    panel.append(sendHeld);
  }
}

/** @param {QueueEntry} entry @param {string} login @param {URLSearchParams} scope
 * @param {(ids: number[]) => unknown} send */
function prepareBest(entry, login, scope, send) {
  const panel = document.createElement('div');
  panel.className = 'preparation';
  panel.tabIndex = -1;
  panel.setAttribute('aria-live', 'polite');
  const prepare = button('', compare);
  let label = '';
  let requested = 0;

  function display() {
    const rec = entry.preparation;
    panel.hidden = entry.photo_count === 1 && !rec;
    const ready = rec?.state === 'ready';
    const review = rec?.state === 'review';
    if (!ready || !rec.photos?.some(p => p.id === requested)) requested = ready && rec.inat || 0;
    label = ready ? 'Review observation' : rec?.state === 'new' ? 'Compare ' + rec.count + ' new '
      + (rec.count === 1 ? 'photo' : 'photos') : rec?.state === 'changed' ? 'Update comparison'
      : review ? 'Try again' : 'Prepare best photo';
    prepare.textContent = label;
    panel.replaceChildren();
    const state = document.createElement('span');
    state.className = ready ? 'ready' : 'details';
    if (ready) {
      state.textContent = rec.alternative ? '✓ Ready · Compare photos'
        : rec.primary === rec.inat ? '✓ Ready · Same photo for both' : '✓ Ready · Choose a photo';
      panel.append(state);
      appendChoices(panel, rec, requested, id => { requested = id; });
    } else if (review) {
      appendReview(panel, rec, send);
    }
    // Rerunning an unchanged comparison returns the same answer.
    if (!review || rec.retry !== false) panel.append(prepare);
    if ((ready || rec?.state === 'changed') && rec.reason) {
      const reason = document.createElement('small');
      reason.textContent = rec.reason;
      panel.append(reason);
    }
  }
  async function compare() {
    const current = ++preparation;
    const active = () => current === preparation && prepare.isConnected && String(scope) === String(tripParams());
    function finish(message = '') {
      prepare.disabled = false;
      prepare.textContent = label;
      if (message && active()) report(message);
    }
    report('');
    prepare.disabled = true;
    prepare.textContent = 'Comparing…';
    try {
      /** @type {{job_id:string}} */
      const job = await safeFetch('/api/jobs/prepare-inat?' + scope, {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({species: entry.species, taxon_id: entry.taxon_id, photo_id: entry.best.id, login, library_source: source}),
      });
      window.safeEventSource('/api/jobs/' + encodeURIComponent(job.job_id) + '/stream', {
        onProgress: p => { prepare.textContent = 'Comparing photos · ' + p.current + ' of ' + p.total + estimateSuffix(p); },
        onComplete: done => {
          finish();
          if (!active()) return;
          const result = done.result;
          const selected = requested;
          const rec = result?.recommendation;
          if (rec) {
            showRecommendation(entry, rec);
            updateBatch();
          }
          const prep = result?.preparation;
          const note = prep ? prep.compared.toLocaleString() + (prep.compared === 1 ? ' candidate checked' : ' candidates checked')
            + (prep.measurements_reused ? ' · Reused measurements for ' + prep.measurements_reused
              + (prep.measurements_reused === 1 ? ' photo' : ' photos') : '')
            + (prep.measurement_note ? ' · ' + prep.measurement_note : '') : '';
          if (done.status !== 'completed' || !result?.photo_id || !result.publication_token) {
            const message = done.error || rec?.problem || result?.errors?.[0] || 'No photo prepared. Pick a view to send.';
            report(note ? message + ' ' + note : message);
            return;
          }
          const chosen = rec?.photos?.find(p => p.id === selected);
          if (rec && (rec.state === 'review' || (selected && !chosen)
              || (!selected && (rec.alternative || rec.primary !== rec.inat)))) {
            report(rec.state === 'review' ? rec.problem || 'This species needs review.'
              : 'Review the recommendations and choose the photo for this observation.');
            return;
          }
          submitToInat(chosen?.id ?? result.photo_id, {login, name: entry.scientific_name, id: entry.inat_id,
            trip:String(scope), source, preparation: chosen?.token ?? result.publication_token, note});
        },
        quietError: true,
        onError: () => finish('Lost contact with the preparation job. Check Jobs for details.'),
      });
    } catch (error) { finish(error instanceof Error ? error.message : String(error)); }
  }
  updateRow.set(entry, display);
  display();
  prepare.title = 'Compare photos of this species within the current filters and review the result before sending.';
  return panel;
}

/** @param {QueueEntry} entry @param {string} login */
function candidate(entry, login) {
  const row = document.createElement('article');
  row.className = 'candidate';
  const lifetime = signal;
  const active = () => row.isConnected && !lifetime?.aborted;
  /** @param {string} message */
  function reportError(message) {
    if (active()) report(message);
  }
  const photos = [entry.best];
  let index = 0;
  const image = document.createElement('img');
  image.loading = 'lazy';
  image.alt = '';
  const preview = button('', () => {
    const photo = photos[index];
    if (!photo) return;
    openLightbox(photo.id, photo.filename, photos);
  });
  preview.className = 'preview';
  preview.setAttribute('aria-label', 'Preview ' + entry.species);
  preview.append(image);
  /** @param {number[]} ids */
  const send = ids => {
    if (!active()) return;
    preparation++;
    return submitToInat(ids[0] ?? entry.best.id, {
      login, name: entry.scientific_name, id: entry.inat_id, trip:String(scope), source, additionalPhotoIds: ids.slice(1),
    });
  };
  preview.addEventListener('contextmenu', event => showPhotoMenu(event, photos[index] || entry.best,
    photos, entry.inat_id ? send : undefined));
  const info = document.createElement('div');
  info.className = 'info';
  const heading = document.createElement('h2');
  heading.textContent = entry.common_name || entry.species;
  const details = document.createElement('div');
  details.className = 'details';
  details.textContent = entry.scientific_name;
  const filename = document.createElement('small');
  info.append(heading, details, filename);
  const controls = document.createElement('div');
  controls.className = 'controls';
  const previous = button('Previous', () => { index--; update(); });
  const scope = tripParams();
  /** @type {Promise<void> | undefined} */ let fetching;
  async function fetchPage() {
    const params = new URLSearchParams(scope);
    for (const [k, v] of Object.entries({species: entry.species, taxon_id: entry.taxon_id ?? 'none',
      offset: photos.length, limit: 24})) params.set(k, String(v));
    /** @type {{photos: CandidatePhoto[], photo_count: number}} */
    const page = await tripList('/api/life-list/species?' + params);
    photos.push(...page.photos);
    entry.photo_count = page.photo_count;
  }
  function more() {
    fetching ??= fetchPage().finally(() => { fetching = undefined; });
    return fetching;
  }
  const next = button('Next', async () => {
    previous.disabled = next.disabled = true;
    try {
      if (index + 1 === photos.length) await more();
      if (index + 1 < photos.length) index++;
    } catch (error) {
      reportError(error instanceof Error ? error.message : String(error));
    } finally { update(); }
  });
  const position = document.createElement('span');
  function update() {
    const photo = photos[index];
    if (!photo) return;
    image.src = thumbnail(photo);
    filename.textContent = caption(photo);
    position.textContent = (index + 1) + ' / ' + entry.photo_count;
    previous.disabled = index === 0;
    next.disabled = index + 1 >= entry.photo_count;
  }
  update();
  if (entry.photo_count > 1) controls.append(previous, position, next);
  row.append(preview, info, controls);
  rowOf.set(entry, row);
  if (view.value === 'unmatched') {
    details.textContent = entry.taxon_rank ? 'Matched rank: ' + entry.taxon_rank + ' · No linked iNaturalist species'
      : 'No linked taxon';
    row.append(matchControls(entry.species, () => photos[index] || entry.best, () => {
      if (active()) load(false);
    }, reportError));
  } else {
    row.append(button(entry.photo_count > 1 ? 'Send this photo' : 'Send to iNaturalist',
      () => send([(photos[index] || entry.best).id])));
    row.append(prepareBest(entry, login, scope, send));
    if (entry.photo_count > 1) row.append(contactSheet(photos, more,
      () => photos.length < entry.photo_count, send, reportError));
  }
  return row;
}

function render() {
  if (!snapshot || !entries) return;
  const covered = new Set(snapshot.taxon_ids);
  const comparable = entries.filter(entry => entry.taxon_rank === 'species' && entry.inat_id);
  const unmatched = entries.filter(entry => !entry.inat_id || entry.taxon_rank !== 'species');
  let visible;
  let description;
  switch (view.value) {
    case 'observed':
      visible = comparable.filter(entry => covered.has(entry.inat_id));
      description = ' of ' + comparable.length + ' linked species already observed.';
      break;
    case 'places':
      visible = comparable.filter(entry => covered.has(entry.inat_id) && !nearby.has(entry.inat_id));
      description = ' species already posted elsewhere with no public record within 10 km of this location.';
      break;
    case 'unmatched':
      visible = unmatched;
      description = ' labels to review.';
      break;
    default:
      visible = comparable.filter(entry => !covered.has(entry.inat_id));
      description = ' of ' + comparable.length + ' linked species missing from your observations.';
  }
  visible.sort((a, b) => (a.common_name || a.species).localeCompare(b.common_name || b.species));
  const refreshed = document.createElement('time');
  refreshed.dateTime = snapshot.refreshed_at;
  refreshed.title = new Date(snapshot.refreshed_at).toLocaleString();
  refreshed.textContent = classic ? refreshed.title : timeAgo(refreshed.dateTime);
  const count = document.createElement('strong');
  count.textContent = visible.length + description;
  summary.replaceChildren(snapshot.login + ' · Last refreshed ', refreshed, ' · ', count);
  if (view.value !== 'unmatched' && unmatched.length) summary.append(' ', button('Review ' + unmatched.length + ' unmatched labels', () => {
    view.value = 'unmatched';
    view.dispatchEvent(new Event('change'));
  }));
  const login = snapshot.login;
  shown = view.value === 'unmatched' ? [] : visible;
  updateBatch();
  queue.replaceChildren(...visible.map(entry => candidate(entry, login)));
}

function clearBatch() {
  shown = [];
  showBatchResult = false;
  batch.hidden = true;
  progress.textContent = '';
}

/** @param {boolean} refresh */
async function load(refresh, preserveReceipt = false) {
  if (!panel.isConnected || signal?.aborted) return;
  const current = ++generation;
  const login = input.value.trim();
  clearBatch();
  queue.replaceChildren();
  summary.replaceChildren();
  entries = undefined;
  pendingLogin = '';
  const regional = view.value === 'places';
  if (regional && location.selectedOptions[0]?.dataset.located !== 'true') {
    report(location.disabled ? 'Add coordinates to a Library place to check nearby observations.' :
      'Choose a location to check your public observations within 10 km.');
    return;
  }
  if (classic && classic.start.value && classic.end.value && classic.start.value > classic.end.value) {
    report('The end date precedes the start date.');
    return;
  }
  refresh ||= snapshot?.login !== login;
  pendingLogin = login.toLowerCase();
  status.textContent = refresh ? 'Checking observations…' : 'Loading Life List…';
  try {
    const [life, account, local] = await Promise.all([
      tripSpecies(),
      refresh ? /** @type {Promise<Observer>} */ (safeFetch('/api/inat/account-species?' + new URLSearchParams({login}))) : snapshot,
      regional ? /** @type {Promise<Observer>} */ (safeFetch('/api/inat/account-species?' + new URLSearchParams({login, location_id: location.value}))) : undefined,
    ]);
    if (current !== generation || !account) return;
    nearby = new Set(local?.taxon_ids);
    entries = life.species;
    snapshot = account;
    saveSnapshot();
    input.value = snapshot.login;
    status.textContent = '';
    if (!preserveReceipt) receipt.replaceChildren();
    render();
  } catch (error) {
    if (current === generation) status.textContent = error instanceof Error ? error.message : String(error);
  } finally {
    if (current === generation) pendingLogin = '';
  }
}

document.addEventListener('inat:species-submitted', event => {
  const {detail} = /** @type {CustomEvent<{login: string, id: number, url: string}>} */ (event);
  if (!snapshot || detail.login !== snapshot.login) return;
  const reload = pendingLogin === detail.login.toLowerCase() || (!pendingLogin && view.value === 'places');
  snapshot.taxon_ids.push(detail.id);
  saveSnapshot();
  if (!panel.isConnected || signal?.aborted) return;
  const link = document.createElement('a');
  link.href = detail.url;
  link.target = '_blank';
  link.dataset.externalLink = '';
  link.textContent = 'View observation on iNaturalist';
  receipt.replaceChildren(link);
  link.addEventListener('click', event => openExternalLink(event, link.href));
  if (reload) load(false, true);
  else render();
});

let initialized = false;
/** @param {HTMLElement} [host] @param {Record<string,unknown>} [selection] @param {AbortSignal} [lifetime]
 * @param {string} [photos] */
export function showComparison(host, selection, lifetime, photos = '') {
  source = selection && structuredClone(selection);
  signal = lifetime;
  host?.append(panel);
  comparisonPhotos = photos;
  comparisonMode();
  if (!initialized) {
    initialized = true;
    tripOptions().catch(e => report(String(e)));
    const fields = classic ? [classic.folder, classic.start, classic.end, location, view] : [location, view];
    for (const field of fields) field.addEventListener('change', () => {
      comparisonMode();
      if (input.value.trim()) load(false);
    });
    form.addEventListener('submit', event => { event.preventDefault(); load(true); });
    snapshot = readSnapshot();
    if (snapshot) input.value = snapshot.login;
    else restoreSavedLogin();
  }
  const timer = signal && setInterval(() => {
    const refreshed = summary.querySelector('time');
    if (refreshed && refreshed.textContent !== timeAgo(refreshed.dateTime)) {
      refreshed.textContent = timeAgo(refreshed.dateTime);
    }
  }, 60000);
  signal?.addEventListener('abort', () => {
    clearInterval(timer);
    generation++;
    preparation++;
    // The navbar owns the dialog and any pending photo preparation.
    closeInatModal();
    entries = undefined;
    pendingLogin = '';
    panel.remove();
    clearBatch();
    queue.replaceChildren();
    summary.replaceChildren();
    receipt.replaceChildren();
    status.textContent = 'Enter your username to compare your Life List with your iNaturalist observations.';
  }, {once:true});
  if (input.value.trim()) load(false);
}
