import {bindExternalLinks, safeFetch} from '../navbar-shared-helpers.js';

/**
 * Observations that may already show the photo under review. The check runs
 * when a card appears and again when its species, date, location or photos
 * change. It only informs: nothing here stops a submission.
 */

/** @typedef {{observation_id: number, url: string, species: string, observed: string, image_url: string | null,
 *   photo_id: number | null, reasons: string[]}} Duplicate */
/** @typedef {{photo_id: number, matches: Duplicate[], checked: boolean, coverage: string}} DuplicateResult */
/** @typedef {{photo_id: number, additional_photo_ids: number[], taxon_name: string, taxon_id?: number, observed_on: string,
 *   latitude: number | null, longitude: number | null, positional_accuracy?: number | null}} DuplicateRequest */
/** @typedef {{key: string, matches?: Duplicate[] | undefined}} Check */

const TYPING_PAUSE = 700;

/** One open dialog. A new dialog replaces it, so late answers find it gone. */
class Session {
  /** @param {() => InatQueueItem[]} pending @param {(item: InatQueueItem) => DuplicateRequest} read */
  constructor(pending, read) {
    this.pending = pending;
    this.read = read;
    /** @type {Map<InatQueueItem, Check>} */
    this.checks = new Map();
    /** @type {ReturnType<typeof setTimeout> | undefined} */
    this.timer = undefined;
    this.running = false;
  }
}

/** @type {Session | null} */
let session = null;

/**
 * Check the open dialog's observations, starting now.
 * @param {() => InatQueueItem[]} pending observations not sent yet
 * @param {(item: InatQueueItem) => DuplicateRequest} read the details as the dialog shows them
 */
export function startDuplicateChecks(pending, read) {
  stopDuplicateChecks();
  session = new Session(pending, read);
  session.timer = setTimeout(run, 0, session);
}

export function stopDuplicateChecks() {
  clearTimeout(session?.timer);
  session = null;
  summarize();
}

/** Check again once typing pauses. Unchanged observations are not sent again. */
export function refreshDuplicateChecks() {
  if (!session) return;
  clearTimeout(session.timer);
  session.timer = setTimeout(run, TYPING_PAUSE, session);
  summarize();
}

/** Ask about one date at a time, so a long queue shows results as they arrive.
 * @param {Session} current */
async function run(current) {
  if (current.running) return;
  current.running = true;
  try {
    for (;;) {
      if (session !== current) return;
      const changed = current.pending().map(item => {
        const body = current.read(item);
        return {item, body, key: JSON.stringify(body)};
      }).filter(({item, key}) => current.checks.get(item)?.key !== key);
      const day = changed[0]?.body.observed_on;
      const group = changed.filter(({body}) => body.observed_on === day);
      if (!group.length) return;
      for (const {item, key} of group) {
        current.checks.set(item, {key});
        message(item, 'Checking for possible duplicates…');
      }
      summarize();
      await check(current, group);
    }
  } finally {
    current.running = false;
  }
}

/** @param {Session} current @param {{item: InatQueueItem, body: DuplicateRequest, key: string}[]} group */
async function check(current, group) {
  /** @type {{retry: boolean, results: DuplicateResult[]} | null} */
  let answer = null;
  try {
    answer = await safeFetch('/api/inat/possible-duplicates', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({observations: group.map(({body}) => body)}),
    }, {toast: false});
  } catch {
    // Shown on each card below, with a way to try again.
  }
  if (session !== current) return;
  group.forEach(({item, key}, index) => {
    // An edit made meanwhile is checked in the next pass.
    if (item.submitted || current.checks.get(item)?.key !== key) return;
    const result = answer?.results[index];
    current.checks.set(item, {key, matches: result?.matches || []});
    if (result) show(item, result);
    else message(item, 'Could not check for possible duplicates.');
    if (!result || answer?.retry) addRetry(current, item);
  });
  summarize();
}

/** @param {InatQueueItem} item */
function host(item) {
  return document.getElementById('inatDuplicates' + item.cardIndex);
}

/** @param {InatQueueItem} item @param {string} text */
function message(item, text) {
  const box = host(item);
  if (!box) return;
  const line = document.createElement('div');
  line.className = 'inat-hint';
  line.textContent = text;
  box.replaceChildren(line);
}

/** @param {Session} current @param {InatQueueItem} item */
function addRetry(current, item) {
  const retry = document.createElement('button');
  retry.type = 'button';
  retry.className = 'inat-link';
  retry.textContent = 'Check again';
  retry.addEventListener('click', () => {
    current.checks.delete(item);
    void run(current);
  });
  host(item)?.append(retry);
}

/** @param {InatQueueItem} item @param {DuplicateResult} result */
function show(item, result) {
  const count = result.matches.length;
  if (!count) {
    message(item, (result.checked ? 'No possible duplicates found. ' : '') + result.coverage);
    return;
  }
  message(item, result.coverage);
  const heading = document.createElement('strong');
  heading.textContent = count === 1 ? 'Possible duplicate' : count + ' possible duplicates';
  const list = document.createElement('ul');
  list.append(...result.matches.map(row));
  const box = host(item);
  box?.prepend(heading, list);
  if (box) bindExternalLinks(box);
}

/** @param {Duplicate} match */
function row(match) {
  const entry = document.createElement('li');
  const src = match.photo_id ? '/thumbnails/' + match.photo_id + '.jpg' : match.image_url;
  if (src) {
    const image = document.createElement('img');
    image.alt = '';
    image.referrerPolicy = 'no-referrer';
    image.src = src;
    entry.append(image);
  }
  const text = document.createElement('div');
  const link = document.createElement('a');
  link.href = match.url;
  link.target = '_blank';
  link.rel = 'noopener';
  link.dataset.externalLink = '';
  link.textContent = match.species + ' · ' + match.observed;
  const why = document.createElement('div');
  why.textContent = match.reasons.join(' · ');
  text.append(link, why);
  entry.append(text);
  return entry;
}

/** Mark the observations to look at when the dialog holds several. */
function summarize() {
  const line = document.getElementById('inatDuplicateSummary');
  if (!line) return;
  const items = session?.pending() || [];
  let waiting = 0;
  let found = 0;
  for (const item of items) {
    const matches = session?.checks.get(item)?.matches;
    if (!matches) waiting++;
    if (matches?.length) found++;
    document.getElementById('inatTab' + item.cardIndex)?.classList.toggle('possible-duplicate', !!matches?.length);
  }
  line.hidden = items.length < 2 || !(found || waiting);
  line.textContent = [
    found ? found + ' of ' + items.length + ' observations may already be on iNaturalist. Look for the marked photos.' : '',
    waiting ? 'Checking for possible duplicates, ' + (items.length - waiting) + ' of ' + items.length + ' done.' : '',
  ].filter(Boolean).join(' ');
}
