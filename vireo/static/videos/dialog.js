// The Manage videos dialog (_videos.html), shared by the Library and Browse.
// A page loads it when it is needed and passes connectVideos() what differs
// there: its folders, and what to do with the clips once they are read.
import { clipDuration } from './clips.js';

/** @typedef {import('./clips.js').Clip} Clip */
/**
 * @typedef {object} VideoPage
 * @property {() => Promise<{paths: string[], current: string}>} folders paths to suggest, and the one the page is showing or ''
 * @property {URLSearchParams} link the address the page opened with; video_id, version and seconds name one moment
 * @property {(clips: Clip[], play: (clip: Clip, ordered: Clip[]) => void) => void} [changed]
 * @property {() => void} [unavailable]
 * @property {() => void} [edited] a clip was reviewed or identified, or a scan finished
 */
const { safeFetch, VireoTextSearch } = window;
const dialog = /** @type {HTMLDialogElement} */ (document.getElementById('videoLibrary'));
/** @param {string} id */
function element(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}
/** @param {string} id */
function field(id) {
  return /** @type {HTMLInputElement} */ (element(id));
}
const player = /** @type {HTMLVideoElement} */ (element('videoPlayer'));
const status = element('videoStatus');
const grid = element('videoGrid');
const reviewForm = element('videoReview');
/** @type {Clip[]} */
let clips = [];
/** @type {Clip[]} */
let visible = [];
/** @type {Clip | null} */
let current = null;
let session = 0;
/** @type {VideoPage} */
let host;
let linkedVideo = 0;
// The page is showing clips it read itself, so this list may be older or empty.
let outdated = false;
// Position to restore whenever the current clip's source (re)loads, e.g. after a proxy fallback.
let startAt = 0;
const speciesInput = field('sightingSpecies');
const offerSpecies = VireoTextSearch.bindSpeciesSuggestions(speciesInput);
const sightingPanel = element('videoSightings');

/** @param {Clip} clip @param {string} action */
function url(clip, action) {
  return '/api/videos/' + clip.id + '/' + action + '?v=' + clip.version;
}

/** @param {Clip} clip */
function matches(clip) {
  const query = field('videoSearch').value.trim();
  const flag = field('videoFilter').value;
  if (flag === 'stars' ? clip.rating < 4 : flag && clip.flag !== flag) return false;
  if (query && !VireoTextSearch.matchesFields(
    [clip.path, clip.captured, ...clip.keywords, ...(clip.sightings || []).map(s => s.species)], query,
  )) return false;
  switch (field('videoFormat').value) {
    case '4k': return Math.max(clip.width || 0, clip.height || 0) >= 3840;
    case 'fast': return (clip.fps || 0) >= 50;
    case 'short': return !!clip.duration && clip.duration < 60;
    default: return true;
  }
}

function renderGrid() {
  visible = clips.filter(matches);
  grid.replaceChildren();
  for (const clip of visible) {
    const card = document.createElement('button');
    const poster = document.createElement('img');
    poster.loading = 'lazy';
    poster.alt = '';
    if (!clip.warning) poster.src = url(clip, 'poster');
    card.title = clip.path;
    card.append(poster, [clip.name, clipDuration(clip.duration), '★'.repeat(clip.rating),
      clip.flag === 'none' ? '' : clip.flag, clip.warning].filter(Boolean).join(' · '));
    card.addEventListener('click', () => openClip(clip));
    grid.append(card);
  }
  if (linkedVideo && dialog.open) openLinkedVideo();
  if (!visible.length) grid.textContent = clips.length ? 'No matching clips.' : 'Scan a folder of MP4 or MOV files, or copy videos from Import.';
}

/** @param {Clip} clip */
function details(clip) {
  element('videoInfo').textContent = [clip.path, clip.captured, clip.location, clip.codec,
    clip.width && clip.width + ' × ' + clip.height, clip.fps && clip.fps.toFixed(2) + ' fps',
    ...clip.keywords].filter(Boolean).join(' · ');
  field('videoRating').value = String(clip.rating);
  field('videoFlag').value = clip.flag;
  field('videoKeywords').value = '';
}

/** @param {Clip | undefined} clip */
function openClip(clip) {
  if (!clip) return;
  session++;
  hideFrame();
  current = clip;
  startAt = 0;
  element('videoList').hidden = true;
  element('videoDetail').hidden = element('videoBack').hidden = false;
  element('videoHeading').textContent = clip.name;
  field('videoPrev').disabled = visible.indexOf(clip) === 0;
  field('videoNext').disabled = visible.indexOf(clip) === visible.length - 1;
  status.textContent = clip.warning || '';
  field('videoProxy').disabled = false;
  reviewForm.inert = false;
  player.src = url(clip, 'stream');
  element('videoDownload').setAttribute('href', player.src + '&download=1');
  details(clip);
  speciesInput.value = '';
  offerSpecies([]);
  sightingPanel.inert = false;
  renderSightings(clip);
  element('videoMoments').replaceChildren();
  field('videoAnalyze').disabled = false;
  loadMoments(clip, session);
}

function stop() {
  session++;
  current = null;
  hideFrame();
  player.pause();
  player.removeAttribute('src');
  player.load();
  element('videoHeading').textContent = 'Videos';
  element('videoList').hidden = false;
  element('videoDetail').hidden = element('videoBack').hidden = true;
  status.textContent = '';
}

async function refresh() {
  const token = ++session;
  const result = await safeFetch('/api/videos');
  if (token !== session) return;
  clips = result.clips;
  outdated = false;
  host.changed?.(clips, play);
  if (dialog.open) renderGrid();
}

/** @param {string} path @param {object} body */
function post(path, body) {
  return safeFetch(path, { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body) }, {toast: false});
}

/** @param {string} id @param {number} token @param {boolean} [toEnd] keep waiting once the dialog has moved on */
async function waitForJob(id, token, toEnd = false) {
  while (toEnd || token === session) {
    const job = await safeFetch('/api/jobs/' + id, {}, {toast: false});
    if (!toEnd && token !== session) return;
    if (job.status === 'completed') return job.result;
    if (['failed', 'cancelled'].includes(job.status)) throw new Error(job.errors?.join(' ') || job.status);
    if (token === session) status.textContent = ['paused', 'pausing'].includes(job.status)
      ? 'Job is ' + job.status + '. Resume in Jobs.'
      : [job.progress?.phase || 'Working', job.progress?.current_file].filter(Boolean).join(' · ')
        + (job.progress ? window.VireoEta.estimateSuffix(job.progress) : '');
    await new Promise(resolve => setTimeout(resolve, 700));
  }
}

element('videoProxy').addEventListener('click', async () => {
  const clip = current;
  if (!clip) return;
  const token = session;
  field('videoProxy').disabled = true;
  status.textContent = 'Preparing playback copy…';
  try {
    const started = await post(url(clip, 'proxy'), {});
    await waitForJob(started.job_id, token);
    if (token !== session) return;
    startAt = player.currentTime;
    player.src = url(clip, 'proxy');
    status.textContent = 'Playing a reduced-size copy. Saved frames use the original.';
  } catch (error) {
    if (token === session) status.textContent = String(error);
  } finally {
    if (token === session) field('videoProxy').disabled = false;
  }
});

async function scan() {
  const token = ++session;
  status.textContent = 'Scanning…';
  try {
    const started = await post('/api/videos/scan', {source: field('videoSource').value.trim()});
    const result = await waitForJob(started.job_id, token, true);
    if (!result) return;
    host.edited?.();
    if (token === session) {
      status.textContent = [result.indexed + ' indexed', ...result.errors, ...result.warnings].join(' · ');
    } else if (dialog.open) {
      // Leave the clip or list now showing alone. All clips reads the list again.
      outdated = true;
      return;
    }
    await refresh();
  } catch (error) {
    if (token === session) status.textContent = String(error);
  }
}

async function saveReview() {
  const clip = current;
  if (!clip || reviewForm.inert) return;
  const token = session;
  // A successful save refreshes the fields, so do not accept edits it would erase.
  reviewForm.inert = true;
  try {
    const review = await post(url(clip, 'review'), {
      previous: {flag: clip.flag, rating: clip.rating, keywords: clip.keywords},
      rating: Number(field('videoRating').value), flag: field('videoFlag').value,
      keywords: field('videoKeywords').value.split(',').map(k => k.trim()).filter(Boolean),
    });
    Object.assign(clip, review);
    host.changed?.(clips, play);
    host.edited?.();
    if (token !== session) return;
    details(clip);
    status.textContent = 'Saved to ' + clip.name + '.xmp';
  } catch (error) {
    if (token === session) status.textContent = String(error);
  } finally {
    if (token === session) reviewForm.inert = false;
  }
}

function showLibrary() {
  field('videoSource').value = '';
  void suggestFolders();
  dialog.showModal();
  grid.replaceChildren();
}

async function suggestFolders() {
  try {
    const {paths, current} = await host.folders();
    element('videoFolders').replaceChildren(...paths.map(path => new Option(path, path)));
    if (!field('videoSource').value) field('videoSource').value = current;
  } catch { /* A path can still be typed. */ }
}

/** @param {Clip} clip @param {Clip[]} ordered */
function play(clip, ordered) {
  showLibrary();
  visible = ordered;
  openClip(clip);
}

/** Play a clip the page read itself. @param {Clip} clip @param {Clip[]} ordered */
export function playClip(clip, ordered) {
  outdated = true;
  play(clip, ordered);
}

/** Open the moment the address names, or read the clips for a page that shows them. @param {VideoPage} page */
export function connectVideos(page) {
  host = page;
  linkedVideo = Number(host.link.get('video_id'));
  if (linkedVideo) manageVideos();
  else if (host.changed) refresh().catch(() => host.unavailable?.());
}

export function manageVideos(scan = false) {
  showLibrary();
  if (scan) field('videoSource').focus();
  const reading = refresh(), token = session;
  reading.catch(error => {
    host.unavailable?.();
    if (token === session) status.textContent = String(error);
  });
}

dialog.addEventListener('keydown', event => event.stopPropagation());
dialog.addEventListener('close', stop);
element('videoClose').addEventListener('click', () => dialog.close());
element('videoBack').addEventListener('click', () => {
  stop();
  if (!outdated) return renderGrid();
  status.textContent = 'Loading videos…';
  const reading = refresh(), token = session;
  /** @param {string} text */
  const report = text => { if (token === session) status.textContent = text; };
  reading.then(() => report(''), error => report(String(error)));
});
element('videoNext').addEventListener('click', () => { if (current) openClip(visible[visible.indexOf(current) + 1]); });
element('videoPrev').addEventListener('click', () => { if (current) openClip(visible[visible.indexOf(current) - 1]); });
player.addEventListener('error', () => {
  if (!current) return;
  if (player.src.includes('/stream?')) {
    player.src = url(current, 'proxy');
    status.textContent = 'Trying the cached playback copy…';
  } else {
    status.textContent = 'Playback unavailable. Connect the original and prepare a playback copy, or download the original.';
  }
});
player.addEventListener('loadedmetadata', () => {
  if (current && startAt > 0 && startAt < player.duration) player.currentTime = startAt;
});
element('videoScan').addEventListener('submit', e => { e.preventDefault(); scan(); });
reviewForm.addEventListener('submit', e => { e.preventDefault(); saveReview(); });
for (const id of ['videoSearch', 'videoFormat', 'videoFilter']) element(id).addEventListener('input', renderGrid);


let frameTime = 0;

function hideFrame() {
  element('framePanel').hidden = true;
  element('framePreview').removeAttribute('src');
}

element('videoCapture').addEventListener('click', () => {
  if (!current) return;
  player.pause();
  frameTime = player.currentTime;
  element('framePanel').hidden = false;
  field('frameSubmit').disabled = true;
  status.textContent = 'Decoding original…';
  element('framePreview').setAttribute('src', url(current, 'frame') + '&seconds=' + frameTime);
});
element('framePreview').addEventListener('load', () => {
  field('frameSubmit').disabled = false;
  status.textContent = 'Selected frame at ' + frameTime.toFixed(3) + ' seconds';
  element('frameSave').scrollIntoView({block: 'nearest'});
});
element('framePreview').addEventListener('error', () => {
  status.textContent = 'Frame unavailable. Try an earlier position or check FFmpeg.';
});
element('frameSave').addEventListener('submit', async event => {
  event.preventDefault();
  if (!current) return;
  const token = session;
  field('frameSubmit').disabled = true;
  try {
    const started = await post(url(current, 'frame'), {seconds: frameTime, folder: field('frameFolder').value.trim()});
    const result = await waitForJob(started.job_id, token);
    if (token !== session || !result) return;
    const link = document.createElement('a');
    link.href = '/library?photo_id=' + result.photo_id;
    link.textContent = 'Open saved photo';
    status.replaceChildren(result.path + ' · ', link);
  } catch (error) {
    if (token === session) status.textContent = String(error);
  } finally {
    if (token === session) field('frameSubmit').disabled = false;
  }
});

/** @typedef {{species?: string, scientific?: string, score?: number}} Suggestion */
/** @typedef {{seconds: number, subjects: Suggestion[]}} Moment */

/** @param {Clip} clip @param {number} token */
async function loadMoments(clip, token) {
  try {
    const data = await safeFetch(url(clip, 'analysis'), {}, {toast: false});
    if (token !== session || !data.moments) return;
    const panel = element('videoMoments');
    const title = document.createElement('p');
    title.textContent = data.moments.length
      ? data.samples + ' samples · ' + data.model + ' · ★ Recommended frames'
      : 'No animals found in ' + data.samples + ' sampled frames.';
    panel.replaceChildren(title);
    /** @type {Moment[]} */
    const moments = data.moments;
    for (const moment of moments) {
      const jump = document.createElement('button');
      const names = moment.subjects.map(s => s.species || 'Animal');
      const recommended = data.picks.includes(moment.seconds);
      jump.textContent = (recommended ? '★ ' : '') + moment.seconds.toFixed(1) + 's · ' + names.join(', ');
      jump.title = moment.subjects.map(s => [s.scientific, s.score && Math.round(100 * s.score) + '%'].filter(Boolean).join(' ')).join(', ');
      jump.addEventListener('click', () => {
        player.pause();
        player.currentTime = moment.seconds;
        speciesInput.value = names.length === 1 ? moment.subjects[0]?.species || '' : '';
        offerSpecies(moment.subjects.flatMap(s => s.species ? [s.species] : []));
        field('videoCapture').click();
      });
      panel.append(jump);
    }
  } catch (error) {
    if (token === session) status.textContent = String(error);
  }
}

element('videoAnalyze').addEventListener('click', async () => {
  const clip = current;
  if (!clip) return;
  const token = session;
  field('videoAnalyze').disabled = true;
  status.textContent = 'Loading wildlife models…';
  try {
    const started = await post(url(clip, 'analysis'), {});
    await waitForJob(started.job_id, token);
    if (token !== session) return;
    status.textContent = 'Select a time, check the species, then confirm the sighting.';
    await loadMoments(clip, token);
  } catch (error) {
    if (token === session) status.textContent = String(error);
  } finally {
    if (token === session) field('videoAnalyze').disabled = false;
  }
});

speciesInput.addEventListener('focus', () => player.pause());

/** @param {Clip} clip */
function renderSightings(clip) {
  const list = element('sightingList');
  list.replaceChildren();
  for (const sighting of clip.sightings || []) {
    const row = document.createElement('div');
    const jump = document.createElement('button');
    jump.type = 'button';
    jump.textContent = '▶ ' + sighting.seconds.toFixed(2) + 's · ' + sighting.species;
    jump.addEventListener('click', () => {
      player.pause();
      player.currentTime = sighting.seconds;
    });
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.textContent = 'Remove';
    remove.addEventListener('click', () => saveSighting(clip, {remove_id: sighting.id}));
    row.append(jump, remove);
    list.append(row);
  }
}

/** @param {Clip} clip @param {{remove_id: number} | {species: string, seconds: number}} data */
async function saveSighting(clip, data) {
  if (sightingPanel.inert || current !== clip) return;
  const token = session;
  sightingPanel.inert = true;
  try {
    const result = await post(url(clip, 'sightings'), data);
    clip.sightings = result.sightings;
    host.changed?.(clips, play);
    host.edited?.();
    if (token !== session) return;
    renderSightings(clip);
    if ('species' in data) speciesInput.value = '';
    status.textContent = 'remove_id' in data ? 'Sighting removed.' : 'Sighting confirmed.';
  } catch (error) {
    if (token === session) status.textContent = String(error);
  } finally {
    if (token === session) sightingPanel.inert = false;
  }
}

element('confirmSighting').addEventListener('submit', event => {
  event.preventDefault();
  if (!current) return;
  player.pause();
  saveSighting(current, {species: speciesInput.value.trim(), seconds: player.currentTime});
});

function openLinkedVideo() {
  const clip = clips.find(c => c.id === linkedVideo && c.version === host.link.get('version'));
  linkedVideo = 0;
  const seconds = Number(host.link.get('seconds'));
  if (!clip || !Number.isFinite(seconds) || seconds < 0 || seconds >= (clip.duration || 0)) {
    status.textContent = 'This moment is unavailable in the library.';
    return;
  }
  openClip(clip);
  startAt = seconds;
  player.currentTime = seconds;
}
