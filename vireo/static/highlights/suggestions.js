// Suggested edits on the cards: which loaded photos have a suggestion Vireo
// prepared, the line above the rows that counts them, the photos that still
// need one (prepared only when the user asks), and the job that prepares them.
// ES module.

import { speciesIsSubject } from './cards.js';
import { sortedBuckets } from './loading.js';
import { otherSections } from './ordering.js';
import { render } from './render.js';
import { escapeAttr, safeFetch, showToast } from './shared.js';
import { state } from './state.js';

var JOB_POLL_MS = 2000;
/** The wait before reading again after a status read failed while a job runs. */
var FAILED_POLL_MS = 10000;
/** The most photo ids one status or prepare request names; the server accepts 20,000. */
var MAX_IDS_PER_REQUEST = 5000;

/**
 * The loaded photos a suggested edit can be made for, each once, in the
 * order the page shows them. An offline photo is left out: preparing a
 * suggestion reads the photo.
 */
function loadedPhotos() {
  var data = state.currentData;
  if (!data) return [];
  /** @type {Set<number>} */
  var seen = new Set();
  /** @type {HighlightsPhoto[]} */
  var photos = [];
  var sections = /** @type {HighlightsSection[]} */ (sortedBuckets());
  sections = sections.concat(otherSections(data));
  sections.forEach(function(section) {
    (section.photos || []).forEach(function(photo) {
      if (seen.has(photo.id) || photo.offline || !speciesIsSubject(photo)) return;
      seen.add(photo.id);
      photos.push(photo);
    });
  });
  return photos;
}

/** The first photos of each species row whose subject is that species and whose original can be read. */
function topCandidateIds() {
  /** @type {number[]} */
  var ids = [];
  ((state.currentData && state.currentData.buckets) || []).forEach(function(bucket) {
    bucket.photos.filter(function(photo) { return speciesIsSubject(photo) && !photo.offline; })
      .slice(0, state.suggestionTopPerSpecies).forEach(function(photo) {
      ids.push(photo.id);
    });
  });
  return ids;
}

/** The open suggestion a card of `photo` shows, or null. @param {HighlightsPhoto} photo */
export function openSuggestion(photo) {
  if (!speciesIsSubject(photo)) return null;
  var entry = state.suggestions[photo.id];
  return entry && entry.status === 'open' ? entry : null;
}

/** The image a card shows for a suggestion: the proposed frame. @param {HighlightSuggestion} entry */
export function suggestionCardImage(entry) {
  return (entry.image || '') + (entry.crop ? '&cropped=1' : '');
}

/** The badge a card with a suggestion carries; it opens the review. @param {HighlightsPhoto} photo */
export function suggestionBadge(photo) {
  var entry = openSuggestion(photo);
  if (!entry) return '';
  return '<button type="button" class="suggestion-badge" data-suggestion-photo="' + photo.id
    + '" title="' + escapeAttr('Suggested edit, not saved yet. ' + (entry.summary || '')) + '">Suggested edit</button>';
}

/** The loaded photos with an open suggestion, in page order. */
export function photosWithSuggestions() {
  return loadedPhotos().filter(function(photo) { return !!openSuggestion(photo); });
}

/** @param {string} id */
function el(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @param {number} count @param {string} noun */
function counted(count, noun) {
  return count + ' ' + noun + (count === 1 ? '' : 's');
}

/** The line above the rows: suggestions to review, photos without one, and the job. */
export function renderSuggestionBar() {
  var bar = el('suggestionBar');
  if (!bar) return;
  var open = photosWithSuggestions().length;
  var job = state.suggestionJob;
  var missing = job ? 0 : state.suggestionsMissing.length;
  var review = el('suggestionReviewLink');
  review.hidden = !open;
  review.textContent = counted(open, 'suggested edit') + ' to review';
  el('suggestionMissing').hidden = !missing;
  el('suggestionMissingText').textContent = missing === 1
    ? '1 top photo here has no suggested edit yet.'
    : missing + ' top photos here have no suggested edit yet.';
  // After a job that could not read some photos, the same photos are still
  // without a suggestion; the button says the next click is another attempt.
  el('suggestionPrepareBtn').textContent = state.suggestionJobFailed ? 'Try again' : 'Prepare them';
  el('suggestionJob').hidden = !job;
  if (job && (job.status === 'paused' || job.status === 'pausing')) {
    el('suggestionJobText').textContent = 'Suggested edits ' + job.status + '. Resume in Jobs.';
  } else if (job) {
    el('suggestionJobText').textContent = job.total
      ? 'Suggesting edits, ' + job.current + ' of ' + job.total
      : 'Suggesting edits…';
  }
  bar.hidden = !open && !missing && !job;
}

/** What the last status request was about, so an unchanged page asks once. */
function statusKey() {
  var flagged = loadedPhotos().filter(function(photo) { return photo.flag === 'flagged' || photo.is_highlighted; });
  return [
    loadedPhotos().map(function(photo) { return photo.id; }).join(','),
    topCandidateIds().join(','),
    flagged.map(function(photo) { return photo.id; }).join(','),
  ].join('|');
}

/** @param {Record<string, HighlightSuggestion>} photos @param {number[]} missing */
function suggestionsSignature(photos, missing) {
  return Object.keys(photos).sort().map(function(id) {
    var entry = /** @type {HighlightSuggestion} */ (photos[id]);
    return id + ':' + entry.status + ':' + (entry.revision || '');
  }).join(',') + '|' + missing.join(',');
}

/** Say how a finished job went when it did not prepare everything. @param {string} jobId */
async function reportFinishedJob(jobId) {
  /** @type {{status?: string, result?: {failed?: number, total?: number} | null} | null} */
  var job;
  try {
    job = await safeFetch('/api/jobs/' + encodeURIComponent(jobId), undefined, { toast: false });
  } catch (error) {
    return;
  }
  var result = (job && job.result) || {};
  if (job && job.status === 'failed') {
    state.suggestionJobFailed = true;
    renderSuggestionBar();
    showToast(result.failed
      ? 'Vireo could not suggest an edit for ' + result.failed + ' of ' + counted(result.total || 0, 'photo')
        + '. The Jobs panel lists them.'
      : 'Suggesting edits failed. The Jobs panel has the details.', 'error');
  }
}

/** Read the status again after `delay` ms, replacing any read already scheduled. @param {number} delay */
function schedulePoll(delay) {
  if (state.suggestionPollTimer) clearTimeout(state.suggestionPollTimer);
  state.suggestionPollTimer = setTimeout(function() { refreshSuggestions({ force: true }); }, delay);
}

/**
 * The status of `photoIds`, read in requests the server's id limit allows
 * and joined into one answer.
 *
 * @param {number[]} photoIds @param {number[]} topIds
 * @returns {Promise<HighlightSuggestionStatus>}
 */
async function fetchStatus(photoIds, topIds) {
  /** @type {HighlightSuggestionStatus | null} */
  var joined = null;
  for (var start = 0; start < photoIds.length || !joined; start += MAX_IDS_PER_REQUEST) {
    var ids = photoIds.slice(start, start + MAX_IDS_PER_REQUEST);
    var wanted = new Set(ids);
    /** @type {HighlightSuggestionStatus} */
    var part = await safeFetch('/api/edit-suggestions/status', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        photo_ids: ids,
        top_ids: topIds.filter(function(id) { return wanted.has(id); }),
      }),
    }, { toast: false });
    joined = joined ? Object.assign({}, part, {
      photos: Object.assign(joined.photos || {}, part.photos || {}),
      missing: (joined.missing || []).concat(part.missing || []),
      job: part.job || joined.job || null,
    }) : part;
  }
  return /** @type {HighlightSuggestionStatus} */ (joined);
}

/**
 * Read the suggestions of the loaded photos. It starts no work: the server
 * reads the catalog only. A response older than a newer request is dropped,
 * and so is one about photos the page no longer shows. A reload that shows
 * the same photos, top candidates, picks and highlights keeps the answer.
 *
 * @param {{force?: boolean}=} options
 */
export async function refreshSuggestions(options) {
  if (!state.currentData) return;
  var key = statusKey();
  if (!(options && options.force) && key === state.suggestionStatusKey) return;
  state.suggestionStatusKey = key;
  var seq = ++state.suggestionStatusSeq;
  /** @type {HighlightSuggestionStatus} */
  var status;
  try {
    status = await fetchStatus(loadedPhotos().map(function(photo) { return photo.id; }), topCandidateIds());
  } catch (error) {
    if (seq !== state.suggestionStatusSeq) return;
    // Ask again at the next render instead of leaving the page without badges.
    state.suggestionStatusKey = null;
    // While a job runs nothing else would read again, and its progress line
    // would stay on screen with Prepare hidden after the job ended.
    if (state.suggestionJob) schedulePoll(FAILED_POLL_MS);
    return;
  }
  if (seq !== state.suggestionStatusSeq) return;
  if (typeof status.top_per_species === 'number' && status.top_per_species !== state.suggestionTopPerSpecies) {
    // The library's setting differs from what this request assumed: ask
    // again with the right number of top photos per species.
    state.suggestionTopPerSpecies = status.top_per_species;
    return refreshSuggestions({ force: true });
  }
  if (!state.currentData || statusKey() !== key) {
    // The page now shows other photos, so this answer is not about them.
    // Forget the key: the render that follows the new data asks again.
    state.suggestionStatusKey = null;
    return;
  }
  /** @type {Record<number, HighlightSuggestion>} */
  var photos = {};
  Object.keys(status.photos || {}).forEach(function(id) {
    photos[Number(id)] = /** @type {HighlightSuggestion} */ (status.photos[id]);
  });
  var before = suggestionsSignature(state.suggestions, state.suggestionsMissing);
  var finishedJob = state.suggestionJob && (!status.job || status.job.id !== state.suggestionJob.id)
    ? state.suggestionJob.id : null;
  state.suggestions = photos;
  state.suggestionsMissing = status.missing || [];
  state.suggestionJob = status.job || null;
  if (state.suggestionPollTimer) clearTimeout(state.suggestionPollTimer);
  state.suggestionPollTimer = null;
  if (status.job) schedulePoll(JOB_POLL_MS);
  if (finishedJob) reportFinishedJob(finishedJob);
  if (before !== suggestionsSignature(photos, state.suggestionsMissing)) render();
  else renderSuggestionBar();
}

/** Start the job that prepares the photos without a suggestion. Only a click calls it. */
export async function prepareSuggestions() {
  // The rest stay counted as missing, and the button prepares them next.
  var ids = state.suggestionsMissing.slice(0, MAX_IDS_PER_REQUEST);
  var button = /** @type {HTMLButtonElement} */ (el('suggestionPrepareBtn'));
  if (!ids.length || button.disabled) return;
  button.disabled = true;
  try {
    /** @type {{job_id: string, joined: boolean, total: number}} */
    var started = await safeFetch('/api/edit-suggestions/prepare', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ photo_ids: ids }),
    });
    state.suggestionJobFailed = false;
    state.suggestionJob = { id: started.job_id, current: 0, total: started.joined ? 0 : started.total };
    renderSuggestionBar();
    await refreshSuggestions({ force: true });
  } finally {
    button.disabled = false;
  }
}

export async function cancelSuggestionJob() {
  var job = state.suggestionJob;
  if (!job) return;
  await safeFetch('/api/jobs/' + encodeURIComponent(job.id) + '/cancel', { method: 'POST' });
  await refreshSuggestions({ force: true });
}

/**
 * A card's suggestion image that fails to load falls back to the photo's
 * thumbnail; the badge stays, and the review says the preview is unavailable.
 * A region image (`cards.js`) falls back the same way and loses its "Part of
 * photo" badge, because the card then shows the whole photo. A thumbnail that
 * fails too, as an offline photo's does when none is cached, is replaced by
 * words saying so.
 *
 * @param {HTMLElement} content
 */
export function bindSuggestionImageFallback(content) {
  content.addEventListener('error', function(event) {
    var img = /** @type {HTMLImageElement} */ (event.target);
    var fallback = img && img.dataset ? img.dataset.fallbackSrc : '';
    if (!fallback) {
      if (img instanceof HTMLImageElement && img.closest('.highlights-card')) {
        var placeholder = document.createElement('div');
        placeholder.className = 'card-thumb-unavailable';
        placeholder.textContent = 'Thumbnail unavailable';
        img.replaceWith(placeholder);
      }
      return;
    }
    delete img.dataset.fallbackSrc;
    if (img.classList.contains('region')) {
      var badge = img.parentElement && img.parentElement.querySelector('.region-badge');
      if (badge) badge.remove();
    }
    img.classList.remove('suggested', 'region');
    img.src = fallback;
  }, true);
}
