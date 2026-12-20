// Loading: the undo/redo history hooks, the results fetch, the empty queue,
// and opening a burst with its seeded /group/state flags and keywords.
// ES module.

import { renderApplyState } from './apply-diff.js';
import { clearCurrent, decideCurrent, selectPhoto, undoLast } from './decisions.js';
import { rebuildFilteredSessions } from './queue-filters.js';
import {
  findInitialSession, findSessionIndexByKey, findSessionIndexByKeyIn, hasStagedChanges,
  isQueuePromptOpen, leaveReview, renderQueueControls, requestedSessionKey,
} from './queue.js';
import { renderAll, renderBurstList } from './render.js';
import { buildSessions } from './sessions.js';
import { clearProvisionalFlags, registerPageHooks, reviewReadiness, safeFetch, showToast } from './shared.js';
import { rapidKeywordStateFor } from './species-keywords.js';
import { joinSpecies, parseSpeciesList } from './species-list.js';
import { QUEUE_FILTERS, rapid } from './state.js';
import { resetRapidZoom } from './zoom.js';

// Undo/redo lives in the shared navbar, which asks for these page hooks
// (vireo-page-hooks.js) before and after it changes the catalog history.
function rapidBeforeHistoryChange() {
  if (rapid.loadError) {
    showToast('Rapid Review could not load. Use Retry before undoing or redoing saved edits.', 'error');
    return false;
  }
  if (rapid.applying || (rapid.sessionIndex >= 0 && !rapid.seeded)) {
    showToast('Wait for Rapid Review to finish loading or saving.', 'info');
    return false;
  }
  if (hasStagedChanges() || isQueuePromptOpen()) {
    showToast('Apply or discard your staged decisions before undoing saved edits.', 'info');
    return false;
  }
  return true;
}

export async function refreshRapidReviewFromServer() {
  rapid.loadError = false;
  rapid.historyRefreshFailed = false;
  var previous = rapid.sessions[rapid.sessionIndex];
  var previousIds = previous ? previous.ids.slice() : [];
  rapid.openToken++;
  rapid.applying = true;
  rapid.seeded = false;
  renderApplyState();
  try {
    var results = await safeFetch('/api/pipeline/results', {}, {toast: false});
    rapid.results = results;
    rapid.photoMap = {};
    (results.photos || []).forEach(function(photo) { rapid.photoMap[photo.id] = photo; });
    rapid.allSessions = buildSessions(results);
    rebuildFilteredSessions();
    renderQueueControls();
    renderBurstList();
    var index = rapid.sessions.findIndex(function(session) {
      return session.ids.some(function(id) { return previousIds.includes(id); });
    });
    if (index < 0 && rapid.sessions.length) index = 0;
    if (index >= 0) await openSession(index);
    else showEmptyQueue();
  } catch (error) {
    rapid.loadError = true;
    rapid.historyRefreshFailed = true;
    rapid.seeded = false;
    rapid.openToken++;
    renderAll();
    throw error;
  } finally {
    rapid.applying = false;
    renderApplyState();
  }
}

export function registerRapidHistoryHooks() {
  registerPageHooks({
    navigateFromPage: leaveReview,
    getLightboxBrowseDisabledHint: (_id, inPlace) => inPlace && (rapid.applying || hasStagedChanges())
      ? 'Apply or discard your decisions before leaving Rapid Review' : null,
    getLightboxOpenOptions: id => ({
      readOnly: rapid.applying || !rapid.seeded || !rapid.items.some(photo => photo.id === id),
      readOnlyMessage: 'Only photos in the active, loaded burst can be changed here',
    }),
    setFlagFor: async (id, flag) => {
      if (rapid.applying || !rapid.seeded || !rapid.items.some(photo => photo.id === id)) return false;
      selectPhoto(id);
      if (flag === 'none') clearCurrent();
      else decideCurrent(flag === 'flagged' ? 'pick' : 'reject');
      return {provisional: true};
    },
    localHistoryStatus: function(operation) {
      if (!rapid.history.length) return null;
      return {
        available: operation === 'undo' && rapid.seeded && !rapid.applying && !isQueuePromptOpen(),
        description: 'Staged photo decision',
      };
    },
    changeLocalHistory: function(operation) {
      if (operation !== 'undo' || !rapid.history.length) return null;
      if (rapid.applying || !rapid.seeded || isQueuePromptOpen()) return false;
      undoLast();
      return true;
    },
    beforeHistoryChange: rapidBeforeHistoryChange,
    afterHistoryChange: refreshRapidReviewFromServer,
  });
}

/** @returns {Promise<void>} */
export async function retryRapidReview() {
  if (rapid.applying) return;
  try {
    if (rapid.historyRefreshFailed) await refreshRapidReviewFromServer();
    else await openSession(rapid.sessionIndex);
  } catch (error) {
    showToast('Rapid Review could not refresh. Use Retry to try again.', 'error');
  }
}

export async function initRapidReview() {
  try {
    rapid.results = await safeFetch('/api/pipeline/results', reviewReadiness.readOptions(), {toast: false});
    if (!rapid.results || !Array.isArray(rapid.results.photos)) throw new Error('Invalid results response.');
  } catch (e) {
    const layout = /** @type {HTMLElement} */ (document.querySelector('.rapid-layout'));
    layout.style.display = 'none';
    const notice = document.createElement('div');
    notice.className = 'empty-state';
    layout.before(notice);
    if (e && typeof e === 'object' && 'status' in e && e.status === 404) {
      try {
        reviewReadiness.show(notice, await reviewReadiness.missing());
      } catch (error) {
        reviewReadiness.show(notice, null, error);
      }
    } else {
      reviewReadiness.show(notice, null, e);
    }
    return;
  }
  rapid.photoMap = {};
  (rapid.results.photos || []).forEach(function(p) { rapid.photoMap[p.id] = p; });
  rapid.allSessions = buildSessions(rapid.results);
  var requestedKey = requestedSessionKey();
  rebuildFilteredSessions();
  if (requestedKey &&
      findSessionIndexByKey(requestedKey) < 0 &&
      findSessionIndexByKeyIn(rapid.allSessions, requestedKey) >= 0) {
    rapid.queue.filter = 'all';
    rebuildFilteredSessions();
  }
  renderQueueControls();
  renderBurstList();
  var idx = findInitialSession();
  if (idx >= 0) openSession(idx);
  else {
    showEmptyQueue();
  }
}

export function showEmptyQueue() {
  rapid.sessionIndex = -1;
  clearProvisionalFlags(rapid.items.map(photo => photo.id));
  rapid.items = [];
  rapid.picks = new Set();
  rapid.rejects = new Set();
  rapid.reviewed = new Set();
  rapid.touched = new Set();
  rapid.initialFlags = {};
  rapid.initialSpeciesKeywords = {};
  rapid.keywordStateSpecies = '';
  rapid.initialSpecies = '';
  rapid.history = [];
  rapid.currentIndex = -1;
  rapid.seeded = false;
  var queue = QUEUE_FILTERS[rapid.queue.filter] || QUEUE_FILTERS.all;
  /** @type {HTMLElement} */ (document.getElementById('burstTitle')).textContent = queue.label;
  /** @type {HTMLElement} */ (document.getElementById('burstSubtitle')).textContent = '0 matching bursts';
  var img = /** @type {HTMLImageElement} */ (document.getElementById('currentPhoto'));
  var empty = /** @type {HTMLElement} */ (document.getElementById('stageEmpty'));
  var pill = /** @type {HTMLElement} */ (document.getElementById('statusPill'));
  if (img) {
    img.removeAttribute('src');
    img.style.display = 'none';
  }
  if (empty) {
    empty.style.display = '';
    empty.textContent = queue.empty;
  }
  if (pill) pill.style.display = 'none';
  /** @type {HTMLInputElement} */ (document.getElementById('speciesInput')).value = '';
  /** @type {HTMLElement} */ (document.getElementById('filename')).textContent = '-';
  /** @type {HTMLElement} */ (document.getElementById('metricQuality')).textContent = '-';
  /** @type {HTMLElement} */ (document.getElementById('metricSharpness')).textContent = '-';
  /** @type {HTMLElement} */ (document.getElementById('metricLabel')).textContent = '-';
  /** @type {HTMLElement} */ (document.getElementById('metricReviewed')).textContent = '0/0';
  /** @type {HTMLElement} */ (document.getElementById('filmstrip')).innerHTML = '';
  /** @type {HTMLElement} */ (document.getElementById('pickLane')).innerHTML = '';
  /** @type {HTMLElement} */ (document.getElementById('reviewLane')).innerHTML = '';
  /** @type {HTMLElement} */ (document.getElementById('rejectLane')).innerHTML = '';
  /** @type {HTMLElement} */ (document.getElementById('pickCount')).textContent = '0';
  /** @type {HTMLElement} */ (document.getElementById('reviewCount')).textContent = '0';
  /** @type {HTMLElement} */ (document.getElementById('rejectCount')).textContent = '0';
  renderBurstList();
  renderQueueControls();
  renderApplyState();
}

/** @param {number} index @returns {Promise<void>} */
export async function openSession(index) {
  if (rapid.historyRefreshFailed) return retryRapidReview();
  if (index < 0 || index >= rapid.sessions.length) return;
  rapid.sessionIndex = index;
  var session = /** @type {RapidSession} */ (rapid.sessions[index]);
  clearProvisionalFlags(rapid.items.map(photo => photo.id));
  rapid.items = /** @type {RapidPhoto[]} */ (session.ids.map(function(id) { return rapid.photoMap[id]; }).filter(Boolean));
  rapid.picks = new Set();
  rapid.rejects = new Set();
  rapid.reviewed = new Set();
  rapid.touched = new Set();
  rapid.initialFlags = {};
  rapid.initialSpeciesKeywords = {};
  var sessionSpeciesList = parseSpeciesList(session.species || '');
  rapid.keywordStateSpecies = joinSpecies(sessionSpeciesList);
  rapid.initialSpecies = session.species || '';
  rapid.history = [];
  rapid.currentIndex = rapid.items.length ? 0 : -1;
  resetRapidZoom();
  rapid.seeded = false;
  rapid.loadError = false;
  // Bump the token so any in-flight /group/state fetch from a previous
  // openSession lands as stale and gets ignored when it resolves.
  var token = (rapid.openToken || 0) + 1;
  rapid.openToken = token;
  /** @type {HTMLInputElement} */ (document.getElementById('speciesInput')).value = session.species || '';
  renderAll();

  try {
    var data = await safeFetch('/api/pipeline/group/state', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        photo_ids: session.ids,
        species: sessionSpeciesList[0] || '',
        species_list: sessionSpeciesList,
      }),
    });
    // Drop the response if the user has switched bursts since this fetch
    // started — seeding burst A's DB state into burst B's queue would
    // mis-flag photos on Apply.
    if (rapid.openToken !== token) return;
    var photos = (data && data.photos) || {};
    rapid.items.forEach(function(p) {
      var st = photos[p.id] || {};
      var flag = st.flag || p.flag || 'none';
      p.flag = flag;
      p.flag_confirmation_status = st.flag_confirmation_status || 'unverified';
      var confirmed = p.flag_confirmation_status === 'confirmed';
      var confirmedPick = confirmed && (flag === 'flagged' || flag === 'picked');
      p.label = confirmedPick ? 'KEEP' : confirmed && flag === 'rejected' ? 'REJECT' : 'REVIEW';
      rapid.initialFlags[p.id] = flag;
      rapid.initialSpeciesKeywords[p.id] = rapidKeywordStateFor(st, sessionSpeciesList);
      if (confirmedPick) rapid.picks.add(p.id);
      else if (confirmed && flag === 'rejected') rapid.rejects.add(p.id);
    });
    rapid.seeded = true;
    renderAll();
  } catch (e) {
    if (rapid.openToken !== token) return;
    rapid.seeded = false;
    rapid.loadError = true;
    renderAll();
  }
}
