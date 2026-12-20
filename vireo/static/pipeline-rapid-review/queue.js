// Queue navigation: finding sessions by key or raw index, the ?enc=&burst=
// deep link, staged-change detection, the queue controls, the staged
// decisions prompt, and changing the queue.
// ES module.

import { rapidApplyButtonText, rapidApplyTitle, rapidComputeApplyDiff } from './apply-diff.js';
import { applyCurrent, openClassic } from './apply.js';
import { openSession, showEmptyQueue } from './loading.js';
import { rebuildFilteredSessions } from './queue-filters.js';
import { sessionKey } from './sessions.js';
import { popEsc, pushEsc } from './shared.js';
import { QUEUE_FILTERS, rapid } from './state.js';

/** @param {RapidSession[]} sessions @param {string} key */
export function findSessionIndexByKeyIn(sessions, key) {
  for (var i = 0; i < sessions.length; i++) {
    if (sessionKey(sessions[i]) === key) return i;
  }
  return -1;
}

/** @param {string} key */
export function findSessionIndexByKey(key) {
  return findSessionIndexByKeyIn(rapid.sessions, key);
}

export function requestedSessionKey() {
  var params = new URLSearchParams(window.location.search);
  var enc = params.get('enc');
  var burst = params.get('burst');
  if (enc == null || burst == null) return '';
  var encIdx = parseInt(enc, 10);
  var burstIdx = parseInt(burst, 10);
  if (!Number.isFinite(encIdx) || !Number.isFinite(burstIdx)) return '';
  return encIdx + ':' + burstIdx;
}

/** @param {number} rawIndex */
export function findNearestFilteredIndex(rawIndex) {
  // A detach can shift the next burst into the slot that just disappeared.
  const next = rapid.sessions.findIndex(session => session.rawIndex >= rawIndex);
  return next >= 0 ? next : rapid.sessions.length - 1;
}

export function hasStagedChanges() {
  var session = rapid.sessions[rapid.sessionIndex];
  var input = /** @type {HTMLInputElement} */ (document.getElementById('speciesInput'));
  var currentSpecies = input ? (input.value || '').trim() : '';
  return rapid.history.length > 0 || (!!session && currentSpecies !== (session.species || ''));
}

export function findInitialSession() {
  var key = requestedSessionKey();
  if (key) {
    var requestedIdx = findSessionIndexByKey(key);
    if (requestedIdx >= 0) return requestedIdx;
  }
  return rapid.sessions.length ? 0 : -1;
}

export function renderQueueControls() {
  var select = /** @type {HTMLSelectElement} */ (document.getElementById('queueFilter'));
  var include = /** @type {HTMLInputElement} */ (document.getElementById('includeRejectedToggle'));
  var multi = /** @type {HTMLInputElement} */ (document.getElementById('multiOnlyToggle'));
  if (select) select.value = rapid.queue.filter;
  if (include) include.checked = rapid.queue.includeRejected;
  if (multi) multi.checked = rapid.queue.multiOnly;
  var queue = QUEUE_FILTERS[rapid.queue.filter] || QUEUE_FILTERS.all;
  var count = rapid.sessions.length;
  var total = rapid.allSessions.length;
  const progress = /** @type {HTMLProgressElement} */ (document.getElementById('queueProgress'));
  progress.max = count || 1;
  progress.value = count ? (rapid.sessionIndex < 0 ? count : rapid.sessionIndex + 1) : 0;
  var text = queue.label + ': ' + count + ' of ' + total + (total === 1 ? ' burst' : ' bursts');
  if (rapid.sessionIndex >= 0 && count) {
    text += ' - ' + (rapid.sessionIndex + 1) + ' of ' + count;
  }
  /** @type {HTMLElement} */ (document.getElementById('queueCount')).textContent = text;
}

/** @returns {Promise<string|null>} */
function promptStagedQueueChange() {
  var prompt = /** @type {HTMLElement} */ (document.getElementById('queuePrompt'));
  var applyBtn = /** @type {HTMLButtonElement|null} */ (prompt.querySelector('[data-queue-choice="apply"]'));
  if (applyBtn) {
    var diff = rapidComputeApplyDiff();
    applyBtn.textContent = rapidApplyButtonText('Apply', diff);
    applyBtn.title = rapidApplyTitle(diff, false);
  }
  const previous = document.activeElement;
  const workspace = /** @type {HTMLElement} */ (document.querySelector('.rapid-layout'));
  workspace.inert = true;
  prompt.hidden = false;
  prompt.querySelector('button')?.focus();
  return new Promise(function(resolve) {
    const token = pushEsc(() => rapid.queuePromptResolve?.('stay'));
    rapid.queuePromptResolve = function(choice) {
      popEsc(token);
      rapid.queuePromptResolve = null;
      prompt.hidden = true;
      workspace.inert = false;
      if (previous instanceof HTMLElement) previous.focus({preventScroll: true});
      resolve(choice);
    };
  });
}

export function isQueuePromptOpen() {
  var prompt = /** @type {HTMLElement} */ (document.getElementById('queuePrompt'));
  return !!(prompt && !prompt.hidden);
}

export function bindQueuePromptChoices() {
  document.addEventListener('click', async event => {
    if (event.defaultPrevented || event.metaKey || event.ctrlKey || event.altKey || event.shiftKey || event.button !== 0) return;
    if (!(event.target instanceof Element)) return;
    if (event.target.closest('.nav-tab-close, .nav-tab-pin')) return;
    const link = event.target.closest('.review-navigation a, .misses-queue, a.nav-tab');
    if (!(link instanceof HTMLAnchorElement) || !(rapid.applying || hasStagedChanges())) return;
    event.preventDefault();
    const href = link.href;
    // leaveReview sets the leaving latch, so beforeunload does not ask again.
    await leaveReview(() => window.location.assign(href));
  }, true);
  /** @type {HTMLElement} */ (document.getElementById('queuePrompt')).addEventListener('click', function(e) {
    var btn = /** @type {HTMLElement} */ (e.target).closest('[data-queue-choice]');
    if (!btn || !rapid.queuePromptResolve) return;
    rapid.queuePromptResolve(btn.getAttribute('data-queue-choice'));
  });
}

// Set while the page navigates away, so no other request can open a burst.
let leaving = false;

async function canLeaveBurst() {
  if (leaving || rapid.applying || isQueuePromptOpen()) return false;
  if (!hasStagedChanges()) return true;
  const choice = await promptStagedQueueChange();
  if (choice === 'discard') return true;
  return choice === 'apply' && await applyCurrent(false, true);
}

/** @param {Partial<RapidQueue>} patch */
export async function changeQueue(patch) {
  if (!await canLeaveBurst()) {
    renderQueueControls();
    return;
  }
  Object.assign(rapid.queue, patch);
  const current = rapid.sessions[rapid.sessionIndex];
  rebuildFilteredSessions();
  const index = findSessionIndexByKey(sessionKey(current));
  if (rapid.sessions.length) await openSession(Math.max(index, 0));
  else showEmptyQueue();
}

/** @param {boolean} [show] */
export function toggleSidebar(show) {
  const sidebar = /** @type {HTMLElement} */ (document.getElementById('rapidSidebar'));
  const visible = show ?? !sidebar.classList.contains('expanded');
  sidebar.classList.toggle('expanded', visible);
  document.getElementById('queueToggle')?.setAttribute('aria-expanded', String(visible));
}

/** @param {number} index */
export async function requestOpenSession(index) {
  const target = rapid.sessions[index];
  if (!target || rapid.applying || isQueuePromptOpen()) return;
  toggleSidebar(false);
  if (index === rapid.sessionIndex || !await canLeaveBurst()) return;
  // Applying a staged species change can detach a burst or remove it from
  // the queue. Follow its photo IDs through the rebuild, never the old index.
  const ids = new Set(target.ids);
  const next = rapid.sessions.findIndex(session => session.ids.some(id => ids.has(id)));
  if (next >= 0 && next !== rapid.sessionIndex) await openSession(next);
}

/** @param {number} delta */
export function stepBurst(delta) {
  if (rapid.sessionIndex >= 0) return requestOpenSession(rapid.sessionIndex + delta);
}

/** @param {boolean} [overview] */
export function requestClassic(overview = false) {
  const current = rapid.sessions[rapid.sessionIndex];
  // Saving can detach the burst, so openClassic finds it again by photo ID.
  return leaveReview(() => {
    if (overview || !current) window.location.assign('/pipeline/review');
    else openClassic(current.ids);
  });
}

// A workspace switch changes server state before navigating, so it also
// waits for permission here, while the old burst can still be saved.
/** @param {() => void | Promise<void>} navigate */
export async function leaveReview(navigate) {
  if (!await canLeaveBurst()) return;
  leaving = true;
  const layout = /** @type {HTMLElement} */ (document.querySelector('.rapid-layout'));
  layout.inert = true;
  try {
    await navigate();
  } finally {
    // A failed switch or a canceled close must leave the old page usable.
    setTimeout(() => {
      leaving = false;
      layout.inert = false;
    }, 0);
  }
}

export function bindReviewNavigation() {
  // Let pin, close and drag handlers consume their own clicks first.
  document.addEventListener('click', event => {
    if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    const link = event.target instanceof Element ? event.target.closest('a[href]') : null;
    if (!(link instanceof HTMLAnchorElement) || link.target || link.hasAttribute('download') ||
        link.getAttribute('href')?.startsWith('#') || (!rapid.applying && !hasStagedChanges())) return;
    event.preventDefault();
    const href = link.href;
    leaveReview(() => window.location.assign(href));
  });
  // Back, reload, tab close and direct location assignments bypass link clicks.
  window.addEventListener('beforeunload', event => {
    if (leaving || (!rapid.applying && !hasStagedChanges())) return;
    event.preventDefault();
    event.returnValue = '';
  });
}
