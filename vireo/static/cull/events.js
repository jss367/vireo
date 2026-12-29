// Clicks on the markup render.js and favorites.js build. The summary's
// links, the species headers and the photo cards' buttons name their action
// in `data-cull-action`; one delegated listener on #cullSummary and one on
// #cullContent run it.

import {
  acceptCullSuggestions, clearPinnedDecisions, releaseCullDecision, setCullAction, toggleCullAction, toggleSpecies,
} from './actions.js';
import { openCullComparison, reviewCullRejected, selectCullReference } from './favorites.js';
import { openCullInspection } from './inspection.js';
import { cullLightboxPhotos, renderCulling } from './render.js';
import { state } from './state.js';
import { openLightbox } from './shared.js';

/**
 * Call the handler with the innermost element naming an action around a
 * click inside the container.
 *
 * @param {string} id @param {(control: HTMLElement, event: MouseEvent) => void} handler
 */
function onActionClick(id, handler) {
  /** @type {HTMLElement} */ (document.getElementById(id)).addEventListener('click', function(event) {
    var control = event.target instanceof Element ? event.target.closest('[data-cull-action]') : null;
    if (control instanceof HTMLElement) handler(control, event);
  });
}

/**
 * Run one photo card button. The card carries the photo and the species and
 * scene group it is listed under. The decision badge and the Pinned label
 * stop the click there, so nothing above the page content reacts to it.
 *
 * @param {HTMLElement} control @param {HTMLElement} card @param {MouseEvent} event
 */
function runCullCardAction(control, card, event) {
  var id = Number(card.dataset.photoId);
  var si = Number(card.dataset.cullSpecies);
  var pi = Number(card.dataset.cullGroup);
  var action = control.dataset.cullAction;
  if (action === 'cycle') {
    event.stopPropagation();
    toggleCullAction(si, pi, id);
  } else if (action === 'release') {
    event.stopPropagation();
    releaseCullDecision(id);
  } else if (action === 'select-reference') {
    selectCullReference(si, id);
  } else if (action === 'compare') {
    openCullComparison(si, id);
  } else if (action === 'set') {
    var decision = control.dataset.cullDecision;
    if (decision === 'keep' || decision === 'review' || decision === 'reject') setCullAction(id, decision);
  } else if (action === 'inspect') {
    openCullInspection(id);
  } else if (action === 'view') {
    openLightbox(id, card.dataset.filename || '', cullLightboxPhotos(si, pi));
  }
}

/** @param {HTMLElement} control */
function switchCullView(control) {
  const view = control.dataset.view;
  if (view !== 'keep' && view !== 'suggested' && view !== 'review' && view !== 'all') return;
  state.cullView = view;
  state.expandedSpecies = {};
  renderCulling();
  const tab = /** @type {HTMLButtonElement} */ (document.querySelector('.summary-bar [aria-pressed="true"]'));
  tab.focus({preventScroll: true});
  // The toolbar stays put while the photographer scrolls through a long grid.
  // A different queue should start at its first photo, even from halfway down.
  const toolbar = /** @type {HTMLElement} */ (document.getElementById('cullToolbar'));
  const content = /** @type {HTMLElement} */ (document.getElementById('cullContent'));
  const offset = content.getBoundingClientRect().top - toolbar.getBoundingClientRect().bottom;
  if (offset < 0) window.scrollBy(0, offset);
  toolbar.scrollIntoView({block: 'nearest'});
}

/** Delegated listeners for the summary bar and the species sections. */
export function bindCullRenderedMarkup() {
  onActionClick('cullSummary', function(control) {
    var action = control.dataset.cullAction;
    if (action === 'view-queue') switchCullView(control);
    else if (action === 'clear-pinned') clearPinnedDecisions();
    else if (action === 'accept-suggestions') acceptCullSuggestions();
    else if (action === 'review-rejected') reviewCullRejected();
  });
  onActionClick('cullContent', function(control, event) {
    if (control.dataset.cullAction === 'view-queue') return switchCullView(control);
    if (control.dataset.cullAction === 'group') {
      state.groupByEncounter = !state.groupByEncounter;
      const id = control.closest('.species-body')?.id;
      renderCulling();
      const button = id && document.getElementById(id)?.querySelector('button[data-cull-action="group"]');
      if (button instanceof HTMLButtonElement) button.focus();
      return;
    }
    if (control.dataset.cullAction === 'toggle-species') {
      toggleSpecies(Number(control.dataset.cullSpecies));
      return;
    }
    var card = control.closest('.cull-card');
    if (card instanceof HTMLElement) runCullCardAction(control, card, event);
  });
}
