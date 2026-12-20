// The delegated listeners for markup the page renders. The status tabs, a
// card's Tag / Not / alternative Accept buttons and the Group Review cards
// carry data attributes instead of inline handlers, so one listener on each
// container survives every re-render.
// ES module.

import { switchTab } from './controls.js';
import { acceptAlternative, acceptPrediction, rejectPrediction } from './decisions.js';
import { grmCardClick, grmCardDblClick, grmCardMouseDown } from './group-cards.js';
import { grmCardImgLoaded } from './group-resolution.js';

import { stageFrameDecision } from './shared.js';

/** @param {MouseEvent} event */
function onReviewTabClick(event) {
  if (!(event.target instanceof Element)) return;
  var tab = event.target.closest(/** @type {'div'} */ ('.tab[data-tab]'));
  if (tab) switchTab(tab.dataset.tab || 'all');
}

/**
 * A card's decision buttons. Each handler checks the reload flag and looks
 * the prediction up by the id on the button, so a click acts on the card it
 * was made on or on nothing.
 * @param {MouseEvent} event
 */
function onReviewDecisionClick(event) {
  if (!(event.target instanceof Element)) return;
  var button = event.target.closest(/** @type {'button'} */ (
    'button[data-review-accept], button[data-review-reject], button[data-review-alternative]'));
  if (!button) return;
  var data = button.dataset;
  if (data.reviewAccept !== undefined) acceptPrediction(Number(data.reviewAccept));
  else if (data.reviewReject !== undefined) rejectPrediction(Number(data.reviewReject));
  else acceptAlternative(Number(data.reviewAlternative), Number(data.reviewParent));
}

/** @param {Event} event @returns {HTMLDivElement|null} */
function groupCardOf(event) {
  return event.target instanceof Element
    ? event.target.closest(/** @type {'div'} */ ('.grm-card[data-photo-id]'))
    : null;
}

/** @param {HTMLElement} strip */
function bindGroupStrip(strip) {
  strip.addEventListener('mousedown', function(event) {
    var card = groupCardOf(event);
    if (event.target instanceof Element && event.target.closest('button')) return;
    if (card) grmCardMouseDown(event, card);
  });
  strip.addEventListener('click', function(event) {
    var card = groupCardOf(event);
    const vote = event.target instanceof Element && event.target.closest('button')?.dataset.vote;
    if (card && vote) return stageFrameDecision(Number(card.dataset.photoId), vote);
    if (card) grmCardClick(event, parseInt(card.dataset.photoId || '', 10));
  });
  strip.addEventListener('dblclick', function(event) {
    var card = groupCardOf(event);
    if (event.target instanceof Element && event.target.closest('button')) return;
    if (card) grmCardDblClick(event, card);
  });
  // `load` does not bubble, so the strip hears its cards' images while the
  // event travels down to them.
  strip.addEventListener('load', function(event) {
    if (event.target instanceof HTMLImageElement && groupCardOf(event)) grmCardImgLoaded(event.target);
  }, true);
}

export function bindReviewRenderedMarkup() {
  /** @type {HTMLElement} */ (document.getElementById('tabs')).addEventListener('click', onReviewTabClick);
  /** @type {HTMLElement} */ (document.getElementById('grid')).addEventListener('click', onReviewDecisionClick);
  bindGroupStrip(/** @type {HTMLElement} */ (document.getElementById('grmCandidates')));
}
