// The delegated listeners for markup the page renders. Encounter cards, the
// species menus, the inspect panel, the algorithm trace and the Group Review
// cards and detail panel carry data attributes (action-markup.js) instead of
// inline handlers, so one listener on each container survives every re-render.
// ES module.

import { stageFrameDecision } from './group-comparison.js';
import { actionNumber, actionText } from './action-markup.js';
import { openAnalysisRetry } from './analysis-retry.js';
import { toggleBurstRejected, toggleEncounterRejected } from './flags.js';
import { grmSelectSubject } from './group-render.js';
import { detachBurst, detachPhoto } from './group-session.js';
import { grmCardClick, grmCardDblClick, grmCardImgLoaded, grmCardMouseDown } from './group-viewport.js';
import { closeInspect, openInspect, toggleMask } from './inspection.js';
import { computeReviewNow } from './loading.js';
import { pickPipelineCollection } from './organization.js';
import {
  clearBurstOverride, confirmSpecies, searchSpecies, speciesInputKey, toggleSpeciesDropdown,
  toggleSpeciesDropdownSearchOption,
} from './species-editor.js';
import { setFocusedEncounter } from './summary.js';
import { toggleEncounter } from './view-controls.js';

/** @typedef {(event: Event, el: Element) => unknown} RenderedAction */

/** @param {Element} el @param {keyof ReviewActionArgs} key */
function requiredNumber(el, key) {
  var value = actionNumber(el, key);
  if (value == null) throw new Error('Rendered action is missing data-pr-' + key);
  return value;
}

/**
 * Each action reads the indices and ids from the element that names it, so a
 * click acts on the encounter, burst or photo that element was rendered for.
 * @type {Record<string, RenderedAction>}
 */
var CLICK_ACTIONS = {
  setFocusedEncounter: function(_event, el) { setFocusedEncounter(requiredNumber(el, 'enc')); },
  toggleEncounter: function(_event, el) { toggleEncounter(requiredNumber(el, 'enc')); },
  toggleSpeciesDropdown: function(event, el) {
    toggleSpeciesDropdown(event, requiredNumber(el, 'enc'), actionNumber(el, 'burst'), actionText(el, 'pos') || 'top');
  },
  confirmSpecies: function(event, el) {
    return confirmSpecies(event, requiredNumber(el, 'enc'), actionNumber(el, 'burst'), actionText(el, 'species'));
  },
  clearBurstOverride: function(event, el) {
    return clearBurstOverride(event, requiredNumber(el, 'enc'), actionNumber(el, 'burst'));
  },
  toggleSpeciesDropdownSearchOption: function(event, el) {
    toggleSpeciesDropdownSearchOption(event, /** @type {'match_case' | 'whole_word'} */ (actionText(el, 'option')));
  },
  toggleEncounterRejected: function(event, el) { toggleEncounterRejected(event, requiredNumber(el, 'enc')); },
  toggleBurstRejected: function(event, el) {
    toggleBurstRejected(event, requiredNumber(el, 'enc'), actionNumber(el, 'burst'));
  },
  detachBurst: function(_event, el) { return detachBurst(requiredNumber(el, 'enc'), actionNumber(el, 'burst')); },
  detachPhoto: function(_event, el) {
    return detachPhoto(requiredNumber(el, 'enc'), actionNumber(el, 'burst'), requiredNumber(el, 'photo'));
  },
  openInspect: function(_event, el) { openInspect(requiredNumber(el, 'photo')); },
  closeInspect: function() { closeInspect(); },
  toggleMask: function() { toggleMask(); },
  computeReviewNow: function() { computeReviewNow(); },
  pickPipelineCollection: function(_event, el) { pickPipelineCollection(requiredNumber(el, 'collection')); },
  grmSelectSubject: function(_event, el) {
    grmSelectSubject(requiredNumber(el, 'photo'), requiredNumber(el, 'detection'));
  },
  openAnalysisRetry: function(_event, el) { return openAnalysisRetry([requiredNumber(el, 'photo')]); },
};

/** @type {Record<string, RenderedAction>} */
var INPUT_ACTIONS = {
  searchSpecies: function(event, el) {
    searchSpecies(event, requiredNumber(el, 'enc'), actionNumber(el, 'burst'), actionText(el, 'pos') || 'top');
  },
};

/** @type {Record<string, RenderedAction>} */
var KEYDOWN_ACTIONS = {
  speciesInputKey: function(event, el) {
    return speciesInputKey(/** @type {KeyboardEvent} */ (event), requiredNumber(el, 'enc'), actionNumber(el, 'burst'));
  },
};

/**
 * Runs the action each element from the event's target up to `root` names for
 * this event, innermost first: the order listeners on those elements run in.
 * An action that stops the event's propagation ends the walk, as it would keep
 * the event from the elements above it. An unknown name throws.
 *
 * @param {Event} event @param {Element} root @param {string} attribute
 * @param {Record<string, RenderedAction>} actions
 */
function runRenderedActions(event, root, attribute, actions) {
  /** @type {Element | null} */
  var node = event.target instanceof Element ? event.target : null;
  while (node) {
    var name = node.getAttribute(attribute);
    if (name) {
      var action = actions[name];
      if (!action) throw new Error('Unknown Pipeline Review action: ' + name);
      if (node.hasAttribute('data-pr-stop')) event.stopPropagation();
      action(event, node);
    }
    if (event.cancelBubble || node === root) return;
    node = node.parentElement;
  }
}

/** @param {string} id @param {string} eventType @param {Record<string, RenderedAction>} actions */
function bindRenderedActions(id, eventType, actions) {
  var root = /** @type {HTMLElement} */ (document.getElementById(id));
  root.addEventListener(eventType, function(event) {
    runRenderedActions(event, root, 'data-pr-' + eventType, actions);
  });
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
    if (!card) return;
    const button = event.target instanceof Element && event.target.closest('button');
    const id = Number(card.dataset.photoId);
    if (button && button.dataset.vote) stageFrameDecision(id, button.dataset.vote);
    else grmCardClick(event, id);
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

export function bindPipelineReviewRenderedMarkup() {
  bindRenderedActions('encountersContainer', 'click', CLICK_ACTIONS);
  bindRenderedActions('encountersContainer', 'input', INPUT_ACTIONS);
  bindRenderedActions('encountersContainer', 'keydown', KEYDOWN_ACTIONS);
  ['readinessActions', 'inspectPanel', 'algorithmTrace', 'pipelineCollectionList', 'grmLoupeDetail'].forEach(function(id) {
    bindRenderedActions(id, 'click', CLICK_ACTIONS);
  });
  bindGroupStrip(/** @type {HTMLElement} */ (document.getElementById('grmCandidates')));
}
