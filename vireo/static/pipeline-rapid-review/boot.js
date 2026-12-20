// Page startup: the module the template loads. Sets the Keymap scope, binds
// the template's data-rapid-on controls, the delegated listeners for rendered
// markup and the queue prompt, registers the history hooks, then loads the
// shortcuts and the results.
// ES module.

import { applyCurrent } from './apply.js';
import { bindRapidComparison } from './comparison.js';
import { decideCurrent, nextUnmarked, undoLast } from './decisions.js';
import { bindRapidRenderedMarkup } from './events.js';
import { initRapidReview, registerRapidHistoryHooks } from './loading.js';
import {
  bindQueuePromptChoices, bindReviewNavigation, changeQueue, requestClassic, stepBurst, toggleSidebar,
} from './queue.js';
import { resetPan, setKeymapScope, updateInspectorCrop } from './shared.js';
import { RAPID_SCOPE, loadRapidShortcuts } from './shortcuts.js';
import { rapidOnSpeciesInput } from './species-keywords.js';
import {
  rapidImageLoaded, rapidZoomPointerDown, rapidZoomPointerMove, rapidZoomPointerUp, toggleRapidZoom,
} from './zoom.js';

/**
 * The template's controls name their handlers in `data-rapid-on="event:name"`
 * instead of inline on*= attributes; an unknown name throws so a typo fails
 * loudly. A handler that reads its control's value gets the element.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
var RAPID_HANDLERS = {
  changeQueueFilter: function(_event, el) {
    return changeQueue({ filter: /** @type {HTMLSelectElement} */ (el).value });
  },
  toggleIncludeRejected: function(_event, el) {
    return changeQueue({ includeRejected: /** @type {HTMLInputElement} */ (el).checked });
  },
  toggleMultiOnly: function(_event, el) {
    return changeQueue({ multiOnly: /** @type {HTMLInputElement} */ (el).checked });
  },
  undoLast: function() { undoLast(); },
  openClassic: () => requestClassic(),
  previousBurst: () => stepBurst(-1),
  nextBurst: () => stepBurst(1),
  nextUnmarked,
  resetPan,
  toggleSidebar: () => toggleSidebar(),
  toggleSpecies: rapidOnSpeciesInput,
  apply: function() { return applyCurrent(false); },
  applyAndNext: function() { return applyCurrent(true); },
  toggleZoom: function(event) { toggleRapidZoom(/** @type {MouseEvent} */ (event)); },
  imageLoaded: function() { rapidImageLoaded(); updateInspectorCrop(); },
  speciesInput: function() { rapidOnSpeciesInput(); },
  pick: function() { decideCurrent('pick'); },
  leaveForReview: function() { decideCurrent('review'); },
  reject: function() { decideCurrent('reject'); },
};

function bindRapidMarkup() {
  document.querySelectorAll('[data-rapid-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.rapidOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = RAPID_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Review queues handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

setKeymapScope(RAPID_SCOPE);

bindRapidComparison();
bindRapidMarkup();
bindRapidRenderedMarkup();
bindQueuePromptChoices();
bindReviewNavigation();
registerRapidHistoryHooks();

loadRapidShortcuts().catch(error => {
  console.warn('Could not load Review queues shortcuts.', error);
}).then(initRapidReview);
/** @type {HTMLElement} */ (document.getElementById('photoStage')).addEventListener('pointerdown', rapidZoomPointerDown);
/** @type {HTMLElement} */ (document.getElementById('photoStage')).addEventListener('pointermove', rapidZoomPointerMove);
/** @type {HTMLElement} */ (document.getElementById('photoStage')).addEventListener('pointerup', rapidZoomPointerUp);
/** @type {HTMLElement} */ (document.getElementById('photoStage')).addEventListener('pointercancel', rapidZoomPointerUp);
