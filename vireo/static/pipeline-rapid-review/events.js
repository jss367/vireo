// Delegate clicks on the queue and Retry button to their stable containers.
import { retryRapidReview } from './loading.js';
import { requestOpenSession } from './queue.js';

/** The containers whose rendered buttons this file handles. */
var RENDERED_CONTAINER_IDS = ['burstList', 'burstSubtitle'];

/** @param {MouseEvent} event */
function onRapidRenderedClick(event) {
  if (!(event.target instanceof Element)) return;
  var button = event.target.closest(/** @type {'button'} */ (
    'button[data-rapid-session], button[data-rapid-retry]'));
  if (!button) return;
  var data = button.dataset;
  if (data.rapidSession !== undefined) requestOpenSession(Number(data.rapidSession));
  else retryRapidReview();
}

export function bindRapidRenderedMarkup() {
  RENDERED_CONTAINER_IDS.forEach(function(id) {
    /** @type {HTMLElement} */ (document.getElementById(id)).addEventListener('click', onRapidRenderedClick);
  });
}
