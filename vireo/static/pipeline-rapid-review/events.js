// The delegated click listeners for markup the page renders. The sidebar's
// burst rows, the Retry button in the burst subtitle, and the filmstrip and
// lane thumbnails carry data attributes instead of inline handlers, so one
// listener on each container survives every re-render.
// ES module.

import { selectPhoto } from './decisions.js';
import { retryRapidReview } from './loading.js';
import { requestOpenSession } from './queue.js';

/** The containers whose rendered buttons this file handles. */
var RENDERED_CONTAINER_IDS = ['burstList', 'burstSubtitle', 'filmstrip', 'pickLane', 'reviewLane', 'rejectLane'];

/** @param {MouseEvent} event */
function onRapidRenderedClick(event) {
  if (!(event.target instanceof Element)) return;
  var button = event.target.closest(/** @type {'button'} */ (
    'button[data-rapid-session], button[data-rapid-photo], button[data-rapid-retry]'));
  if (!button) return;
  var data = button.dataset;
  if (data.rapidSession !== undefined) requestOpenSession(Number(data.rapidSession));
  else if (data.rapidPhoto !== undefined) selectPhoto(Number(data.rapidPhoto));
  else retryRapidReview();
}

export function bindRapidRenderedMarkup() {
  RENDERED_CONTAINER_IDS.forEach(function(id) {
    /** @type {HTMLElement} */ (document.getElementById(id)).addEventListener('click', onRapidRenderedClick);
  });
}
