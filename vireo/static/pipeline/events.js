// The delegated click listener for markup the page renders as an HTML string.
// The readiness panel's ExifTool Install button carries
// data-process-install-exiftool instead of an inline handler, so one listener
// on the panel survives every re-render.
// ES module.

import { installExiftool } from './readiness.js';

/** @param {MouseEvent} event */
function onReadinessPanelClick(event) {
  if (!(event.target instanceof Element)) return;
  var button = event.target.closest(/** @type {'button'} */ ('button[data-process-install-exiftool]'));
  if (button) installExiftool(button);
}

export function bindProcessRenderedMarkup() {
  /** @type {HTMLElement} */ (document.getElementById('readinessPanel')).addEventListener('click', onReadinessPanelClick);
}
