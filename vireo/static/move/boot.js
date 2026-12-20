// Page startup: the module the template loads. Binds the template's
// data-move-on controls and the delegated listeners for rendered markup, then
// keeps the old inline script's two DOMContentLoaded handlers in order: the
// initial fetches, then the destination-input and folder-browser listeners.

import { bindArchive } from './archive.js';
import { bindMoveMarkup, bindMoveRenderedMarkup } from './events.js';
import { browseTo } from './folder-browser.js';
import { loadFolders } from './folders.js';
import { loadMoveVisibilityPreference } from './move-visibility.js';
import { updatePhotoSelectionUI } from './photo-move.js';
import { updateQuickMoveBtn } from './quick-move-preview.js';
import { loadRecentDestinations } from './recent-destinations.js';
import { loadRemoteTargets } from './remote-targets.js';
import { loadRules } from './rules.js';

bindArchive();
bindMoveMarkup();
bindMoveRenderedMarkup();

/* ---------- Init ---------- */
document.addEventListener('DOMContentLoaded', function() {
  loadFolders();
  loadRemoteTargets();
  loadRules();
  loadRecentDestinations();
  loadMoveVisibilityPreference();
});

/* ---------- Input listeners for button state ---------- */
document.addEventListener('DOMContentLoaded', function() {
  var quickDest = /** @type {HTMLInputElement} */ (document.getElementById('quickDestInput'));
  if (quickDest) quickDest.addEventListener('input', updateQuickMoveBtn);

  var photoDest = /** @type {HTMLInputElement} */ (document.getElementById('photoDestInput'));
  if (photoDest) photoDest.addEventListener('input', updatePhotoSelectionUI);

  // Delegated handler so folder paths (which can contain backslashes on
  // Windows, e.g. C:\) don't have to be JS-escaped into inline handlers.
  var moveBrowserList = /** @type {HTMLElement} */ (document.getElementById('moveBrowserList'));
  if (moveBrowserList) {
    moveBrowserList.addEventListener('dblclick', function(e) {
      var item = e.target instanceof Element && e.target.closest('.browser-folder-item[data-browse-path]');
      if (item) browseTo(item.getAttribute('data-browse-path'));
    });
  }
});
