// Bind Life List controls before loading the initial view.

import { bindExplorerControls, bindLifeListMarkup } from './events.js';
import { openExportModal } from './export.js';
import { bindLifeListControls } from './filters.js';
import { bindLifeListLightboxEvents } from './lightbox.js';
import { loadLifeList, restoreLifeListViewPreferences } from './list.js';
import { llSwitchTab } from './tabs.js';
import { registerPageHooks } from './shared.js';

bindLifeListMarkup();
bindExplorerControls();
bindLifeListLightboxEvents();
bindLifeListControls();

// The representative lightbox panel is shared (see _navbar.html) and
// works on every page. When it changes a representative photo, it dispatches
// `lifelist:changed`; refresh this page's grid + ribbons in response.
document.addEventListener('lifelist:changed', function() {
  loadLifeList();
});

// The shared navbar's undo/redo and native Export command (vireo-page-hooks.js).
registerPageHooks({
  afterHistoryChange: function() { return loadLifeList(); },
  openExportModal: openExportModal,
});

restoreLifeListViewPreferences();
loadLifeList();

// Initial tab from ?view= (defaults to list).
(function() {
  var view = 'list';
  try { view = new URLSearchParams(window.location.search).get('view') || 'list'; } catch (e) { /* The list tab is the default. */ }
  if (view === 'explorer') llSwitchTab('explorer');
})();
