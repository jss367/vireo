// Library mode belongs to one browser tab. The Library turns it on when it
// opens or hands the tab to a tool (remember() in library/boot.js), and the
// tab's session storage keeps it. In Library mode the navigation bar shows the
// Library button and a bare tool path opens inside the Library.
// Explicit classic=1 bookmarks still opt out of Library navigation.
// Otherwise the address a tool loads next never ends it, so a control
// that rebuilds the address, a link to one photo or collection, a reload
// and Back all keep the Library button. Closing the tab discards its storage.
// Highlights is not in this list: its own page reads the tab's view.
/* exported libraryHandoff */
const libraryToolsByPath = new Map([
  ['/browse', 'browse'], ['/map', 'map'],
  ['/dashboard', 'dashboard'], ['/keywords', 'keywords'], ['/life-list', 'life-list'],
  ['/inaturalist', 'inaturalist'], ['/id-conflicts', 'id-conflicts'], ['/id-conflicts/review', 'id-conflicts'],
  ['/locations/review', 'locations'], ['/audit', 'audit'], ['/misses', 'misses'],
  ['/review', 'review'], ['/cull', 'cull'], ['/pipeline', 'process'],
]);

/** @param {string} path */
function libraryToolForPath(path) {
  return libraryToolsByPath.get(path);
}

/**
 * The photos the Library named when it opened this page: 'whole' for the whole
 * library, 'set' for one fixed review set, '' when something else opened it.
 * A page opened this way shows those photos. A collection, single photo or
 * filter it saved on an earlier visit would hide some of them unseen, so the
 * page leaves that saved scope out.
 */
function libraryHandoff() {
  const params = new URLSearchParams(location.search);
  if (params.has('library_review')) return 'set';
  return params.get('library_scope') === 'all' ? 'whole' : '';
}

(function() {
  const tool = libraryToolForPath(location.pathname);
  try {
    if (new URLSearchParams(location.search).get('classic') === '1') sessionStorage.removeItem('vireo.library.active');
    // Only a bare tool path opens inside the Library. An address with a query
    // or a hash names its own photos, and the page shows those.
    if (tool === 'life-list' && !location.search && !location.hash) {
      location.replace('/highlights?preset=life');
    } else if (tool && !location.search && !location.hash &&
        (tool === 'inaturalist' || sessionStorage.getItem('vireo.library.active'))) {
      location.replace('/library?tool=' + tool);
    }
    if (location.pathname === '/library' ||
        sessionStorage.getItem('vireo.library.active')) {
      document.documentElement.dataset.libraryMode = 'true';
    }
  } catch { /* Storage can be disabled in a private window. */ }
})();
