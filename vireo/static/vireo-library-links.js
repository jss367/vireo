// Library scope belongs to one tab. Explicit tool links and classic mode
// take priority over the current saved view.
// The navbar and the early redirect must agree about which destinations
// can read a library view. Only bare paths qualify, never explicit deep links.
// Highlights is not here: its own page reads the tab's view.
const libraryToolsByPath = new Map([
  ['/browse', 'browse'], ['/map', 'map'],
  ['/dashboard', 'dashboard'], ['/keywords', 'keywords'], ['/life-list', 'life-list'],
  ['/inaturalist', 'inaturalist'], ['/id-conflicts', 'id-conflicts'], ['/id-conflicts/review', 'id-conflicts'],
  ['/locations/review', 'locations'], ['/misses', 'misses'],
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
  // A tool the Library opened keeps the Library's tabs. Library then returns
  // to the view it came from. `from=library` is a link out of the Library that
  // names no photos, such as the one to the Process page.
  const opened = !!libraryHandoff() || new URLSearchParams(location.search).get('from') === 'library';
  try {
    if (tool && !location.search && !location.hash &&
        (tool === 'inaturalist' || sessionStorage.getItem('vireo.library.active'))) {
      location.replace('/library?tool=' + tool);
    }
    if (tool && !opened && (location.search || location.hash)) sessionStorage.removeItem('vireo.library.active');
    if (location.pathname === '/library' ||
        sessionStorage.getItem('vireo.library.active')) {
      document.documentElement.dataset.libraryMode = 'true';
    }
  } catch { /* Storage can be disabled in a private window. */ }
})();
