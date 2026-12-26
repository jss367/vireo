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

(function() {
  const tool = libraryToolForPath(location.pathname);
  // A tool the Library opened, on the whole library or on a fixed review set,
  // keeps the Library's tabs. Library then returns to the view it came from.
  const params = new URLSearchParams(location.search);
  const opened = params.get('from') === 'library' || params.has('library_review');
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
