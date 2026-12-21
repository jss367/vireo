// Library scope belongs to one tab. Explicit tool links and classic mode
// take priority over the current saved view.
// The navbar and the early redirect must agree about which destinations
// can read a library view. Only bare paths qualify, never explicit deep links.
const libraryToolsByPath = new Map([
  ['/browse', 'browse'], ['/highlights', 'highlights'], ['/map', 'map'],
  ['/dashboard', 'dashboard'], ['/keywords', 'keywords'], ['/life-list', 'life-list'],
  ['/review', 'review'], ['/cull', 'cull'], ['/pipeline', 'process'],
]);

/** @param {string} path */
function libraryToolForPath(path) {
  return libraryToolsByPath.get(path);
}

(function() {
  const tool = libraryToolForPath(location.pathname);
  try {
    if (tool && !location.search && !location.hash && sessionStorage.getItem('vireo.library.active')) {
      location.replace('/library?tool=' + tool);
    }
    if (tool && (location.search || location.hash)) sessionStorage.removeItem('vireo.library.active');
    if (location.pathname === '/library' ||
        (location.pathname !== '/workspace' && sessionStorage.getItem('vireo.library.active'))) {
      document.documentElement.dataset.libraryMode = 'true';
    }
  } catch { /* Storage can be disabled in a private window. */ }
})();
