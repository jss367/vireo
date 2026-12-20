// Only a window that explicitly opened library navigation follows its
// view across tools. Explicit links and the workspace picker take priority.
(function() {
  const links = new Map([['/browse', 'browse'], ['/highlights', 'highlights'], ['/map', 'map'],
    ['/dashboard', 'dashboard'], ['/keywords', 'keywords'], ['/life-list', 'life-list'],
    ['/review', 'review'], ['/cull', 'cull'], ['/pipeline', 'process']]);
  const tool = links.get(location.pathname);
  try {
    if (tool && !location.search && !location.hash && sessionStorage.getItem('vireo.library.active')) {
      location.replace('/library?tool=' + tool);
    }
    if (tool && location.search) sessionStorage.removeItem('vireo.library.active');
  } catch { /* Storage can be disabled in a private window. */ }
})();
