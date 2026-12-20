/** @param {NavPage[]} pages */
export function createPageSearch(pages) {
  const fuse = window.Fuse && new Fuse(pages, {
    keys: [
      {name: 'label',    weight: 0.6},
      {name: 'keywords', weight: 0.3},
      {name: 'id',       weight: 0.1},
    ],
    threshold: 0.4,
    ignoreLocation: true,
  });

  /** @param {string} query @param {TextSearchOptions} [options] */
  return function search(query, options = {}) {
    if (fuse && !options.matchCase && !options.wholeWord) {
      return fuse.search(query).map(r => r.item);
    }
    return pages.filter(page => VireoTextSearch.matchesFields(
      [page.label, page.id, page.keywords || ''], query, options
    ));
  };
}
