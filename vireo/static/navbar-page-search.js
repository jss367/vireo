/** @param {NavPage[]} pages */
export function createPageSearch(pages) {
  const fuse = window.Fuse && new Fuse(pages, {
    keys: [
      {name: 'label',    weight: 0.6},
      {name: 'keywords', weight: 0.3},
      {name: 'aliases',  weight: 0.3},
      {name: 'id',       weight: 0.1},
    ],
    threshold: 0.4,
    ignoreLocation: true,
  });

  /** @param {string} query @param {TextSearchOptions} [options] */
  return function search(query, options = {}) {
    const matches = fuse && !options.matchCase && !options.wholeWord
      ? fuse.search(query).map(r => r.item)
      : pages.filter(page => VireoTextSearch.matchesFields(
        [page.label, page.id, page.keywords || '', ...(page.aliases || [])], query, options
      ));
    // Preserve fuzzy ranking except where the user named a page or task.
    const term = query.toLowerCase();
    /** @param {NavPage} page */
    const priority = page => page.label.toLowerCase() === term ? 0
      : page.aliases?.some(alias => alias.toLowerCase() === term) ? 1 : 2;
    return matches.sort((a, b) => priority(a) - priority(b));
  };
}
