// One per-window selection. The page owns its other constraints and the photo
// query. Only choosing a row or clearing it changes the species predicate.
(function () {
  'use strict';

  const key = 'vireo.species.view';
  const modeKey = 'vireo.species.mode';
  const details = /** @type {HTMLDetailsElement} */ (document.getElementById('speciesNavigation'));
  const search = /** @type {HTMLInputElement} */ (document.getElementById('speciesFind'));
  const rows = element('speciesRows');
  const status = element('speciesStatus');
  const isBrowse = !!document.getElementById('browseSidebar');
  const prefs = window.VireoViewPreferences;
  let tree = prefs.read(modeKey) !== 'list';
  let active = restore();
  /** @type {() => SpeciesScope} */
  let scope = () => ({});
  let change = () => {};
  /** @type {Map<string, SpeciesNode>} */
  let nodes = new Map();
  /** @type {Map<string | null, SpeciesNode[]>} */
  let children = new Map();
  /** @type {Map<string, boolean>} */
  const expanded = new Map();
  /** @type {SpeciesFacet | null} */
  let data = null;
  let requestKey = '';
  let generation = 0;
  let mounted = false;

  /** @param {string} id */
  function element(id) {
    return /** @type {HTMLElement} */ (document.getElementById(id));
  }

  /** @returns {SpeciesView | null} */
  function restore() {
    if (history.state && typeof history.state === 'object' && key in history.state) return history.state[key];
    const params = new URLSearchParams(location.search);
    // An explicit deep link names its own scope; it wins over the saved species.
    if (['photo_id', 'collection_id', 'folder_id', 'filters', 'keyword', 'keyword_identity',
      'keyword_label', 'rating_min', 'flag', 'color_label', 'date_from', 'date_to',
      'location_status', 'missing_gps'].some(name => params.has(name))) return null;
    try { return JSON.parse(sessionStorage.getItem(key) || 'null'); }
    catch { return null; }
  }

  function remember(push = false) {
    const state = {...history.state, [key]: active};
    if (push) history.pushState(state, '');
    else history.replaceState(state, '');
    try {
      if (active) sessionStorage.setItem(key, JSON.stringify(active));
      else sessionStorage.removeItem(key);
    } catch { /* History still holds this page's selection. */ }
  }

  async function verify() {
    if (!active) return;
    const workspace = await window.safeFetch('/api/workspaces/active?include_folders=0');
    if (workspace.id !== active.workspace_id) {
      active = null;
      remember();
    }
  }

  /** @returns {SpeciesRule | null} */
  function rule() {
    if (!active?.choice) return null;
    return {field: 'species_branch', op: active.choice.op, workspace_id: active.workspace_id,
      value: active.choice.id.replace(/:only$/, '')};
  }

  /** @param {SpeciesNode} node */
  function lineage(node) {
    const path = [node];
    let parent = node.parent;
    while (parent) {
      const ancestor = nodes.get(parent);
      if (!ancestor) break;
      path.unshift(ancestor);
      parent = ancestor.parent;
    }
    return path;
  }

  /** @param {SpeciesNode | null} node */
  function choose(node) {
    if (node && !data) return;
    if (node && data) {
      const {id, op} = node;
      const label = op === 'only' ? lineage(node).slice(-2).map(n => n.label).join(' · ') : node.label;
      active = {workspace_id: data.workspace_id, workspace: data.workspace,
        choice: {id, label, op}, base: scope()};
      reveal(node);
      if (node.leaves <= 8 && children.has(node.id)) expanded.set(node.id, true);
    } else if (!isBrowse && active?.choice && (active.base.rules || active.base.visual)) {
      active = {...active, choice: null};
    } else active = null;
    remember(true);
    render();
    if (!isBrowse) details.open = false;
    change();
  }

  // The collection opener owns the next grid request. Drop the old
  // refinement only after it has established that the collection can open.
  function leaveView() {
    if (!active) return;
    active = null;
    remember(true);
    render();
  }

  /** @param {SpeciesNode} node */
  function reveal(node) {
    for (const parent of lineage(node).slice(0, -1)) expanded.set(parent.id, true);
  }

  /** @param {string} text @param {() => void} action */
  function button(text, action) {
    const el = document.createElement('button');
    el.type = 'button';
    el.textContent = text;
    el.addEventListener('click', action);
    return el;
  }

  function header() {
    element('speciesView').hidden = !active;
    if (!active) return;
    const selected = active.choice && nodes.get(active.choice.id);
    element('clearSpecies').textContent = active.choice ? 'Clear species' : 'Clear Browse filters';
    element('revealSpecies').hidden = !selected || (tree && selected.visible && !search.value && details.open);
    element('speciesSource').textContent = [active.workspace, active.base.label].filter(Boolean).join(' · ');
    const path = element('speciesPath');
    path.replaceChildren();
    if (!selected) path.textContent = active.choice?.label || '';
    else for (const n of lineage(selected)) {
      if (path.childElementCount) path.append(' › ');
      const crumb = button(n.label, () => choose(n));
      crumb.title = [n.rank, n.scientific].filter(Boolean).join(' · ');
      path.append(crumb);
    }
    element('speciesTotal').textContent = data ? photoCount(active.choice ? selected?.count || 0 : data.total) : '';
  }

  /** @param {number} count */
  function photoCount(count) {
    return count.toLocaleString() + (count === 1 ? ' photo' : ' photos');
  }

  /** @param {SpeciesNode} n @param {string} query */
  function matches(n, query) {
    return [n.label, n.scientific, ...n.aliases].some(s => s?.toLocaleLowerCase().includes(query));
  }

  /** @param {SpeciesNode} n @param {number} level @param {boolean} flat */
  function row(n, level, flat) {
    const el = document.createElement('div');
    el.className = 'species-row';
    el.style.setProperty('--level', String(level));
    const branch = !flat && children.has(n.id);
    const open = expanded.get(n.id) ?? false;
    if (branch) {
      const toggle = button(open ? '▾' : '▸', () => expand(n, !open));
      toggle.className = 'species-toggle';
      toggle.setAttribute('aria-expanded', String(open));
      toggle.setAttribute('aria-label', (open ? 'Collapse ' : 'Expand ') + n.label);
      el.append(toggle);
    } else if (!flat) {
      const space = document.createElement('span');
      space.className = 'species-toggle';
      el.append(space);
    }
    const target = button('', () => choose(n));
    target.className = 'species-target';
    target.dataset.identity = n.id;
    target.setAttribute('aria-pressed', String(active?.choice?.id === n.id));
    target.title = lineage(n).map(item => item.label).join(' › ') + (n.scientific ? '\n' + n.scientific : '');
    const label = document.createElement('span');
    label.textContent = n.label;
    const context = n.op === 'only' ? nodes.get(n.parent || '')?.label
      : n.rank === 'unmatched' ? (flat ? 'Unmatched tag' : '') : n.op === 'under' ? n.rank : flat ? n.scientific : '';
    if (context) {
      const subtitle = document.createElement('small');
      subtitle.textContent = context;
      label.append(subtitle);
    }
    const count = document.createElement('span');
    count.className = 'species-count';
    count.textContent = n.count.toLocaleString();
    target.append(label, count);
    el.append(target);
    rows.append(el);
    if (branch && open) for (const child of children.get(n.id) || []) row(child, level + 1, false);
  }

  /** @param {SpeciesNode} node @param {boolean} open */
  function expand(node, open) {
    expanded.set(node.id, open);
    if (open && node.leaves <= 8) {
      for (const n of nodes.values()) {
        if (lineage(n).includes(node) && !expanded.has(n.id)) expanded.set(n.id, true);
      }
    }
    render();
  }

  function render() {
    header();
    element('speciesTree').setAttribute('aria-pressed', String(tree));
    element('speciesList').setAttribute('aria-pressed', String(!tree));
    if (!data || !details.open) return;
    const focused = document.activeElement;
    const id = focused?.closest('.species-row')?.querySelector('.species-target')?.getAttribute('data-identity');
    const toggle = focused?.classList.contains('species-toggle');
    const top = rows.scrollTop;
    rows.replaceChildren();
    const query = search.value.trim().toLocaleLowerCase();
    if (query || !tree) {
      for (const n of nodes.values()) {
        if (query ? matches(n, query) : n.visible && !children.has(n.id)) row(n, 0, true);
      }
    } else {
      const roots = children.get(null) || [];
      for (const n of roots) if (n.rank !== 'unmatched' && n.id !== 'none') row(n, 0, false);
      const unmatched = roots.filter(n => n.rank === 'unmatched');
      if (unmatched.length) {
        const heading = document.createElement('strong');
        heading.textContent = 'Unmatched tags';
        rows.append(heading);
        for (const n of unmatched) row(n, 0, false);
      }
      const unknown = nodes.get('none');
      if (unknown) row(unknown, 0, false);
    }
    status.textContent = !rows.childElementCount ? (query ? 'No matching names' : 'No photos in this view')
      : photoCount(data.total) + (data.nodes.some(n => n.rank === 'unmatched') &&
        !data.nodes.some(n => n.rank && n.rank !== 'unmatched') ? ' · No matching taxonomy' : '');
    rows.scrollTop = top;
    if (id) {
      const item = rows.querySelector('[data-identity="' + CSS.escape(id) + '"]');
      const next = toggle ? item?.previousElementSibling : item;
      if (next instanceof HTMLElement) next.focus({preventScroll: true});
    }
  }

  /** @param {SpeciesFacet} result */
  function update(result) {
    data = result;
    result.nodes.sort((a, b) => a.label.localeCompare(b.label) || a.id.localeCompare(b.id));
    nodes = new Map(result.nodes.map(n => [n.id, n]));
    children = new Map();
    for (const n of result.nodes) {
      if (!n.visible) continue;
      const siblings = children.get(n.tree_parent) || [];
      siblings.push(n);
      children.set(n.tree_parent, siblings);
    }
    const selected = active?.choice && nodes.get(active.choice.id);
    if (selected) reveal(selected);
    render();
  }

  /** @param {SpeciesScope} base */
  function facetBody(base) {
    const {year, rules, folder_id, collection_id, visual} = base;
    const filters = rules ? [rules] : [];
    if (year) filters.push({mode: 'all', rules: [{field: 'timestamp', op: 'between',
      value: [year + '-01-01', year + '-12-31']}]});
    return JSON.stringify({rules: filters, folder_id, collection_id, visual});
  }

  function refresh(force = false) {
    if (!mounted) return;
    const base = scope();
    if (active && JSON.stringify(base) !== JSON.stringify(active.base)) {
      active.base = base;
      remember();
      header();
    }
    if (!details.open && !active) return;
    const body = facetBody(base);
    if (body === requestKey && !force) return render();
    requestKey = body;
    const seq = ++generation;
    status.textContent = 'Loading species…';
    rows.replaceChildren();
    data = null;
    nodes.clear();
    header();
    window.safeFetch('/api/browse/species', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body,
    }, {toast: false}).then(/** @param {SpeciesFacet} result */ result => {
      if (generation !== seq) return;
      if (active && active.workspace_id !== result.workspace_id) throw new Error('Workspace changed');
      update(result);
    }).catch(() => {
      if (generation !== seq) return;
      requestKey = '';
      status.textContent = 'Could not load species. ';
      status.append(button('Retry', () => refresh(true)));
    });
  }

  /** @param {boolean} value */
  function mode(value) {
    tree = value;
    prefs.write(modeKey, tree ? 'tree' : 'list');
    render();
  }

  /** @param {KeyboardEvent} event */
  function move(event) {
    if (!(event.target instanceof HTMLButtonElement)) return;
    const item = event.target.closest('.species-row');
    const toggle = item?.querySelector('button.species-toggle');
    const key = event.key;
    if (key === 'ArrowUp' || key === 'ArrowDown') {
      const next = key === 'ArrowUp' ? item?.previousElementSibling : item?.nextElementSibling;
      const target = next?.querySelector('.species-target');
      if (target instanceof HTMLElement) target.focus();
    } else if ((key === 'ArrowRight' || key === 'ArrowLeft') && toggle instanceof HTMLButtonElement) {
      if ((key === 'ArrowRight') !== (toggle.getAttribute('aria-expanded') === 'true')) toggle.click();
    } else return;
    event.stopPropagation();
    event.preventDefault();
  }

  function showSelected() {
    const selected = active?.choice && nodes.get(active.choice.id);
    if (!selected) return;
    details.open = true;
    search.value = '';
    reveal(selected);
    mode(true);
    const id = CSS.escape(selected.id);
    const target = rows.querySelector('[data-identity="' + id + '"]');
    if (target instanceof HTMLElement) {
      target.focus();
      target.scrollIntoView({block: 'nearest'});
    } else {
      // A compressed ancestor is still a valid choice. Search exposes the
      // exact target as well as the full breadcrumb.
      search.value = selected.label;
      render();
      search.focus();
    }
  }

  /** @param {() => SpeciesScope} readScope @param {() => void} onChange */
  function mount(readScope, onChange) {
    if (mounted) return;
    mounted = true;
    scope = readScope;
    change = onChange;
    if (isBrowse && !active?.choice) active = null;
    remember();
    element('clearSpecies').addEventListener('click', () => choose(null));
    element('revealSpecies').addEventListener('click', showSelected);
    element('speciesTree').addEventListener('click', () => mode(true));
    element('speciesList').addEventListener('click', () => mode(false));
    search.addEventListener('input', render);
    rows.addEventListener('keydown', move);
    details.addEventListener('toggle', () => {
      if (details.open) refresh();
      else header();
    });
    details.addEventListener('keydown', event => {
      if (event.key !== 'Escape') return;
      details.open = false;
      details.querySelector('summary')?.focus();
      event.stopPropagation();
    });
    if (isBrowse) details.open = true;
    else document.addEventListener('click', event => {
      if (event.target instanceof Node && !event.composedPath().includes(details) && event.target !== element('revealSpecies')) details.open = false;
    });
    window.addEventListener('popstate', event => {
      if (event.state && typeof event.state === 'object' && key in event.state) location.reload();
    });
    window.addEventListener('pageshow', event => { if (event.persisted) remember(); });
    refresh();
  }

  window.VireoSpeciesNavigation = {selection: () => active, leaveView, rule, verify, mount, refresh};
})();
