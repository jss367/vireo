// Browse and Highlights share the selected identities for this tab. Each
// section computes alternatives under all constraints except its own.
(function () {
  'use strict';

  const key = 'vireo.species.view';
  const isBrowse = !!document.getElementById('browseSidebar');
  const prefs = window.VireoViewPreferences;
  let active = restore();
  let source = {workspace_id: 0, workspace: ''};
  /** @type {() => SpeciesScope} */
  let scope = () => ({});
  /** @type {(axis?: NavigationAxis) => void} */
  let change = () => {};
  /** @type {Section[]} */
  const sections = [];
  /** @type {Record<NavigationAxis, 'choice' | 'dates' | 'places'>} */
  const keys = {species: 'choice', dates: 'dates', places: 'places'};
  const fields = {species: 'species_branch', dates: 'capture_period', places: 'place_branch'};

  /** @param {string} id */
  function element(id) {
    return /** @type {HTMLElement} */ (document.getElementById(id));
  }

  /** @returns {SpeciesView | null} */
  function restore() {
    if (history.state && typeof history.state === 'object' && key in history.state) return history.state[key];
    const params = new URLSearchParams(location.search);
    // An explicit deep link names its own scope; it wins over the saved species.
    if (['photo_id', 'library_selection', 'collection_id', 'folder_id', 'filters', 'keyword', 'keyword_identity',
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
    const workspace = await window.safeFetch('/api/catalog?include_folders=0');
    if (workspace.id !== active.workspace_id) {
      active = null;
      remember();
    }
  }

  /** @param {string} text @param {() => void} action */
  function button(text, action) {
    const el = document.createElement('button');
    el.type = 'button';
    el.textContent = text;
    el.addEventListener('click', action);
    return el;
  }

  /** @param {number} count */
  function photoCount(count) {
    return count.toLocaleString() + (count === 1 ? ' photo' : ' photos');
  }

  /** @param {number} id @param {string} name */
  function setWorkspace(id, name) {
    source = {workspace_id: id, workspace: name};
    element('saveLibraryView').toggleAttribute('disabled', !id);
  }

  /** @param {NavigationAxis | 'folders'} [skip] @returns {SpeciesRule[]} */
  function rules(skip) {
    if (!active) return [];
    const workspace_id = active.workspace_id;
    /** @type {SpeciesRule[]} */
    const result = [];
    for (const {axis} of sections) {
      const item = active[keys[axis]];
      if (skip === axis || !item) continue;
      result.push({field: fields[axis], op: item.op, workspace_id,
        value: item.op === 'only' ? item.id.replace(/:only$/, '') : item.id});
    }
    if (skip !== 'folders' && active.direct && active.base.folder_id) {
      result.push({field: 'direct_folder', op: 'exact', value: active.base.folder_id, workspace_id});
    }
    return result;
  }

  function leaveView() {
    if (!active) return;
    active = null;
    remember(true);
    header();
  }

  function discardEmpty() {
    if (!active || active.choice || active.dates || active.places || active.base.folder_id) return;
    if (isBrowse || (!active.base.rules && !active.base.visual)) active = null;
  }

  /** @param {boolean} direct */
  function folderChanged(direct) {
    const base = scope();
    if (!source.workspace_id && !active) return;
    active = {...(active || {...source, choice: null}), direct, base};
    discardEmpty();
    remember(true);
    header();
  }

  /** @param {NavigationAxis} axis @param {NavigationChoice | null} choice */
  function select(axis, choice) {
    if (!active && !source.workspace_id) return;
    if (axis === 'dates' && choice && !isBrowse) {
      const year = /** @type {HTMLSelectElement} */ (element('yearSelect'));
      year.value = '';
    }
    const base = scope();
    if (!choice && !active?.[keys[axis]]) active = null;
    else {
      active = {...(active || {...source, choice: null}), base, [keys[axis]]: choice};
      discardEmpty();
    }
    remember(true);
    header();
    change(axis);
  }

  /** @param {string | null} day */
  function setDate(day) {
    if (day || active?.dates) select('dates', day ? {id: day, label: day, op: 'under'} : null);
  }

  function header() {
    element('speciesView').hidden = !active;
    if (!active) return;
    element('speciesSource').textContent = [active.workspace, active.base.label,
      active.direct ? 'In this folder only' : ''].filter(Boolean).join(' · ');
    element('clearFolder').hidden = !active.base.folder_id;
    const filtersOnly = !active.choice && !active.dates && !active.places && !active.base.folder_id;
    element('clearSpecies').hidden = !active.choice && !filtersOnly;
    element('clearSpecies').textContent = active.choice ? 'Clear taxon' : 'Clear Browse filters';
    element('speciesPath').replaceChildren();
    element('navigationChoices').replaceChildren();
    element('revealSpecies').hidden = true;
    let count;
    for (const section of sections) {
      const item = active[keys[section.axis]];
      if (item) count = section.breadcrumb(item) ?? count;
    }
    if (!active.choice && !active.dates && !active.places) count = sections[0]?.data?.total;
    element('speciesTotal').textContent = count == null ? '' : photoCount(count);
  }

  /** @param {SpeciesScope} base @param {NavigationAxis | 'folders'} skip */
  function facetBody(base, skip) {
    const filters = rules(skip);
    if (base.rules) filters.push(base.rules);
    if (base.year && skip !== 'dates') filters.push({field: 'timestamp', op: 'between',
      value: [base.year + '-01-01', base.year + '-12-31']});
    return JSON.stringify({rules: filters, visual: base.visual, collection_id: base.collection_id,
      folder_id: skip === 'folders' ? null : base.folder_id});
  }

  function refresh(force = false) {
    if (!mounted) return;
    const base = scope();
    if (active && JSON.stringify(base) !== JSON.stringify(active.base)) {
      active.base = base;
      if (!base.folder_id) active.direct = false;
      discardEmpty();
      remember();
    }
    for (const section of sections) section.refresh(base, force);
    if (isBrowse) {
      const filtered = !!(base.rules || base.visual || base.collection_id || rules('folders').length);
      document.dispatchEvent(new CustomEvent('vireo:folder-scope', {
        detail: {body: facetBody(base, 'folders'), filtered, force},
      }));
    }
    header();
  }

  class Section {
    /** @type {Map<string, SpeciesNode>} */
    nodes = new Map();
    /** @type {Map<string | null, SpeciesNode[]>} */
    children = new Map();
    /** @type {Map<string, boolean>} */
    expanded = new Map();
    /** @type {SpeciesFacet | null} */
    data = null;
    requestKey = '';
    generation = 0;

    /** @param {NavigationAxis} axis */
    constructor(axis) {
      this.axis = axis;
      this.label = axis === 'species' ? 'taxa' : axis;
      this.modeKey = 'vireo.' + axis + '.mode';
      this.tree = prefs.read(this.modeKey) !== 'list';
      this.details = /** @type {HTMLDetailsElement} */ (element(axis + 'Navigation'));
      const template = /** @type {HTMLTemplateElement} */ (element('navigationPanel'));
      this.details.append(template.content.cloneNode(true));
      this.details.querySelectorAll('[data-part]').forEach(el => { el.id = axis + el.getAttribute('data-part'); });
      this.details.querySelector('.species-controls [role=group]')?.setAttribute('aria-label', this.label + ' display');
      this.search = /** @type {HTMLInputElement} */ (element(axis + 'Find'));
      this.search.placeholder = 'Find ' + this.label + '…';
      this.search.setAttribute('aria-label', 'Find ' + this.label);
      this.rows = element(axis + 'Rows');
      this.rows.setAttribute('aria-label', 'Browse ' + this.label);
      this.status = element(axis + 'Status');
      if (axis === 'dates') {
        this.dateOrder = window.createDateOrder(() => {
          if (!this.data) return;
          this.indexRows(this.data.nodes);
          this.rows.scrollTop = 0;
          this.render();
        });
        this.search.parentElement?.append(this.dateOrder.button);
      }
    }

    get choice() { return active?.[keys[this.axis]]; }

    /** @param {SpeciesNode} node */
    choose(node) {
      if (!this.data) return;
      const {id, op} = node;
      const label = op === 'only' ? this.lineage(node).slice(-2).map(n => n.label).join(' · ') : node.label;
      this.reveal(node);
      if (node.leaves <= 8 && this.children.has(node.id)) this.expanded.set(node.id, true);
      if (!isBrowse) this.details.open = false;
      select(this.axis, {id, op, label});
    }

    /** @param {NavigationChoice} item */
    breadcrumb(item) {
      const selected = this.nodes.get(item.id);
      const species = this.axis === 'species';
      const path = species ? element('speciesPath') : document.createElement('span');
      const hidden = selected && (!this.tree || !selected.visible || this.search.value || !this.details.open);
      if (species) element('revealSpecies').hidden = !hidden;
      if (!selected) path.textContent = item.label;
      else for (const n of this.lineage(selected)) {
        if (path.childElementCount) path.append(' › ');
        const crumb = button(n.label, () => this.choose(n));
        crumb.title = [n.rank, n.scientific].filter(Boolean).join(' · ');
        path.append(crumb);
      }
      if (!species) {
        if (hidden) path.append(button('Reveal', () => this.showSelected()));
        const clear = button('×', () => select(this.axis, null));
        clear.setAttribute('aria-label', 'Clear ' + this.axis);
        path.append(clear);
        element('navigationChoices').append(path);
      }
      if (!this.data) return undefined;
      // A direct-only row folds into its parent if other filters remove
      // every more specific place. The original choice remains direct.
      if (!selected && this.axis === 'places' && item.op === 'only') {
        return this.nodes.get(item.id.replace(/:only$/, ''))?.direct || 0;
      }
      return selected?.count || 0;
    }

    /** @param {SpeciesNode} node */
    lineage(node) {
      const path = [node];
      let parent = node.parent;
      while (parent) {
        const ancestor = this.nodes.get(parent);
        if (!ancestor) break;
        path.unshift(ancestor);
        parent = ancestor.parent;
      }
      return path;
    }

    /** @param {SpeciesNode} node */
    reveal(node) {
      for (const parent of this.lineage(node).slice(0, -1)) this.expanded.set(parent.id, true);
    }

    /** @param {SpeciesNode} n @param {string} query */
    matches(n, query) {
      return [n.label, n.scientific, ...n.aliases].some(s => s?.toLocaleLowerCase().includes(query));
    }

    /** @param {SpeciesNode} n @param {number} level @param {boolean} flat */
    row(n, level, flat) {
      const el = document.createElement('div');
      el.className = 'species-row';
      el.style.setProperty('--level', String(level));
      const branch = !flat && this.children.has(n.id);
      const open = this.expanded.get(n.id) ?? false;
      if (branch) {
        const toggle = button(open ? '▾' : '▸', () => this.expand(n, !open));
        toggle.className = 'species-toggle';
        toggle.setAttribute('aria-expanded', String(open));
        toggle.setAttribute('aria-label', (open ? 'Collapse ' : 'Expand ') + n.label);
        el.append(toggle);
      } else if (!flat) {
        const space = document.createElement('span');
        space.className = 'species-toggle';
        el.append(space);
      }
      const target = button('', () => this.choose(n));
      target.className = 'species-target';
      target.dataset.identity = n.id;
      target.setAttribute('aria-pressed', String(this.choice?.id === n.id));
      target.title = this.lineage(n).map(item => item.label).join(' › ') + (n.scientific ? '\n' + n.scientific : '');
      const label = document.createElement('span');
      label.textContent = n.label;
      const context = n.op === 'only' ? [n.context, this.nodes.get(n.parent || '')?.label].filter(Boolean).join(' › ')
        : n.context ? n.context : n.rank === 'unmatched' ? (flat ? 'Unmatched tag' : '') : n.op === 'under' ? n.rank : flat ? n.scientific : '';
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
      this.rows.append(el);
      if (branch && open) for (const child of this.children.get(n.id) || []) this.row(child, level + 1, false);
    }

    /** @param {SpeciesNode} node @param {boolean} open */
    expand(node, open) {
      this.expanded.set(node.id, open);
      if (open && node.leaves <= 8) {
        for (const n of this.nodes.values()) {
          if (this.lineage(n).includes(node) && !this.expanded.has(n.id)) this.expanded.set(n.id, true);
        }
      }
      this.render();
    }

    render() {
      header();
      element(this.axis + 'Tree').setAttribute('aria-pressed', String(this.tree));
      element(this.axis + 'List').setAttribute('aria-pressed', String(!this.tree));
      if (!this.data || !this.details.open) return;
      const focused = document.activeElement;
      const id = focused?.closest('.species-row')?.querySelector('.species-target')?.getAttribute('data-identity');
      const toggle = focused?.classList.contains('species-toggle');
      const top = this.rows.scrollTop;
      this.rows.replaceChildren();
      const query = this.search.value.trim().toLocaleLowerCase();
      if (query || !this.tree) {
        for (const n of this.nodes.values()) {
          const listed = this.axis === 'places' || (n.visible && !this.children.has(n.id));
          if (query ? this.matches(n, query) : listed) this.row(n, 0, true);
        }
      } else {
        const roots = this.children.get(null) || [];
        for (const n of roots) if (n.rank !== 'unmatched' && n.id !== 'none') this.row(n, 0, false);
        const unmatched = roots.filter(n => n.rank === 'unmatched');
        if (unmatched.length) {
          const heading = document.createElement('strong');
          heading.textContent = 'Unmatched tags';
          this.rows.append(heading);
          for (const n of unmatched) this.row(n, 0, false);
        }
        const unknown = this.nodes.get('none');
        if (unknown) this.row(unknown, 0, false);
      }
      this.status.textContent = !this.rows.childElementCount ? (query ? 'No matching names' : 'No photos in this view')
        : photoCount(this.data.total) + (this.data.nodes.some(n => n.rank === 'unmatched') &&
          !this.data.nodes.some(n => n.rank && n.rank !== 'unmatched') ? ' · No matching taxonomy' : '');
      this.rows.scrollTop = top;
      if (id) {
        const item = this.rows.querySelector('[data-identity="' + CSS.escape(id) + '"]');
        const next = toggle ? item?.previousElementSibling : item;
        if (next instanceof HTMLElement) next.focus({preventScroll: true});
      }
    }

    /** @param {SpeciesNode[]} rows */
    indexRows(rows) {
      rows.sort((a, b) => this.dateOrder
        ? this.dateOrder.compare(a.id, b.id)
        : a.label.localeCompare(b.label) || a.id.localeCompare(b.id));
      this.nodes = new Map(rows.map(n => [n.id, n]));
      this.children = new Map();
      for (const n of rows) {
        if (!n.visible) continue;
        const siblings = this.children.get(n.tree_parent) || [];
        siblings.push(n);
        this.children.set(n.tree_parent, siblings);
      }
    }

    /** @param {SpeciesFacet} result */
    update(result) {
      this.data = result;
      this.indexRows(result.nodes);
      const selected = this.choice && this.nodes.get(this.choice.id);
      if (selected) this.reveal(selected);
      this.render();
    }

    /** @param {boolean} value */
    mode(value) {
      this.tree = value;
      prefs.write(this.modeKey, this.tree ? 'tree' : 'list');
      this.render();
    }

    /** @param {KeyboardEvent} event */
    move(event) {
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

    showSelected() {
      const selected = this.choice && this.nodes.get(this.choice.id);
      if (!selected) return;
      this.details.open = true;
      this.search.value = '';
      this.reveal(selected);
      this.mode(true);
      const id = CSS.escape(selected.id);
      const target = this.rows.querySelector('[data-identity="' + id + '"]');
      if (target instanceof HTMLElement) {
        target.focus();
        target.scrollIntoView({block: 'nearest'});
      } else {
        // A compressed ancestor is still a valid choice. Search exposes the
        // exact target as well as the full breadcrumb.
        this.search.value = selected.label;
        this.render();
        this.search.focus();
      }
    }

    /** @param {SpeciesScope} base @param {boolean} force */
    refresh(base, force) {
      if (!this.details.open && !this.choice && !(active && this.axis === 'species' && !active.dates && !active.places)) {
        if (force) this.requestKey = '';
        return;
      }
      const body = facetBody(base, this.axis);
      if (body === this.requestKey && !force) return this.render();
      this.requestKey = body;
      const seq = ++this.generation;
      this.status.textContent = 'Loading ' + this.label + '…';
      this.rows.replaceChildren();
      this.data = null;
      this.nodes.clear();
      const url = this.axis === 'species' ? '/api/browse/species' : '/api/browse/navigation/' + this.axis;
      window.safeFetch(url, {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body,
      }, {toast: false}).then(/** @param {SpeciesFacet} result */ result => {
        if (this.generation !== seq) return;
        if (source.workspace_id && source.workspace_id !== result.workspace_id) throw new Error('Library changed');
        setWorkspace(result.workspace_id, result.workspace);
        this.update(result);
      }).catch(() => {
        if (this.generation !== seq) return;
        this.requestKey = '';
        this.status.textContent = 'Could not load ' + this.label + '. ';
        this.status.append(button('Retry', () => this.refresh(scope(), true)));
      });
    }

    bind() {
      const {details, axis} = this;
      element(axis + 'Tree').addEventListener('click', () => this.mode(true));
      element(axis + 'List').addEventListener('click', () => this.mode(false));
      this.search.addEventListener('input', () => this.render());
      this.rows.addEventListener('keydown', event => this.move(event));
      details.addEventListener('toggle', () => {
        if (details.open) this.refresh(scope(), false);
        else header();
      });
      details.addEventListener('keydown', event => {
        if (event.key !== 'Escape') return;
        details.open = false;
        details.querySelector('summary')?.focus();
        event.stopPropagation();
      });
      if (isBrowse) details.open = axis === 'species' || !!this.choice;
      else document.addEventListener('click', event => {
        if (event.target instanceof Node && !event.composedPath().includes(details) &&
            !event.composedPath().includes(element('speciesView'))) details.open = false;
      });
    }
  }

  sections.push(new Section('species'), new Section('dates'), new Section('places'));
  let mounted = false;

  /** @param {() => SpeciesScope} readScope @param {(axis?: NavigationAxis) => void} onChange */
  function mount(readScope, onChange) {
    if (mounted) return;
    mounted = true;
    scope = readScope;
    change = onChange;
    discardEmpty();
    remember();
    element('clearSpecies').addEventListener('click', () => select('species', null));
    element('revealSpecies').addEventListener('click', () => sections[0]?.showSelected());
    for (const section of sections) section.bind();
    // The grid can paint while the filter registry is loading. Wait to
    // accept clicks until every section can read the restored scope.
    const tool = isBrowse ? '' : '&tool=highlights';
    element('openLibrary').setAttribute('href', '/library?source=library' + tool);
    element('browseAxes').inert = false;
    element('saveLibraryView').addEventListener('click', () => {
      if (!source.workspace_id) return;
      sessionStorage.setItem('vireo.library.transfer', JSON.stringify({...source, ...active, base: scope()}));
      location.assign('/library?source=filters&save=1' + tool);
    });
    window.addEventListener('popstate', event => {
      if (event.state && typeof event.state === 'object' && key in event.state) location.reload();
    });
    window.addEventListener('pageshow', event => { if (event.persisted) remember(); });
    refresh();
  }

  window.VireoSpeciesNavigation = {
    selection: () => active, leaveView, rules, rule: () => rules()[0] || null, verify, mount, refresh,
    folderChanged, setDate, setWorkspace,
  };
})();
