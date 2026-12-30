/* Universal photo filter bar — shared across Browse/Map/Review/Duplicates/Misses.
 *
 * Owns the filter expression (a smart-collection rule tree, the same JSON
 * collections store), its UI (live search, always-visible quick filters,
 * chips, and the rule-builder popover), pause state, and per-library persistence.
 * All evaluation is server-side: pages call VireoFilter.getRules() and
 * fetch /api/photos/query themselves; the module fires onChange when the
 * effective expression changes.
 *
 * Design + hard UI requirements (chip text = exact semantics, counts =
 * "how many results would I get", pause never loses filters, Advanced
 * toggle never rewrites the tree):
 * docs/plans/2026-07-19-universal-filters-design.md
 */
(function () {
  'use strict';

  const OP_LABELS = /** @type {Record<string, string>} */ ({
    'contains': 'contains',
    'word': 'matches the word',
    'word_prefix': 'has a word starting with',
    'phrase': 'contains the phrase',
    'not_contains': "doesn't contain",
    'is': 'is',
    'is not': 'is not',
    'starts_with': 'starts with',
    'ends_with': 'ends with',
    '>=': 'is at least',
    '<=': 'is at most',
    '>': 'is more than',
    '<': 'is less than',
    'between': 'is between',
    'in': 'is one of',
    'not_in': 'is not one of',
    'under': 'is under',
    'not_under': 'is not under',
    'recent': 'is in the last',
  });
  const RECENT_UNITS = [
    ['days', 'day', 'days'],
    ['weeks', 'week', 'weeks'],
    ['months', 'month', 'months'],
    ['years', 'year', 'years'],
  ];
  // Ready-made rules the Filters panel offers as buttons, grouped by what they
  // read. A button's label is also its chip's wording, unless a quick filter
  // configured in Settings names the same rule (see ``shortcutLabelFor``).
  // "With" and "Missing" on one field replace each other.
  const PANEL_PRESETS = /** @type {[string, [string, FilterLeaf][]][]} */ ([
    ['Flag', [
      ['Picked', { field: 'flag', op: 'is', value: 'flagged' }],
      ['Unflagged', { field: 'flag', op: 'is', value: 'none' }],
      ['Rejected', { field: 'flag', op: 'is', value: 'rejected' }],
      ['Exclude rejected', { field: 'flag', op: 'is not', value: 'rejected' }],
    ]],
    ['Location', [
      ['With GPS', { field: 'has_gps', op: 'is', value: 1 }],
      ['Missing GPS', { field: 'has_gps', op: 'is', value: 0 }],
      ['With a place tag', { field: 'has_location_keyword', op: 'is', value: 1 }],
      ['Missing place tag', { field: 'has_location_keyword', op: 'is', value: 0 }],
    ]],
    ['Species', [
      ['Missing species', { field: 'has_species', op: 'is', value: 0 }],
    ]],
    ['Exports and edits', [
      ['Exported', { field: 'has_exports', op: 'is', value: 1 }],
      ['Not yet exported', { field: 'has_exports', op: 'is', value: 0 }],
      ['Edited', { field: 'has_edits', op: 'is', value: 1 }],
      ['Not yet edited', { field: 'has_edits', op: 'is', value: 0 }],
    ]],
  ]);
  const UNRATED = /** @type {FilterLeaf} */ ({ field: 'rating', op: 'is', value: 0 });
  const PRESETS = PANEL_PRESETS.flatMap(([, presets]) => presets)
    .concat([['Unrated', UNRATED]]);
  // Shown on the row and the chip of a rule that has no value yet.
  const UNSET_RULE_NOTE = 'Not applied until you choose a value.';

  const state = /** @type {FilterState} */ ({
    page: 'browse',
    root: { mode: 'all', rules: [] },
    muted: false,
    // Browse merges clips locally. Keep this choice out of saved photo queries.
    mediaType: 'all',
    videoTotal: 0,
    visual: null,       // {prompt, strength} — the CLIP clause, outside the tree
    visualInfo: null,   // last server-reported visual status/coverage
    scopeLabel: '',
    scopeLocked: true,
    fields: null, onCollectionSaved: null,          // registry from /api/filters/fields (key -> spec)
    fieldOrder: [],
    excludedValues: {},    // page-specific enum values hidden from filter controls
    onChange: null,
    getContextRules: null, // page-supplied rules ANDed outside the user tree
    getScope: null,        // page-supplied {folder_id, collection_id} for /api/filters/values
    workspaceId: null,
    resultTotal: null,
    wouldMatch: null,      // count while paused
    advanced: false,
    ready: false,
    shortcuts: [],       // configured quick filters, rendered as the button row
    hiddenMissingFields: [], // "missing tag" quick filters the open view cannot use
  });

  // Library owns the expression in each window's view and supplies the full
  // scope for counts, including snapshots, folder exclusions and place tags.
  /** @type {FilterInitOptions['viewScope']} */
  let viewScope;
  let rootEl = /** @type {HTMLElement | null} */ (null);
  let snapshots = /** @type {FilterSnapshot[]} */ ([]);
  let persistTimer = /** @type {ReturnType<typeof setTimeout> | null} */ (null);
  let suggestTimer = /** @type {ReturnType<typeof setTimeout> | null} */ (null);
  let quickSearchTimer = /** @type {ReturnType<typeof setTimeout> | null} */ (null);
  let toastTimer = /** @type {ReturnType<typeof setTimeout> | null} */ (null);
  let wouldMatchEpoch = 0;
  let localEdits = false;
  let extensionOptions = /** @type {string[] | null} */ (null);
  let extensionRequest = /** @type {Promise<string[]> | null} */ (null);
  // What quick-search terms match: 'all' (every metadata value) or
  // 'keyword' (keyword names only). The toggle is remembered across pages;
  // an applied search records its own scope in ``_qs_scope``, and the
  // toggle follows it when the search is restored, unless the user has
  // explicitly toggled scope on this page — tracked separately so a
  // pending library restore can finish applying saved rules/mute/visual
  // state without stomping on the user's forward-looking scope choice.
  const SEARCH_SCOPE_KEY = 'vireo.filter.searchScope';
  const SEARCH_VERSION = 3;
  let searchScope = readSearchScope();
  let scopeExplicit = false;

  const $ = (/** @type {string} */ sel) => /** @type {HTMLElement} */ (/** @type {HTMLElement} */ (rootEl?.querySelector(sel)));
  const $$ = (/** @type {string} */ sel) => Array.from(/** @type {NodeListOf<HTMLElement>} */ (/** @type {NodeListOf<HTMLElement>} */ (rootEl?.querySelectorAll(sel))));
  /** @template T @param {T} v @returns {T} */
  const clone = (v) => JSON.parse(JSON.stringify(v));

  /** @returns {Promise<unknown>} */
  function fetchJson(/** @type {string} */ url, /** @type {RequestInit | undefined} */ options = undefined) {
    return fetch(url, options).then((r) => {
      if (!r.ok) return r.json().catch(() => ({})).then((body) => {
        throw new Error(body.error || body.message || `HTTP ${r.status}`);
      });
      return r.json();
    });
  }

  function loadRegistry() {
    if (state.fields) return Promise.resolve(state.fields);
    return /** @type {Promise<{fields: FilterRegisteredField[]}>} */ (fetchJson('/api/filters/fields')).then((data) => {
      const fields = /** @type {Record<string, FilterField>} */ ({}); state.fields = fields;
      state.fieldOrder = [];
      data.fields.forEach((f) => {
        fields[f.key] = f;
        state.fieldOrder.push(f.key);
      });
      return state.fields;
    });
  }

  // ---- rule model -------------------------------------------------------

  /** @returns {node is FilterGroup} */
  function isGroup(/** @type {FilterRule | null | undefined} */ node) {
    return !!node && typeof node === 'object' && Array.isArray(node.rules) && !('field' in node);
  }

  /** @returns {FilterLeaf[]} */
  function allLeaves(/** @type {FilterRule | null | undefined} */ node, /** @type {FilterLeaf[] | undefined} */ out = undefined) {
    const target = out || [];
    if (!node) return target;
    if (isGroup(node)) node.rules.forEach((child) => allLeaves(child, target));
    else target.push(node);
    return target;
  }

  function defaultOp(/** @type {FilterField | undefined} */ spec) {
    if (!spec) return 'is';
    if (spec.default_op) return spec.default_op;
    if (spec.type === 'text') return 'contains';
    if (spec.type === 'date') return 'recent';
    if (spec.type === 'enum') return 'in';
    if (spec.type === 'rating') return '>=';
    if (spec.type === 'folder') return 'under';
    return spec.ops[0] || 'is';
  }

  function fieldSpec(/** @type {string} */ field) {
    const spec = state.fields?.[field];
    const excluded = state.excludedValues[field] || [];
    if (!spec || !spec.values || !excluded.length) return spec;
    return { ...spec, values: spec.values.filter((value) => !excluded.includes(value)) };
  }

  function fieldValueAvailable(/** @type {string} */ field, /** @type {FilterScalar} */ value) {
    const spec = fieldSpec(field);
    return !spec || !spec.values || spec.values?.includes(/** @type {FilterScalar} */ (value));
  }

  // Strip excluded enum values out of a rule tree so a cross-page handoff
  // (or a legacy deep link) can't smuggle in a value the current page hides
  // from its own controls. Misses excludes ``flag=rejected`` because
  // ``/api/misses`` filters those rows out server-side; without this a
  // "Flag = Rejected" expression composed on Browse and handed to Misses
  // would render an always-empty grid.
  //
  // The rewrite is minimal: values the server excludes are dropped from
  // ``is``/``in`` clauses (leaves become no-ops rather than always-false
  // matchers); ``is not``/``not_in`` stay untouched because the excluded
  // value is already false by the page scope, so they are harmless. An
  // ``in`` rule left with no values, or a group left with no rules, is
  // pruned so we never send an empty ``in [] → false`` clause.
  /** @returns {FilterRule | null} */
  function sanitizeExcludedValues(/** @type {FilterRule | null} */ node) {
    if (!node) return null;
    if (isGroup(node)) {
      const rules = node.rules.map(sanitizeExcludedValues).filter((n) => n !== null);
      if (!rules.length) return null;
      return { ...node, rules };
    }
    const excluded = state.excludedValues[node.field];
    if (!excluded || !excluded.length) return node;
    if (node.op === 'is') return excluded.includes(/** @type {FilterScalar} */ (node.value)) ? null : node;
    if (node.op === 'in' && Array.isArray(node.value)) {
      const values = node.value.filter((v) => !excluded.includes(v));
      if (!values.length) return null;
      if (values.length === node.value.length) return node;
      return { ...node, value: values };
    }
    return node;
  }

  /** @returns {FilterGroup} */
  function sanitizeRoot(/** @type {FilterGroup | null} */ root) {
    if (!root || !Array.isArray(root.rules)) return { mode: 'all', rules: [] };
    const cleaned = sanitizeExcludedValues(root);
    return isGroup(cleaned) ? cleaned : { mode: root.mode || 'all', rules: [] };
  }

  /** @returns {FilterValue} */
  function defaultValue(/** @type {FilterField} */ spec, /** @type {string} */ op) {
    if (op === 'recent') return { n: 12, unit: 'months' };
    if (op === 'between') {
      if (spec.type === 'date') return ['2025-01-01', new Date().toISOString().slice(0, 10)];
      return [0, 100];
    }
    if (op === 'in' || op === 'not_in') return spec.values && spec.values.length ? [(spec.values[0] ?? '')] : [];
    if (spec.type === 'boolean') return 1;
    if (spec.type === 'enum') return spec.values && spec.values.length ? (spec.values[0] ?? '') : '';
    if (spec.type === 'rating') return 3;
    if (spec.type === 'number') return 0;
    if (spec.type === 'date') return new Date().toISOString().slice(0, 10);
    return '';
  }

  /** @returns {FilterValue} */
  function coerceValue(/** @type {FilterField} */ spec, /** @type {string} */ op, /** @type {FilterValue | undefined} */ prev) {
    if (op === 'recent') {
      return prev && typeof prev === 'object' && !Array.isArray(prev) && prev.n ? prev : defaultValue(spec, op);
    }
    if (op === 'between') {
      if (Array.isArray(prev) && prev.length === 2) return prev;
      return defaultValue(spec, op);
    }
    if (op === 'in' || op === 'not_in') {
      if (Array.isArray(prev)) return prev.length ? prev : defaultValue(spec, op);
      if (prev != null && typeof prev !== 'object' && prev !== '' && (!spec.values || spec.values.includes(prev))) return [prev];
      return defaultValue(spec, op);
    }
    if (Array.isArray(prev)) return prev.length ? prev[0] ?? null : defaultValue(spec, op);
    if (prev && typeof prev === 'object') return defaultValue(spec, op);
    if (spec.type === 'enum' && spec.values && !spec.values.includes(/** @type {FilterScalar} */ (prev))) {
      return spec.values.length ? (spec.values[0] ?? '') : '';
    }
    if (prev == null || prev === '') return defaultValue(spec, op);
    return prev;
  }

  /** @returns {FilterLeaf} */
  function makeRule(/** @type {string} */ field, /** @type {string | undefined} */ op = undefined, /** @type {FilterValue | undefined} */ value = undefined) {
    const spec = fieldSpec(field) || {label: field, type: 'text', ops: ['contains']};
    const resolvedOp = op || defaultOp(spec);
    return { field, op: resolvedOp, value: value == null ? defaultValue(spec, resolvedOp) : value };
  }

  function getNodeAtPath(/** @type {string | undefined} */ path) {
    if (path === 'root' || path === '') return state.root;
    let node = /** @type {FilterRule | undefined} */ (state.root);
    String(path).split('.').forEach((idx) => {
      node = node && node.rules ? node.rules[Number(idx)] : undefined;
    });
    return node;
  }

  function getParentAtPath(/** @type {string} */ path) {
    const parts = String(path).split('.');
    const index = Number(parts.pop());
    let parent = /** @type {FilterGroup | undefined} */ (state.root);
    parts.forEach((idx) => { const next = parent?.rules[Number(idx)]; parent = isGroup(next) ? next : undefined; });
    return { parent, index };
  }

  /** @returns {boolean} */
  function removeByReference(/** @type {FilterRule} */ node, /** @type {FilterRule} */ target) {
    if (!isGroup(node)) return false;
    const idx = node.rules.indexOf(target);
    if (idx >= 0) { node.rules.splice(idx, 1); return true; }
    return node.rules.some((child) => removeByReference(child, target));
  }

  // Structural equality for rule nodes. Quick filters are stored expressions,
  // so "is this shortcut on?" is "is this exact node in the expression?".
  /** @returns {boolean} */
  function sameNode(/** @type {unknown} */ a, /** @type {unknown} */ b) {
    if (a === b) return true;
    if (!a || !b || typeof a !== 'object' || typeof b !== 'object') return a === b;
    if (Array.isArray(a) || Array.isArray(b)) {
      return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
        a.every((item, i) => sameNode(item, b[i]));
    }
    const left = /** @type {Record<string, unknown>} */ (a); const right = /** @type {Record<string, unknown>} */ (b); const keys = Object.keys(left).filter((k) => left[k] !== undefined);
    const otherKeys = Object.keys(right).filter((k) => right[k] !== undefined);
    if (keys.length !== otherKeys.length) return false;
    return keys.every((k) => Object.hasOwn(b, k) && sameNode(left[k], right[k]));
  }

  // ---- configured quick filters ----------------------------------------

  // The button row is whatever Settings → Quick filters holds; see
  // vireo/filter_shortcuts.py for the entry shape. Buttons are painted as
  // soon as the list lands — disabled, like the rest of the bar, until the
  // field registry makes them safe to click.
  function loadShortcuts() {
    return /** @type {Promise<{shortcuts: FilterShortcut[], groups: FilterShortcutGroup[]}>} */ (fetchJson('/api/filters/shortcuts')).then((data) => {
      state.shortcuts = Array.isArray(data.shortcuts) ? data.shortcuts : [];
      renderShortcutButtons(Array.isArray(data.groups) ? data.groups : []);
    }).catch(() => {
      // A bar without its shortcut row still searches and filters; losing
      // the whole page over one decoration would be worse.
      state.shortcuts = [];
      renderShortcutButtons([]);
    });
  }

  function renderShortcutButtons(/** @type {FilterShortcutGroup[]} */ groups) {
    const host = /** @type {HTMLElement} */ ($('.vf-shortcuts'));
    const hint = /** @type {HTMLElement} */ ($('.vf-missing-hint'));
    /** @type {NodeListOf<HTMLElement>} */ (host.querySelectorAll('.vf-shortcut-group')).forEach((el) => el.remove());
    const frag = document.createDocumentFragment();
    groups.forEach((group) => {
      const box = document.createElement('div');
      box.className = 'vf-shortcut-group ' + (group.style === 'segmented'
        ? 'vf-segmented vf-quick-segment' : 'vf-quick-pills');
      box.setAttribute('role', 'group');
      group.shortcuts.forEach((shortcut) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.dataset.shortcut = shortcut.id;
        btn.dataset.kind = shortcut.kind;
        if (shortcut.field) btn.dataset.field = shortcut.field;
        if (shortcut.kind === 'enum') btn.dataset.value = String(shortcut.value);
        if (shortcut.group) btn.dataset.group = shortcut.group;
        btn.setAttribute('aria-pressed', 'false');
        // Enabled only by renderQuick, once handlers and restored state are
        // ready — an early click must not be lost or overwritten by init.
        btn.disabled = true;
        btn.textContent = shortcut.label;
        box.appendChild(btn);
      });
      frag.appendChild(box);
    });
    host.insertBefore(frag, hint);
    host.hidden = !groups.length;
  }

  function shortcutById(/** @type {string | undefined} */ id) {
    return state.shortcuts.find((s) => s.id === id) || null;
  }

  // Ungrouped shortcuts are their own group: they toggle a standalone clause
  // instead of merging with a neighbor.
  function shortcutGroupKey(/** @type {FilterShortcut} */ shortcut) {
    return shortcut.group || `\u0000${shortcut.id}`;
  }

  // Fields covered by the missing-tag buttons that share this group — the
  // set that ORs together into "missing either tag".
  function missingGroupFields(/** @type {FilterShortcut} */ shortcut) {
    const key = shortcutGroupKey(shortcut);
    const fields = state.shortcuts
      .filter((s) => s.kind === 'missing' && shortcutGroupKey(s) === key)
      .map((s) => s.field);
    // A panel preset with no Settings quick filter stands alone.
    return fields.length ? fields : [shortcut.field];
  }

  // The values the rule engine reads as yes and as no on a yes/no field.
  const YES = /** @type {FilterValue[]} */ ([true, 1, '1', 'true']);
  const NO = /** @type {FilterValue[]} */ ([false, 0, '0', 'false']);

  // A field's type. The fields the panel's buttons use have one before the
  // field list has loaded, so a page can word their chips from the start.
  function fieldType(/** @type {string} */ field) {
    if (state.fields) return state.fields[field]?.type || '';
    return field === 'flag' ? 'enum' : field === 'rating' ? 'rating' : field.startsWith('has_') ? 'boolean' : '';
  }

  // The clause a stored leaf means, whichever spelling saved it. It rewrites
  // only what the rule engine reads the same way: on a yes/no field,
  // ``equals`` is ``is``, true/1/"1"/"true" is 1, false/0/"0"/"false" is 0 and
  // ``is not yes`` is ``is no``; on a list-of-values field, ``equals`` is
  // ``is`` and a list operator holding one value is the scalar operator; on a
  // rating, ``equals`` is ``is`` and "3" is 3. Anything else comes back as
  // stored. A label, a button's pressed state and the edit a click makes all
  // read a clause through here, so they cannot disagree about it.
  /** @returns {FilterLeaf} */
  function normalForm(/** @type {FilterLeaf} */ node) {
    const type = fieldType(node.field);
    let op = node.op;
    let value = node.value;
    if (['boolean', 'enum', 'rating'].includes(type) && op === 'equals') op = 'is';
    if (type === 'boolean') {
      const readable = (op === 'is' || op === 'is not') && (YES.includes(value) || NO.includes(value));
      if (!readable) return { field: node.field, op: node.op, value };
      value = Number(YES.includes(value) === (op === 'is'));
      op = 'is';
    } else if (type === 'enum' && Array.isArray(value) && value.length === 1 && (op === 'in' || op === 'not_in')) {
      op = op === 'in' ? 'is' : 'is not';
      value = /** @type {FilterScalar} */ (value[0]);
    } else if (type === 'rating' && typeof value === 'string' && value.trim() && !Number.isNaN(Number(value))) {
      value = Number(value);
    }
    return { field: node.field, op, value };
  }

  // What a chip and a rule row show: the operator and the value of one
  // reading, never the stored operator beside a rewritten value. A yes/no
  // rule the engine can read shows as "is" with Yes or No, and ``equals``
  // shows as ``is`` where the engine reads it so. Every other rule shows its
  // stored operator and stored value.
  /** @returns {FilterLeaf} */
  function shownForm(/** @type {FilterLeaf} */ node) {
    const form = normalForm(node);
    if (fieldType(node.field) === 'boolean' && form.op === 'is' && (form.value === 1 || form.value === 0)) return form;
    return { ...node, op: node.op === 'equals' ? form.op : node.op };
  }

  // The same reading for a leaf that is only field, operator and value. A
  // leaf with a qualifier (a pinned model, a case flag) is no button's clause.
  /** @returns {FilterLeaf | null} */
  function plainForm(/** @type {FilterRule | null | undefined} */ node) {
    return node && !isGroup(node) && isPlainLeaf(node) ? normalForm(node) : null;
  }

  // Whether two rule nodes are the same clause, whatever spelling each has.
  function sameClause(/** @type {FilterRule | null | undefined} */ a, /** @type {FilterRule | null | undefined} */ b) {
    const left = plainForm(a);
    const right = plainForm(b);
    return left && right ? sameNode(left, right) : sameNode(a, b);
  }

  // Distinguish unidentified local photos from species missing on
  // iNaturalist. Custom shortcut labels still take precedence.
  let shortcutTool = '';
  function localLabel(/** @type {string} */ label) {
    return shortcutTool === 'inaturalist' && label === 'Missing species' ? 'Unidentified photos' : label;
  }

  function shortcutLabelFor(/** @type {FilterRule} */ node) {
    // An enum button stores ``field in [value]``, which is still that one
    // button's clause. Two or more values match no single button and fall
    // through to the generic "is one of" wording.
    const match = state.shortcuts.find((s) => sameClause(s.rules, node));
    return match ? localLabel(match.label) : null;
  }

  // Which of the panel's presets this rule is, or null.
  function presetFor(/** @type {FilterRule | null | undefined} */ node) {
    const form = plainForm(node);
    return (form && PRESETS.find(([, rule]) => sameNode(rule, form))) || null;
  }

  function presetLabelFor(/** @type {FilterRule} */ node) {
    const preset = presetFor(node);
    return preset ? localLabel(preset[0]) : null;
  }

  // The Settings quick filter for the same rule when there is one, so a panel
  // button and its twin in the button row always switch the same clause.
  /** @returns {FilterShortcut} */
  function presetShortcut(/** @type {string} */ label, /** @type {FilterLeaf} */ rule) {
    const configured = state.shortcuts.find((s) => sameClause(s.rules, rule));
    if (configured) return configured;
    const type = fieldType(rule.field);
    const kind = type === 'boolean' && !rule.value ? 'missing'
      : type === 'enum' && rule.op === 'is' ? 'enum' : 'rules';
    return { id: '', label, rules: rule, kind, field: rule.field,
      value: kind === 'enum' ? String(rule.value) : undefined };
  }

  // Clone ``root`` with every leaf matching ``drop`` removed, plus any
  // group that becomes empty along the way. Dropping empty groups is not
  // optional: ``_RuleQueryBuilder.build_node`` compiles an empty ``any``
  // group to ``0``, so leaving one behind would AND into the compiled
  // query (and into any scope request built from the result) and collapse
  // the grid to nothing — never substitute "true" for the removed leaf,
  // which inverts any/none groups (prototype review finding).
  /** @returns {FilterGroup} */
  function prunedTree(/** @type {FilterGroup} */ root, /** @type {(node: FilterLeaf) => boolean} */ drop) {
    /** @returns {FilterRule | null} */
  function walk(/** @type {FilterRule} */ node) {
      if (!isGroup(node)) return drop(node) ? null : clone(node);
      const kept = node.rules.map(walk).filter((c) => c !== null);
      if (!kept.length) return null;
      return { ...clone({ ...node, rules: [] }), rules: kept };
    }
    const cleaned = walk(root); return isGroup(cleaned) ? cleaned : { mode: 'all', rules: [] };
  }

  // A rule whose control is a list to pick from, with nothing picked, is a
  // filter the user is still building. It stays in the bar, where its chip
  // and its row say it is not applied, and is left out of every expression
  // the bar hands to a page or the server, where an empty ``in`` list
  // matches no photo and would blank the grid before a value is chosen.
  // A field the registry does not describe (``photo_ids``) keeps its
  // literal meaning: an empty hand-picked set matches nothing.
  function isUnsetRule(/** @type {FilterRule | null | undefined} */ node) {
    if (!node || isGroup(node) || !state.fields?.[node.field]) return false;
    if (node.op === 'in' || node.op === 'not_in') return Array.isArray(node.value) && !node.value.length;
    return Boolean(usesValuePicker(node) || node.field === 'extension') &&
      (node.value == null || node.value === '');
  }

  /** @returns {boolean} */
  function nodeApplied(/** @type {FilterRule} */ node) {
    return isGroup(node) ? node.rules.some(nodeApplied) : !isUnsetRule(node);
  }

  // The expression in force: the user's tree without the rules that have no
  // value yet and without the groups that leaves empty, so an ``any`` group
  // holding only such a rule does not compile to false.
  function appliedRoot() {
    return prunedTree(state.root, isUnsetRule);
  }

  function rulesWithout(/** @type {FilterRule} */ target) {
    return prunedTree(state.root, (n) => n === target || isUnsetRule(n));
  }

  function rulesWithoutFields(/** @type {FilterGroup} */ root, /** @type {string[]} */ fields) {
    return prunedTree(root, (n) => fields.includes(n.field));
  }

  // Compose ``context`` and the remaining rule tree ``others`` into one
  // ``all`` tree for a /api/filters/values request. Concatenating
  // ``others.rules`` would discard the root mode: a tree whose root is
  // ``any`` or ``none`` (NOT(…) / OR(…)) would silently become ``all``,
  // scoping values to the wrong photo set and letting the 50-result cap
  // fill with values from outside the active grid. Wrap non-``all``
  // subtrees so their mode survives, and
  // drop empty subtrees so an empty ``any`` doesn't short-circuit the
  // scope to false (``prunedTree`` already prunes nested empties).
  function composeScopeRules(/** @type {FilterRule[]} */ context, /** @type {FilterGroup} */ others) {
    const combined = clone(context);
    if (others && others.rules && others.rules.length) {
      if (others.mode === 'all') combined.push(...others.rules);
      else combined.push(others);
    }
    return { mode: 'all', rules: combined };
  }

  // ---- labels -----------------------------------------------------------

  /** @returns {string | number | boolean | null} */
  function valueLabel(/** @type {FilterField} */ spec, /** @type {FilterLeaf} */ rule) {
    const labels = rule.value_labels || spec.labels || {};
    if (rule.op === 'in' || rule.op === 'not_in') {
      const values = Array.isArray(rule.value) ? rule.value : [rule.value];
      return values.map((v) => labels[String(v)] || v).join(', ') || '(none)';
    }
    if (rule.op === 'recent') {
      const spec2 = rule.value && typeof rule.value === 'object' && !Array.isArray(rule.value) ? rule.value : {n: 12, unit: 'months'};
      const unit = RECENT_UNITS.find(([k]) => k === spec2.unit) || ['days', 'day', 'days'];
      return `${spec2.n} ${Number(spec2.n) === 1 ? unit[1] : unit[2]}`;
    }
    if (rule.op === 'between') {
      const pair = Array.isArray(rule.value) ? rule.value : ['', ''];
      return `${pair[0]} and ${pair[1]}`;
    }
    // A value the engine cannot read as yes or no is shown as stored.
    if (spec.type === 'boolean') return rule.value === 1 ? 'Yes' : rule.value === 0 ? 'No' : String(rule.value);
    if (spec.type === 'rating') {
      return `${rule.value} ${Number(rule.value) === 1 ? 'star' : 'stars'}`;
    }
    return labels[String(rule.value)] ?? String(rule.value);
  }

  // ``literal`` describes the rule itself, ignoring any quick-filter label
  // configured for it — what the Settings list needs while naming a button.
  function ruleLabel(/** @type {FilterLeaf} */ rule, /** @type {boolean | undefined} */ literal = undefined) {
    // A rule with no value names its field and says so, whatever button or
    // operator made it: "is one of (none)" reads like a filter in force.
    if (isUnsetRule(rule)) return `${state.fields?.[rule.field]?.label || rule.field}: nothing chosen`;
    // A clause set by a quick filter reads back with that button's words —
    // the chip must name the thing the user clicked, not a paraphrase.
    const fromShortcut = literal ? null : shortcutLabelFor(rule);
    if (fromShortcut) return fromShortcut;
    // Settings names a stored rule literally, apart from the "Missing X"
    // wording it has always used.
    const fromPreset = !literal || isMissingTagRule(rule) ? presetLabelFor(rule) : null;
    if (fromPreset) return fromPreset;
    if (rule.field === 'keyword_identity') return 'Keyword · ' + (rule.label || 'Selected species or place');
    if (['burst_id', 'duplicate_group'].includes(rule.field)) {
      const label = rule.value_label || (rule.field === 'burst_id' ? 'Saved burst' : 'Saved duplicate group');
      return `${rule.op === 'is not' ? 'Outside' : 'In'} ${label}`;
    }
    if (rule.field === 'photo_ids') {
      const n = Array.isArray(rule.value) ? rule.value.length : 0;
      return rule.value_label ? `${rule.value_label} · ${n} selected photos` : `${n} hand-picked photo${n === 1 ? '' : 's'}`;
    }
    if (rule.field === 'life_list_uncounted') {
      try {
        const token = JSON.parse(String(rule.value));
        if (token && typeof token.name === 'string' && token.name) {
          return `Uncounted identification · ${token.name}`;
        }
      } catch (e) { /* Invalid tokens fail closed on the server. */ }
      return 'Uncounted identification';
    }
    const spec = state.fields?.[rule.field] || { label: rule.field, type: 'text', ops: [] };
    const shown = shownForm(rule);
    return `${spec.label} ${OP_LABELS[shown.op] || shown.op} ${valueLabel(spec, shown)}`;
  }

  // Sentence form of a whole node: a leaf reads as one clause, a group as
  // its children joined by the logic that combines them.
  /** @returns {string} */
  function describeNode(/** @type {FilterRule} */ node, /** @type {boolean | undefined} */ literal = undefined) {
    if (!isGroup(node)) return ruleLabel(node, literal);
    const parts = node.rules.map((child) => describeNode(child, literal));
    if (node.mode === 'none') return `NOT (${parts.join(' OR ')})`;
    const joined = parts.join(node.mode === 'any' ? ' OR ' : ' AND ');
    return parts.length > 1 && node.mode === 'any' ? `(${joined})` : joined;
  }

  function quickSearchGroup() {
    return state.root.rules.find((n) => isGroup(n) && n._qs);
  }

  function readSearchScope() {
    try {
      return window.localStorage.getItem(SEARCH_SCOPE_KEY) === 'keyword' ? 'keyword' : 'all';
    } catch (e) {
      return 'all';
    }
  }

  function groupScope(/** @type {FilterRule | undefined} */ group) {
    return group && group._qs_scope === 'keyword' ? 'keyword' : 'all';
  }

  function quickSearchLabel(/** @type {FilterRule} */ group) {
    return groupScope(group) === 'keyword' ? 'Keywords' : 'Search';
  }

  function chipEntries(/** @type {FilterGroup} */ root = state.root) {
    const entries = /** @type {FilterChip[]} */ ([]);
    if (state.mediaType !== 'all') {
      entries.push({ media: true, label: state.mediaType === 'videos' ? 'Videos' : 'Photos' });
    }
    if (state.visual) {
      const status = state.visualInfo && state.visualInfo.status;
      entries.push({
        visual: true,
        error: Boolean(status && status !== 'ok'),
        label: `✦ Visually similar · “${state.visual.prompt}”`,
      });
    }
    if (root.mode && root.mode !== 'all' && root.rules.length) {
      entries.push({ node: root, label: describeNode(root), unset: !nodeApplied(root) });
      return entries;
    }
    root.rules.forEach((node) => {
      const fromShortcut = isGroup(node) && !node._qs ? shortcutLabelFor(node) : null;
      if (isGroup(node) && node._qs) {
        entries.push({ node, label: `${quickSearchLabel(node)}: “${node._qs_text}”`, qs: true });
      } else if (fromShortcut) {
        // A grouped expression set by one button removes as one chip.
        entries.push({ node, label: fromShortcut });
      } else if (isMissingTagGroup(node) && isGroup(node)) {
        entries.push({ node, label: node.rules.map((rule) => describeNode(rule)).join(' OR ') });
      } else {
        entries.push({ node, label: describeNode(node), unset: !nodeApplied(node) });
      }
    });
    return entries;
  }

  // ---- public expression ------------------------------------------------

  function userRules() {
    return appliedRoot();
  }

  // AND the page-context rules with the user's root expression while
  // preserving that expression's group mode. Concatenating
  // ``state.root.rules`` directly into an outer ``{mode: 'all', rules: …}``
  // wrapper would flatten a saved ``{mode: 'any'}`` or ``{mode: 'none'}``
  // root — the Edit Rules modal in Browse can save either — from OR/NOT
  // into AND, silently changing what the reopened collection matches.
  // Non-'all' roots are wrapped as a nested
  // child so the outer AND with the context is honored without collapsing
  // the inner OR/NOT.
  function composeWithContext(/** @type {FilterRule[]} */ context, /** @type {FilterGroup} */ root) {
    const ctx = clone(context);
    const rootMode = (root && root.mode) || 'all';
    const rootRules = (root && Array.isArray(root.rules)) ? root.rules : [];
    if (rootMode === 'all') {
      if (!ctx.length && !rootRules.length) return [];
      return { mode: 'all', rules: ctx.concat(clone(rootRules)) };
    }
    if (!ctx.length) return clone(root);
    return { mode: 'all', rules: ctx.concat([clone(root)]) };
  }

  function effectiveRules() {
    const context = state.getContextRules ? state.getContextRules() : [];
    if (state.muted) {
      if (!context.length) return [];
      return { mode: 'all', rules: clone(context) };
    }
    return composeWithContext(context, appliedRoot());
  }

  // Anything in the bar, applied or not: what Clear removes.
  function hasUserFilters() {
    return state.mediaType !== 'all' || state.root.rules.length > 0 || Boolean(state.visual);
  }

  // Whether the user's expression narrows the results. A rule with nothing
  // chosen does not.
  function hasAppliedFilters() {
    return state.mediaType !== 'all' || hasPhotoFilters();
  }

  function hasPhotoFilters() {
    return Boolean(state.visual) || state.root.rules.some(nodeApplied);
  }

  // ---- mutation + change plumbing --------------------------------------

  function snapshot() {
    const nested = state.root.rules.findIndex((node) => isGroup(node) && nestedRoots.has(node));
    snapshots.push(clone({ mediaType: state.mediaType, root: state.root, muted: state.muted, visual: state.visual, nested }));
    if (snapshots.length > 20) snapshots.shift();
  }

  // One action in the panel is one Undo step and one reload of the page,
  // however many edits it makes: the snapshot is taken here, and the page
  // hears about the change once, after the last edit.
  let step = /** @type {{ edits: number, reason: string | null } | null} */ (null);
  function asOneStep(/** @type {() => void} */ fn) {
    snapshot();
    const open = { edits: 0, reason: /** @type {string | null} */ (null) };
    step = open;
    try { fn(); } finally { step = null; }
    if (!open.edits) snapshots.pop();
    else if (state.onChange) state.onChange({ reason: open.reason });
  }

  // A quick filter narrows the expression. An OR/NOT root cannot take another
  // AND clause, so it moves whole under a new ``all`` root. The moved group is
  // remembered: when it is the only rule left, it becomes the root again and
  // the expression reads exactly as it did before the quick filter.
  const nestedRoots = new WeakSet();

  function nestRoot() {
    const inner = state.root;
    if (inner.rules.length) nestedRoots.add(inner);
    state.root = { mode: 'all', rules: inner.rules.length ? [inner] : [] };
  }

  function unnestRoot() {
    const only = state.root.rules.length === 1 ? state.root.rules[0] : null;
    if (state.root.mode === 'all' && only && isGroup(only) && nestedRoots.has(only)) state.root = only;
  }

  function mutate(/** @type {() => void} */ fn, /** @type {FilterMutationOptions | undefined} */ opts = undefined) {
    localEdits = true;
    const options = opts || {};
    // A pending debounced edit would replay stale input against the
    // re-rendered tree (e.g. overwrite a just-picked suggestion with the
    // half-typed text). Nothing survives across a mutate.
    clearTimeout(editDebounce ?? undefined);
    editDebounce = null;
    if (!options.noSnapshot && !step) snapshot();
    fn();
    unnestRoot();
    // lightRender: state committed from a live input — refresh chips and
    // counters but leave the rule tree DOM (and the focused input + its
    // open suggest dropdown) untouched. Full re-renders mid-typing were
    // the root of a whole class of prototype-review bugs.
    if (options.lightRender) renderLight();
    else render();
    // Persistence writes the expanded rule tree into ui_state. Opening a
    // saved collection would then snapshot its whole photo_ids list into
    // every library-state fetch, and a later reload would restore that
    // stale expansion instead of re-resolving the live collection —
    // membership edits/deletes wouldn't show through.
    // Callers opening a saved expression pass ``noPersist: true`` so the
    // load itself isn't persisted; subsequent user edits go through
    // mutate() again without the flag and persist normally.
    if (!options.noPersist) schedulePersist();
    // `reason` (optional string) is forwarded to onChange so pages can
    // pick per-cause reload behavior — e.g. Browse preserving the
    // current photo when filters are removed, while additions and edits
    // can start a fresh view.
    if (step) {
      step.edits += 1;
      step.reason = options.reason || null;
    } else if (state.onChange && !options.silent) state.onChange({ reason: options.reason || null });
    if (state.muted) refreshWouldMatch();
  }

  function undo() {
    setSearchError('');
    const prev = snapshots.pop();
    if (!prev) return;
    // An undo that only restores the media type (or the pause state when no
    // photo filter is set) changes nothing but which loaded cards show, so it
    // takes the same local, unpersisted path as setMediaType()/toggleMute().
    // Otherwise Browse would treat it as an expression change and detach an
    // open saved collection.
    const sameExpression = JSON.stringify(prev.root) === JSON.stringify(state.root)
      && JSON.stringify(prev.visual || null) === JSON.stringify(state.visual || null);
    const mediaOnly = sameExpression && (prev.muted === state.muted || !hasPhotoFilters());
    state.mediaType = prev.mediaType || 'all';
    state.root = prev.root;
    // The snapshot is a copy, so the group a quick filter moved under ``all``
    // is a new object here. Remember it again, so removing that quick filter
    // still leaves the expression as it was.
    const moved = prev.root.rules[prev.nested ?? -1];
    if (moved && isGroup(moved)) nestedRoots.add(moved);
    state.muted = prev.muted;
    state.visual = prev.visual || null;
    render();
    if (!mediaOnly) schedulePersist();
    if (state.onChange) state.onChange({ reason: mediaOnly ? 'mediaType' : null });
  }

  function toast(/** @type {string} */ text, /** @type {boolean | undefined} */ withUndo = undefined) {
    const el = /** @type {HTMLElement} */ ($('.vf-toast'));
    if (!el) return;
    /** @type {HTMLElement} */ (el.querySelector('span')).textContent = text;
    /** @type {HTMLButtonElement} */ (el.querySelector('button')).hidden = !withUndo;
    el.hidden = false;
    clearTimeout(toastTimer ?? undefined);
    toastTimer = setTimeout(() => { el.hidden = true; }, 4200);
  }

  function refreshWouldMatch() {
    const epoch = ++wouldMatchEpoch;
    if (state.mediaType === 'videos') return;
    const context = state.getContextRules ? state.getContextRules() : [];
    // Mirror effectiveRules' mode-preserving compose: a paused-view
    // "would match" counter must reflect what unpausing would apply, not
    // an AND-flattened version of an any/none root.
    const rules = composeWithContext(context, appliedRoot());
    const body = viewScope ? {...viewScope(Array.isArray(rules) ? {mode:'all',rules} : rules, state.visual), preview: true}
      : { ...state.getScope?.(), rules, per_page: 1, visual: state.visual || undefined };
    state.wouldMatch = null;
    /** @type {Promise<{total: number}>} */ (fetchJson(viewScope ? '/api/library/resolve' : '/api/photos/query', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    })).then((data) => {
      if (epoch !== wouldMatchEpoch || !state.muted) return;
      state.wouldMatch = data.total;
      renderMuteState();
    }).catch(() => { /* The note then shows no count. */ });
  }

  // ---- persistence ------------------------------------------------------

  function schedulePersist() {
    if (!state.workspaceId) return;
    clearTimeout(persistTimer ?? undefined);
    persistTimer = setTimeout(persistNow, 800);
  }

  function persistNow() {
    if (!state.workspaceId) return;
    // Read-modify-write ui_state so other keys survive.
    /** @type {Promise<FilterWorkspace>} */ (fetchJson('/api/catalog')).then((ws) => {
      if (ws.id !== state.workspaceId) return;
      const uiState = parseUiState(ws.ui_state);
      if (!uiState.universal_filters) uiState.universal_filters = {};
      uiState.universal_filters[state.page] = {
        root: state.root, muted: state.muted, visual: state.visual,
      };
      // The server JSON-encodes ui_state itself — send the object, or the
      // stored value ends up double-encoded and unreadable on restore.
      return fetchJson(`/api/catalog`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ui_state: uiState }),
      });
    }).catch(() => { toast('Could not save these filters for your next visit.'); });
  }

  /** @returns {FilterUiState} */
  function parseUiState(/** @type {unknown} */ raw) {
    if (raw == null) return {};
    let value = raw;
    try {
      // Tolerate one level of legacy double-encoding.
      if (typeof value === 'string') value = JSON.parse(value);
      if (typeof value === 'string') value = JSON.parse(value);
    } catch (e) { return {}; }
    return value && typeof value === 'object' ? /** @type {FilterUiState} */ (value) : {};
  }

  function restorePersisted() {
    return /** @type {Promise<FilterWorkspace>} */ (fetchJson('/api/catalog')).then((ws) => {
      state.workspaceId = ws.id;
      // Startup can finish after the user has already searched or cleared
      // the bar. Saved filters must never replace that newer intent.
      if (localEdits) return false;
      const uiState = parseUiState(ws.ui_state);
      const saved = uiState.universal_filters && uiState.universal_filters[state.page];
      if (saved && saved.root && Array.isArray(saved.root.rules)) {
        // Persisted state predates the current excludedValues config in
        // some cases (e.g. a page tightens its excluded set); keep the
        // guarantee that hidden values never reach the rule tree.
        state.root = sanitizeRoot(saved.root);
        state.muted = Boolean(saved.muted);
        state.visual = (
          saved.visual && typeof saved.visual.prompt === 'string' && saved.visual.prompt
        ) ? { prompt: saved.visual.prompt,
              strength: ['broad', 'balanced', 'strict'].includes(saved.visual.strength)
                ? saved.visual.strength : 'balanced' }
          : null;
        return true;
      }
      return false;
    }).catch(() => false);
  }

  // ---- deep links -------------------------------------------------------

  /** @returns {FilterRule[]} */
  function paramRules(/** @type {URLSearchParams} */ params) {
    /** @type {FilterRule[]} */
    const rules = [];
    if (params.has('keyword_identity')) {
      rules.push({field: 'keyword_identity', op: 'equals', value: params.get('keyword_identity'),
                  label: params.get('keyword_label') || 'Selected species or place'});
    }
    const ratingMin = params.get('rating_min');
    if (ratingMin) rules.push(makeRule('rating', '>=', Number(ratingMin)));
    const flag = params.get('flag');
    if (flag) rules.push(makeRule('flag', 'is', flag));
    const color = params.get('color_label');
    if (color) rules.push(makeRule('color_label', 'in', [color]));
    const dateFrom = params.get('date_from');
    if (dateFrom) rules.push(makeRule('timestamp', '>=', dateFrom));
    const dateTo = params.get('date_to');
    if (dateTo) rules.push(makeRule('timestamp', '<=', dateTo));
    // Match the map's coordinate-source precedence while preserving older URL aliases.
    let locationStatus = params.get('location_status');
    if (!locationStatus && params.get('missing_gps') === '1') locationStatus = 'none';
    if (locationStatus === 'has_gps') locationStatus = 'exif';
    if (locationStatus === 'reviewed_gps') {
      rules.push(makeRule('has_reviewed_gps', 'is', 1));
    } else if (locationStatus === 'exif' || locationStatus === 'assigned' || locationStatus === 'none') {
      rules.push(makeRule('has_reviewed_gps', 'is', 0));
      rules.push(makeRule('has_gps', 'is', locationStatus === 'exif' ? 1 : 0));
      if (locationStatus !== 'exif') {
        rules.push(makeRule('has_coord_location_keyword', 'is', locationStatus === 'assigned' ? 1 : 0));
      }
    }
    const keyword = params.get('keyword');
    if (keyword) {
      // Legacy keyword links treated punctuation and operator words literally.
      rules.push({ mode: 'all', _qs: true, _qs_text: keyword,
        rules: keyword.trim().split(/\s+/).filter(Boolean).map((value) =>
          ({ field: 'metadata', op: 'contains', value })) });
    }
    return rules;
  }

  /**
   * The filters an address names, or null when it names none. A present but
   * unreadable ``filters`` value (truncated address, bad JSON, no
   * ``root.rules``) throws. Falling through to other parameters or saved
   * filters would widen the page beyond what the link asked for, and Misses
   * would then offer its bulk actions on unrelated photos.
   * @returns {{root: FilterGroup, visual: FilterVisual | null} | null}
   */
  function linkedFilters(/** @type {URLSearchParams} */ params) {
    // ``has`` rather than truthiness: an empty ``?filters=`` still says the
    // caller meant to constrain the page.
    if (!params.has('filters')) {
      const rules = paramRules(params);
      return rules.length ? { root: { mode: 'all', rules }, visual: null } : null;
    }
    let payload;
    try { payload = JSON.parse(params.get('filters') || ''); }
    catch (e) { payload = null; }
    if (!payload || !payload.root || !Array.isArray(payload.root.rules)) {
      throw new Error('Could not read the filters in this link. Open it again from the page it came from.');
    }
    // Rebuild the visual clause from its allowed fields. An unknown strength
    // or an extra key would make the query endpoint refuse the request.
    const visual = payload.visual;
    return {
      root: payload.root,
      visual: visual && typeof visual.prompt === 'string' && visual.prompt
        ? { prompt: visual.prompt, strength: ['broad', 'balanced', 'strict'].includes(visual.strength)
          ? visual.strength : 'balanced' } : null,
    };
  }

  // ---- quick search -----------------------------------------------------

  /** @returns {FilterGroup} */
  function buildQuickSearchGroup(/** @type {string} */ text) {
    const keywordOnly = searchScope === 'keyword';
    const group = /** @type {FilterGroup} */ ({
      mode: 'all', _qs: true, _qs_text: text, _qs_version: SEARCH_VERSION,
      rules: [window.VireoSearch.parse(text, { field: keywordOnly ? 'keyword' : 'metadata' })],
    });
    if (keywordOnly) group._qs_scope = 'keyword';
    return group;
  }

  // Library sidebar choices are independent of the search and filter bar.
  function updateClearButton() {
    const clear = /** @type {HTMLButtonElement} */ ($('.vf-clear'));
    if (!clear) return;
    const invalid = $('.vf-search input')?.getAttribute('aria-invalid') === 'true';
    clear.hidden = !invalid && !hasUserFilters();
    if (!viewScope || clear.hidden) return;
    const search = invalid || state.visual || quickSearchGroup();
    const filters = state.root.rules.some(rule => !rule._qs);
    clear.textContent = !search ? 'Clear filters' : filters ? 'Clear search and filters' : 'Clear search';
    clear.title = 'Keep sidebar choices and selected photos';
  }

  function setSearchError(/** @type {string} */ message) {
    const input = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    const error = /** @type {HTMLElement} */ ($('.vf-search-error'));
    if (input) input.setAttribute('aria-invalid', message ? 'true' : 'false');
    if (error) {
      error.textContent = message ? `${message} Showing the last applied filters.` : '';
      error.hidden = !message;
    }
    updateClearButton();
  }

  function cancelQuickSearchTimer() {
    if (quickSearchTimer !== null) {
      clearTimeout(quickSearchTimer ?? undefined);
      quickSearchTimer = null;
    }
  }

  function clearUnappliedQuickSearchText() {
    localEdits = true;
    const input = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    if (input) input.value = '';
    setSearchError('');
    hideSearchSuggest();
  }

  function applyQuickSearch(/** @type {string} */ text, /** @type {FilterMutationOptions | undefined} */ opts = undefined) {
    localEdits = true;
    cancelQuickSearchTimer();
    const value = String(text || '').trim();
    let group;
    try {
      group = value ? buildQuickSearchGroup(value) : null;
    } catch (error) {
      setSearchError((error instanceof Error ? error.message : String(error)));
      return;
    }
    setSearchError('');
    const current = quickSearchGroup();
    if ((!value && !current) ||
        (value && current && current._qs_text === value && current._qs_version === SEARCH_VERSION &&
         groupScope(current) === searchScope && !state.visual)) return;
    // A cleared quick search widens the result set, so the previously
    // selected/open photo is expected to reappear. Flag it so the page can
    // preserve the anchor for this case without reintroducing preservation
    // for every filter change.
    const cleared = !value && !!quickSearchGroup();
    mutate(() => {
      state.root.rules = state.root.rules.filter((n) => !(isGroup(n) && n._qs));
      if (group) state.root.rules.unshift(group);
      // The visual clause and the quick-search clause are alternatives for
      // the top bar: setting one replaces the other. Without this, a
      // text search would compose with a still-active visual clause
      // (visual ∩ text) instead of replacing it.
      if (value) {
        state.visual = null;
        state.visualInfo = null;
      }
    }, {
      ...(opts || {}),
      reason: cleared ? 'quickSearchCleared' : ((opts && opts.reason) || undefined),
    });
  }

  function applyVisualSearch(/** @type {string} */ text) {
    cancelQuickSearchTimer();
    setSearchError('');
    const value = String(text || '').trim();
    mutate(() => {
      // The visual clause and the quick-search clause are alternatives for
      // the top bar: setting one replaces the other (prototype behavior).
      state.root.rules = state.root.rules.filter((n) => !(isGroup(n) && n._qs));
      state.visual = value
        ? { prompt: value, strength: (state.visual && state.visual.strength) || 'balanced' }
        : null;
      if (!value) state.visualInfo = null;
    }, { reason: !value ? 'filterRemoved' : undefined });
  }

  function clearVisual() {
    if (!state.visual) return;
    mutate(() => { state.visual = null; state.visualInfo = null; }, { reason: 'filterRemoved' });
  }

  function hideSearchSuggest() {
    const drop = /** @type {HTMLElement} */ ($('.vf-search-suggest'));
    if (drop) drop.hidden = true;
  }

  function searchHelp() {
    const scope = searchScope === 'keyword' ? 'Search whole words in keyword names.'
      : 'Search whole words in metadata or any part of a filename.';
    return scope + ' Use tern* for a word prefix, *tern* for any part of a word, or "common tern" for a phrase. Combine terms with AND, OR, NOT and parentheses.';
  }

  function showSearchSuggest() {
    const drop = /** @type {HTMLElement} */ ($('.vf-search-suggest'));
    const input = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    const q = input.value.trim();
    if (!drop) return;
    if (!q) { drop.hidden = true; return; }
    const keywordOnly = searchScope === 'keyword';
    drop.innerHTML = `
      <p class="vf-search-help">${escapeHtml(searchHelp())}</p>
      <button type="button" data-search-kind="text"><span>⌕</span><span>${keywordOnly ? 'Keyword' : 'Text'} matches for “${escapeHtml(q)}”</span><em>Live</em></button>
      <button type="button" data-search-kind="visual" class="vf-suggest-visual"><span>✦</span><span>Visually similar to “${escapeHtml(q)}”</span><em></em></button>`;
    drop.hidden = false;
  }

  function scheduleQuickSearch() {
    showSearchSuggest();
    cancelQuickSearchTimer();
    const value = /** @type {HTMLInputElement} */ ($('.vf-search input')).value.trim();
    // Clearing should feel instantaneous. Non-empty input gets a very short
    // debounce so a normal burst of typing results in one server query while
    // still filtering without Enter or any other confirmation.
    if (!value) {
      if (state.visual) applyVisualSearch('');
      else applyQuickSearch('', { noSnapshot: true });
      return;
    }
    // With a visual clause active the box holds its prompt for editing;
    // live-applying here would silently convert the visual search into a
    // text search mid-edit. While the clause is set, switching modes stays
    // an explicit action (Enter or the suggestion dropdown).
    if (state.visual) return;
    quickSearchTimer = setTimeout(() => {
      quickSearchTimer = null;
      applyQuickSearch(value, { noSnapshot: true });
    }, 150);
  }

  function syncQuickSearchInput(force = false) {
    const input = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    if (!input) return;
    const group = quickSearchGroup();
    // Scope belongs to the restored group even while the input has focus;
    // preserve focused/pending text without leaving its next search in an
    // unrelated stored scope. An explicit toggle remains authoritative.
    if (group && !scopeExplicit) searchScope = groupScope(group);
    if (!force && (quickSearchTimer !== null || document.activeElement === input || input.getAttribute('aria-invalid') === 'true')) return;
    input.value = group ? group._qs_text || '' : (state.visual ? state.visual.prompt : '');
  }

  function renderSearchScope() {
    const btn = /** @type {HTMLElement} */ ($('.vf-search-scope'));
    const input = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    if (!btn || !input) return;
    const keywordOnly = searchScope === 'keyword';
    btn.classList.toggle('active', keywordOnly);
    btn.setAttribute('aria-pressed', keywordOnly ? 'true' : 'false');
    btn.title = keywordOnly
      ? 'Matching keyword names only. Click to search all metadata.'
      : 'Searching all metadata. Click to match keyword names only.';
    input.placeholder = keywordOnly ? 'Search keywords…' : 'Search photos…';
    input.title = searchHelp();
  }

  function toggleSearchScope() {
    // Track the scope choice separately so a pending library restore
    // can still restore saved rules, mute state and the visual clause,
    // while the user's forward-looking scope choice survives. Setting
    // ``localEdits`` here would make ``restorePersisted()`` skip the
    // whole saved filter tree merely because the user picked Keywords.
    scopeExplicit = true;
    searchScope = searchScope === 'keyword' ? 'all' : 'keyword';
    try { window.localStorage.setItem(SEARCH_SCOPE_KEY, searchScope); } catch (e) { /* private mode */ }
    renderSearchScope();
    const input = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    // Re-run the typed search in the new scope. A visual clause keeps its
    // prompt; the toggle only decides what the next text search matches.
    // ``applyQuickSearch`` goes through ``mutate`` and sets ``localEdits``
    // on its own, which protects the applied text from a stale restore.
    if (input.value.trim() && !state.visual) applyQuickSearch(input.value);
    if (document.activeElement === input) showSearchSuggest();
  }

  // ---- rendering --------------------------------------------------------

  function render() {
    if (!state.ready) return;
    syncQuickSearchInput();
    renderSearchScope();
    renderRules();
    renderLight();
  }

  function renderTotal() {
    const videos = getMediaType() === 'videos';
    const total = videos ? state.videoTotal : state.resultTotal;
    const unit = (videos ? 'video' : 'photo') + (total === 1 ? '' : 's');
    const el = /** @type {HTMLElement} */ ($('.vf-total strong'));
    if (el) el.textContent = total == null ? '' : Number(total).toLocaleString();
    const label = $('.vf-total span');
    if (label) label.textContent = total == null ? '' : unit;
    const matchEl = /** @type {HTMLElement} */ ($('.vf-match-count'));
    if (matchEl) matchEl.textContent = total == null ? '' : `${Number(total).toLocaleString()} matching ${unit}`;
  }

  function renderLight() {
    if (!state.ready) return;
    // A page may have reported its total before init resolved (its first
    // fetch races the registry/persistence loads) — paint the stored value.
    renderTotal();
    renderChips();
    renderQuick();
    renderMuteState();
    syncUnsetNotes();
    // The badge counts the filters in force, so a rule with nothing chosen
    // is not in it.
    const count = chipEntries().filter((entry) => !entry.unset).length;
    const badge = /** @type {HTMLButtonElement} */ ($('.vf-filters-btn .vf-count'));
    badge.textContent = String(count);
    badge.hidden = count === 0;
    updateClearButton();
    /** @type {HTMLElement} */ ($('.vf-mute')).hidden = !hasAppliedFilters() && !state.muted;
    const saveBtn = /** @type {HTMLElement} */ ($('.vf-save-collection'));
    if (saveBtn) saveBtn.hidden = state.mediaType === 'videos' || !hasPhotoFilters();
    renderVisualNote();
    renderHandoff();
    requestAnimationFrame(updateChipOverflow);
  }

  const VISUAL_STATUS_MESSAGES = /** @type {Record<string, string>} */ ({
    no_model: 'Install BioCLIP in Settings → Identification to search by description',
    model_no_text_search: 'Install BioCLIP in Settings → Identification to search by description',
    no_embeddings: 'No visual index for these photos',
    encoding_failed: 'Visual search failed',
  });

  function renderVisualNote() {
    const note = /** @type {HTMLElement} */ ($('.vf-visual-note'));
    if (!note) return;
    const info = state.visualInfo;
    if (!state.visual || state.muted || !info) { note.hidden = true; return; }
    if (info.status !== 'ok') {
      note.textContent = `✦ ${VISUAL_STATUS_MESSAGES[info.status || ''] || info.status} — metadata filters shown only`;
      note.classList.add('error');
      note.hidden = false;
      return;
    }
    note.classList.remove('error');
    if (info.indexed != null && info.candidates != null && info.indexed < info.candidates) {
      note.textContent = `✦ Visual index covers ${info.indexed} of ${info.candidates} photos in scope`;
      note.hidden = false;
    } else {
      note.hidden = true;
    }
  }

  function renderMuteState() {
    const btn = /** @type {HTMLElement} */ ($('.vf-mute'));
    btn.textContent = state.muted ? '▶ Resume' : '⏸ Pause';
    btn.classList.toggle('active', state.muted);
    btn.title = 'Temporarily disable filters without losing them (\\)';
    /** @type {HTMLElement} */ ($('.vf-chip-row')).classList.toggle('muted', state.muted);
    /** @type {HTMLElement} */ ($('.vf-shortcuts')).classList.toggle('muted', state.muted);
    const note = /** @type {HTMLElement} */ ($('.vf-paused-note'));
    if (state.muted) {
      const n = state.mediaType === 'videos' ? null : state.wouldMatch;
      note.textContent = n == null
        ? 'Filters paused — showing everything in scope · press \\ to resume'
        : `Filters paused — showing everything in scope · ${n} would match · press \\ to resume`;
      note.hidden = false;
    } else {
      note.hidden = true;
    }
  }

  function renderChips() {
    const list = /** @type {HTMLElement} */ ($('.vf-chips'));
    /** @type {HTMLElement} */ ($('.vf-scope-chip span')).textContent = state.scopeLabel;
    const search = quickSearchGroup();
    list.innerHTML = chipEntries().map((entry, idx) =>
      `<button class="vf-chip${entry.qs && entry.node === search ? ' vf-search-chip' : ''}${entry.visual ? ' visual' : ''}${entry.error ? ' error' : ''}${entry.unset ? ' unset' : ''}" data-chip="${idx}" type="button" title="${entry.unset ? UNSET_RULE_NOTE : 'Edit filters'}">
        <span>${escapeHtml(entry.label)}</span>
        <span class="vf-chip-x" data-chip-x="${idx}" role="button" aria-label="Remove ${escapeHtml(entry.label)}">×</span>
      </button>`).join('');
  }

  // Typing in a comma-separated value list re-renders only the light parts
  // of the bar, so each row's note follows its rule from here.
  function syncUnsetNotes() {
    /** @type {HTMLElement[]} */ ($$('.vf-rule-note')).forEach((note) => {
      note.hidden = !isUnsetRule(getNodeAtPath(note.dataset.path));
    });
  }

  function updateChipOverflow() {
    const viewport = /** @type {HTMLElement} */ ($('.vf-chip-viewport'));
    const overflow = /** @type {HTMLElement} */ ($('.vf-overflow'));
    if (!viewport) return;
    const chips = /** @type {HTMLElement[]} */ ($$('.vf-chips .vf-chip'));
    chips.forEach((c) => { c.style.display = 'inline-flex'; });
    overflow.hidden = true;
    if (!chips.length) return;
    let used = 0;
    let hidden = 0;
    chips.forEach((chip) => {
      const w = chip.getBoundingClientRect().width + 6;
      if (used + w > Math.max(20, viewport.clientWidth - 44)) {
        chip.style.display = 'none';
        hidden += 1;
      } else used += w;
    });
    if (hidden) {
      overflow.textContent = `+${hidden}`;
      overflow.hidden = false;
    }
  }

  // "Missing X" shape: a boolean field set to no. Any boolean field can carry
  // a quick filter, so this is typed off the registry rather than a fixed
  // list of fields.
  // Exactly {field, op, value}. A leaf carrying a qualifier (a pinned
  // ``model``, a ``case`` flag) means something narrower than the button
  // does, and these toggles rebuild a leaf from its field and value alone —
  // claiming it would rewrite it without the qualifier.
  function isPlainLeaf(/** @type {FilterRule | null | undefined} */ node) {
    return !!node && !isGroup(node) &&
      Object.keys(node).every((key) => ['field', 'op', 'value'].includes(key));
  }

  function isMissingTagRule(/** @type {FilterRule} */ node) {
    const form = plainForm(node);
    return !!form && !!state.fields && fieldType(form.field) === 'boolean' && form.op === 'is' && form.value === 0;
  }

  function isMissingTagGroup(/** @type {FilterRule} */ node) {
    return isGroup(node) && node.mode === 'any' && node.rules.length > 0 &&
      node.rules.every(isMissingTagRule);
  }

  function quickMissingNode(/** @type {string[]} */ fields) {
    // Only recognize a clause that narrows the other filters. An arbitrary
    // nested rule or a leaf in an OR/NOT root does not have that meaning.
    if (state.root.mode !== 'all') return null;
    // Match on shape plus overlap rather than exact membership: a persisted
    // expression can still hold a field whose button was since removed from
    // Settings, and the button that remains has to keep controlling that
    // clause. Requiring every member to be configured would render it
    // inactive and its next click would add a duplicate clause beside it.
    const overlaps = (/** @type {FilterRule} */ node) =>
      (isGroup(node) ? node.rules : [node]).some((leaf) => fields.includes(leaf.field || ''));
    const nodes = state.root.rules.filter((node) =>
      (isMissingTagGroup(node) || isMissingTagRule(node)) && overlaps(node));
    return nodes.length === 1 ? nodes[0] : null;
  }

  function quickMissingFields(/** @type {string[]} */ fields) {
    const node = quickMissingNode(fields);
    return node ? (isGroup(node) ? node.rules : [node]).map((rule) => rule.field || '') : [];
  }

  // ``fields`` is the shortcut group's field set: buttons in one group OR
  // together into a single clause ("missing either tag"), while a shortcut
  // that stands alone toggles just its own field.
  function toggleQuickMissing(/** @type {string} */ field, /** @type {string[]} */ fields) {
    if (!fields.includes(field)) return;
    const removing = quickMissingFields(fields).includes(field);
    mutate(() => {
      const node = quickMissingNode(fields);
      // Every member of the matched clause, including any whose button is
      // gone: toggling one field must not silently drop the others.
      const active = new Set(quickMissingFields(fields));
      if (active.has(field)) active.delete(field);
      else active.add(field);
      if (node) removeByReference(state.root, node);
      // Keep existing advanced OR/NOT expressions intact while narrowing
      // their results with the shortcut, just as with the collection scope.
      // Multiple independent missing-tag clauses are an advanced expression,
      // not one OR shortcut. Nest them intact so the new shortcut remains
      // independently recognizable and can be toggled back off.
      const independentMissing = !node && state.root.rules.some((rule) =>
        (isGroup(rule) ? isMissingTagGroup(rule) : isMissingTagRule(rule)) &&
        (isGroup(rule) ? rule.rules : [rule]).some((leaf) => fields.includes(leaf.field || '')));
      if (state.root.mode !== 'all' || independentMissing) nestRoot();
      if (active.size) state.root.rules.unshift({
        mode: 'any',
        rules: Array.from(active, (key) => makeRule(key, 'is', 0)),
      });
    }, { reason: removing ? 'filterRemoved' : undefined });
  }

  // Clauses an enum shortcut can own: every ``is``/``in`` leaf for the field.
  // Neither position nor count is fixed — a popover-written ``not_in`` can
  // sit ahead of them, and a loaded collection can carry more than one — so
  // the button reconciles against all of them. Reading just the first would
  // report it off while one of the others still applies its value.
  // The root clauses a quick enum button reads and edits. A clause with no
  // value does not filter, so it is not one of them: counted, its empty
  // list would report a value another clause applies as off.
  function enumClauseIndexes(/** @type {string} */ field) {
    const out = /** @type {number[]} */ ([]);
    state.root.rules.forEach((node, i) => {
      const form = plainForm(node);
      if (form && !isUnsetRule(node) && form.field === field &&
          (form.op === 'is' || (form.op === 'in' && Array.isArray(form.value)))) out.push(i);
    });
    return out;
  }

  function enumClauseValues(/** @type {FilterRule | null | undefined} */ node) {
    if (!node) return []; return Array.isArray(node.value) ? node.value : node.value != null && typeof node.value !== 'object' ? [node.value] : [];
  }

  function quickEnumValues(/** @type {string} */ field) {
    // OR/NOT leaves belong to the advanced expression, not an active
    // narrowing shortcut. Clicking a shortcut will AND it with that tree.
    if (state.root.mode !== 'all') return [];
    // Owned clauses are ANDed, so a value only filters when every one of
    // them names it — the intersection, not the union. With
    // ``flag in [Picked, Rejected]`` AND ``flag is Picked``, Rejected cannot
    // match anything, and a button reporting it applied would be a lie.
    const clauses = enumClauseIndexes(field)
      .map((i) => enumClauseValues(state.root.rules[i]));
    if (!clauses.length) return [];
    return (clauses[0] || []).filter((value) =>
      clauses.every((values) => values.includes(value)));
  }

  function toggleQuickEnum(/** @type {string} */ field, /** @type {string} */ value) {
    if (!fieldValueAvailable(field, value)) return;
    const removing = quickEnumValues(field).includes(value);
    mutate(() => {
      if (state.root.mode !== 'all') nestRoot();
      // Only a compatible clause is this button's to edit. An ``is not`` /
      // ``not_in`` on the same field is a rule the user built in the
      // popover: the shortcut narrows it with its own clause rather than
      // overwriting it, so an exclusion someone wrote is never deleted.
      const owned = enumClauseIndexes(field);
      // Applied means every owned clause names it (they are ANDed); anything
      // less is a value the expression cannot match, so the click turns it
      // on rather than off.
      const applied = owned.length > 0 &&
        owned.every((i) => enumClauseValues(state.root.rules[i]).includes(value));
      if (applied) {
        // Clear the value from every clause naming it. Leaving one behind
        // would keep filtering on it with the button reading off.
        const kept = /** @type {FilterRule[]} */ ([]);
        state.root.rules.forEach((node, i) => {
          if (!owned.includes(i)) { kept.push(node); return; }
          const values = enumClauseValues(node);
          if (!values.includes(value)) { kept.push(node); return; }
          const next = values.filter((v) => v !== value);
          if (next.length) kept.push(makeRule(field, 'in', next));
        });
        state.root.rules = kept;
        return;
      }
      if (!owned.length) {
        // An unfinished clause on this field takes the value, so the click
        // does not leave it beside a second rule.
        const unset = state.root.rules.findIndex((node) =>
          isPlainLeaf(node) && node.field === field && node.op === 'in' && isUnsetRule(node));
        if (unset >= 0) state.root.rules[unset] = makeRule(field, 'in', [value]);
        else state.root.rules.unshift(makeRule(field, 'in', [value]));
        return;
      }
      // Into every owned clause, not just the first: with two clauses on one
      // field, adding to one leaves the other excluding the value while the
      // button reports it applied.
      owned.forEach((i) => {
        const values = enumClauseValues(state.root.rules[i]);
        // A clause that already names it needs no second copy — partial
        // overlap is exactly when this runs.
        if (values.includes(value)) return;
        state.root.rules[i] = makeRule(field, 'in', values.concat([value]));
      });
    }, { reason: removing ? 'filterRemoved' : undefined });
  }

  // A shortcut that is neither a missing-tag nor an enum value is a saved
  // expression: toggling it adds or removes that exact clause.
  function toggleQuickRules(/** @type {FilterShortcut} */ shortcut) {
    const removing = shortcutActive(shortcut);
    mutate(() => {
      if (state.root.mode === 'all') {
        const matches = state.root.rules.filter((node) => sameClause(node, shortcut.rules));
        if (matches.length) {
          // Every copy, not just the first: an expression can already hold
          // the same clause twice (two identical rules added in the
          // popover), and leaving one behind would light the button straight
          // back up — a toggle that needs a second click to take effect.
          state.root.rules = state.root.rules.filter((node) => !matches.includes(node));
          return;
        }
      } else {
        // Narrow the advanced expression instead of flattening it, exactly
        // as the missing-tag and enum shortcuts do.
        nestRoot();
      }
      state.root.rules.unshift(clone(shortcut.rules));
    }, { reason: removing ? 'filterRemoved' : undefined });
  }

  function toggleShortcut(/** @type {FilterShortcut} */ shortcut) {
    if (shortcut.kind === 'missing') {
      toggleQuickMissing(shortcut.field, missingGroupFields(shortcut));
    } else if (shortcut.kind === 'enum') {
      if (shortcut.value != null) toggleQuickEnum(shortcut.field, shortcut.value);
    } else {
      toggleQuickRules(shortcut);
    }
  }

  function shortcutActive(/** @type {FilterShortcut} */ shortcut) {
    if (shortcut.kind === 'missing') {
      return quickMissingFields(missingGroupFields(shortcut)).includes(shortcut.field);
    }
    if (shortcut.kind === 'enum') {
      return quickEnumValues(shortcut.field).includes(shortcut.value || '');
    }
    return state.root.mode === 'all' &&
      state.root.rules.some((node) => sameClause(node, shortcut.rules));
  }

  // Hide a button the page could never honor: a field this build no longer
  // has, a field this page does not offer (the registry's ``pages``, e.g.
  // review-only prediction fields), or a value the page scope excludes
  // (Misses hides rejected photos, so a "Rejected" shortcut there would only
  // ever return an empty grid).
  function shortcutAvailable(/** @type {FilterShortcut} */ shortcut) {
    const leaves = allLeaves(shortcut.rules);
    if (!leaves.length) return false;
    return leaves.every((leaf) => {
      if (!fieldAvailable(leaf.field)) return false;
      const spec = fieldSpec(leaf.field);
      if (!spec) return false;
      if (!spec.values || !['is', 'in'].includes(leaf.op)) return true;
      const values = Array.isArray(leaf.value) ? leaf.value : [leaf.value];
      return values.every((value) => spec.values?.includes(/** @type {FilterScalar} */ (value)));
    }) && sanitizeExcludedValues(shortcut.rules) !== null;
  }

  // A shortcut that asks for photos without a tag the open view is built
  // from (Highlights and Life List group photos by their species tags).
  function missingTagHidden(/** @type {FilterShortcut} */ shortcut) {
    return allLeaves(shortcut.rules).some((leaf) => state.hiddenMissingFields.includes(leaf.field) &&
      leaf.op === 'is' && [0, false, '0'].includes(/** @type {FilterScalar} */ (leaf.value)));
  }

  // Two presets that together match no photo: yes and no on one field, or
  // ``is`` and ``is not`` on one value.
  function opposes(/** @type {FilterLeaf} */ a, /** @type {FilterLeaf} */ b) {
    if (a === b || a.field !== b.field) return false;
    return a.op === b.op ? fieldType(a.field) === 'boolean' && a.value !== b.value : a.value === b.value;
  }

  function presetActive(/** @type {[string, FilterLeaf]} */ preset) {
    return shortcutActive(presetShortcut(preset[0], preset[1]));
  }

  function togglePreset(/** @type {[string, FilterLeaf]} */ preset) {
    const twin = PRESETS.find((other) => opposes(other[1], preset[1]));
    asOneStep(() => {
      // "With GPS" and "Missing GPS" together match nothing, so choosing one
      // takes the other off first.
      if (twin && !presetActive(preset) && presetActive(twin)) toggleShortcut(presetShortcut(twin[0], twin[1]));
      toggleShortcut(presetShortcut(preset[0], preset[1]));
    });
  }

  // The rating clause the stars and Unrated read and edit. A rating leaf in
  // an OR/NOT root belongs to that expression: the quick filter narrows it.
  function quickRatingIndex() {
    return state.root.mode === 'all'
      ? state.root.rules.findIndex((n) => !isGroup(n) && n.field === 'rating') : -1;
  }

  function quickRatingRule() {
    return state.root.rules[quickRatingIndex()] || null;
  }

  function toggleQuickRating(/** @type {FilterLeaf} */ rule) {
    const current = quickRatingRule();
    const clearing = !!current && sameClause(current, rule);
    mutate(() => {
      if (state.root.mode !== 'all') nestRoot();
      const idx = quickRatingIndex();
      if (clearing) state.root.rules.splice(idx, 1);
      else if (idx >= 0) state.root.rules[idx] = clone(rule);
      else state.root.rules.unshift(clone(rule));
    }, { reason: clearing ? 'filterRemoved' : undefined });
  }

  function renderPresetButtons() {
    /** @type {HTMLElement} */ ($('.vf-preset-groups')).innerHTML = PANEL_PRESETS.map(([heading, presets]) =>
      `<div class="vf-quick-group"><span>${escapeHtml(heading)}</span><div class="vf-quick-pills">${presets.map(([label]) =>
        `<button type="button" data-preset="${escapeHtml(label)}" aria-pressed="false">${escapeHtml(label)}</button>`).join('')}</div></div>`).join('');
  }

  // A configured shortcut toggles its exact clause. The ordinary rating
  // picker replaces the first rating rule, which may be a different one.
  function panelUnrated() {
    if (!$('.vf-quick .vf-shortcuts')) return null;
    const shortcut = presetShortcut('Unrated', UNRATED);
    return shortcut.id ? shortcut : null;
  }

  function renderPresets() {
    const inPanel = !!$('.vf-quick .vf-shortcuts');
    /** @type {HTMLElement[]} */ ($$('.vf-preset-groups [data-preset]')).forEach((btn) => {
      const preset = PRESETS.find(([label]) => label === btn.dataset.preset);
      if (!preset) return;
      const shortcut = presetShortcut(preset[0], preset[1]);
      const active = presetActive(preset);
      const label = inPanel ? localLabel(shortcut.label) : preset[0];
      if (btn.textContent !== label) btn.textContent = label;
      // As with the quick-filter buttons, a preset in force stays visible
      // so the filter keeps the control that turns it off.
      btn.hidden = !shortcutAvailable(shortcut) || (missingTagHidden(shortcut) && !active);
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
    /** @type {HTMLElement[]} */ ($$('.vf-preset-groups .vf-quick-group')).forEach((group) => {
      group.hidden = !group.querySelector('[data-preset]:not([hidden])');
    });
    const unrated = /** @type {HTMLElement} */ ($('.vf-unrated'));
    const shortcut = panelUnrated();
    const label = shortcut?.label ?? 'Unrated';
    if (unrated.textContent !== label) unrated.textContent = label;
    const active = shortcut ? shortcutActive(shortcut) : presetFor(quickRatingRule())?.[1] === UNRATED;
    unrated.classList.toggle('active', active);
    unrated.setAttribute('aria-pressed', String(active));
  }

  function renderShortcutHint() {
    const hint = /** @type {HTMLElement} */ ($('.vf-missing-hint'));
    // Buttons in one group OR together; say so whenever more than one of
    // them is on, so a widening result set is never a surprise.
    const groups = new Map();
    state.shortcuts.forEach((shortcut) => {
      if (shortcut.kind !== 'missing' || !shortcutActive(shortcut)) return;
      const key = shortcutGroupKey(shortcut);
      groups.set(key, (groups.get(key) || []).concat(shortcut.label));
    });
    const widest = Array.from(groups.values()).sort((a, b) => b.length - a.length)[0];
    if (!widest || widest.length < 2) { hint.hidden = true; return; }
    hint.textContent = widest.length === 2
      ? `Either ${widest[0]} or ${widest[1]}`
      : `Any of: ${widest.join(', ')}`;
    hint.hidden = false;
  }

  // Browse keeps its customizable toolbar. In task-specific tools, keep
  // the same controls inside Filters with the other presets. Moving the
  // row preserves its listeners, grouped shortcuts and Settings order.
  function placeShortcuts(/** @type {string} */ tool) {
    const row = $('.vf-shortcuts');
    if (!row || !rootEl) return;
    const browse = tool === 'browse';
    if (browse === (row.parentElement === rootEl)) return;
    if (browse) $('.vf-secondary')?.before(row);
    else $('.vf-quick-grid')?.before(row);
  }

  function renderQuick() {
    // Markup starts disabled; only enable once handlers and restored state
    // are ready, so early clicks cannot be lost or overwritten by init.
    /** @type {HTMLButtonElement[]} */ ($$('.vf-shortcuts button')).forEach((btn) => { btn.disabled = !state.ready; });
    /** @type {HTMLElement[]} */ ($$('.vf-shortcuts [data-shortcut]')).forEach((btn) => {
      const shortcut = shortcutById(btn.dataset.shortcut);
      if (!shortcut) { btn.hidden = true; return; }
      const active = shortcutActive(shortcut);
      btn.hidden = !shortcutAvailable(shortcut) || (missingTagHidden(shortcut) && !active) ||
        (!!btn.closest('.vf-quick') && !!presetFor(shortcut.rules));
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
    renderShortcutHint();
    // A matching preset uses the configured shortcut, including its group.
    // Offer it once in the panel. Additional custom rules keep their buttons.
    const row = /** @type {HTMLElement} */ ($('.vf-shortcuts'));
    row.hidden = !row.querySelector('button:not([hidden]),.vf-missing-hint:not([hidden])');
    const media = /** @type {HTMLSelectElement | null} */ ($('#browseMediaType'));
    if (media) media.value = state.mediaType;
    const rating = plainForm(quickRatingRule()) || quickRatingRule();
    const opSel = /** @type {HTMLSelectElement} */ ($('.vf-quick-rating select'));
    // "Unrated" is its own button, so it leaves the stars' comparison alone.
    if (rating && ['>=', 'is', '<='].includes(rating.op || '') && Number(rating.value) > 0) opSel.value = rating.op || '';
    /** @type {HTMLButtonElement[]} */ ($$('.vf-quick-rating .vf-star')).forEach((btn) => {
      btn.classList.toggle('active', Boolean(rating && Number(rating.value) >= Number(btn.dataset.rating)));
    });
    const colors = quickEnumValues('color_label');
    /** @type {HTMLButtonElement[]} */ ($$('.vf-quick-colors button')).forEach((btn) => btn.classList.toggle('active', colors.includes(btn.dataset.color || '')));
    renderPresets();
  }

  function renderRules() {
    const tree = /** @type {HTMLElement} */ ($('.vf-rule-tree'));
    /** @type {HTMLInputElement} */ ($('.vf-advanced input')).checked = state.advanced;
    /** @type {HTMLElement} */ ($('.vf-add-group')).hidden = !state.advanced;
    const active = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    const restore = active && tree.contains(active) && active.dataset && active.dataset.path != null
      ? {
          action: active.dataset.action,
          path: active.dataset.path,
          value: active.dataset.value,
          folder: active.dataset.folder,
          start: active instanceof HTMLInputElement ? active.selectionStart : null,
          end: active instanceof HTMLInputElement ? active.selectionEnd : null,
          suggest: Boolean(active.dataset.suggest),
        }
      : null;
    const visualRow = state.visual ? `<div class="vf-rule-row vf-visual-row">
      <span class="vf-visual-label">✦ Visually similar to “${escapeHtml(state.visual.prompt)}”</span>
      <div class="vf-segmented vf-visual-strength">
        ${['broad', 'balanced', 'strict'].map((s) =>
          `<button type="button" data-action="visual-strength" data-strength="${s}" class="${state.visual?.strength === s ? 'active' : ''}">${s}</button>`).join('')}
      </div>
      <button class="vf-remove" data-action="visual-remove" type="button" aria-label="Remove visual search">×</button>
    </div>` : '';
    tree.innerHTML = visualRow + (state.root.rules.length
      ? state.root.rules.map((node, i) => renderNode(node, String(i), 0)).join('')
      : (visualRow ? '' : '<div class="vf-empty-rules">No rules yet. Use a quick filter or add any metadata field.</div>'));
    loadExtensionPickers();
    loadValuePickers();
    if (restore) {
      const controls = Array.from(/** @type {NodeListOf<HTMLElement>} */ (tree.querySelectorAll('[data-action][data-path]')));
      let el = controls.find((candidate) =>
        candidate.dataset.action === restore.action && candidate.dataset.path === restore.path &&
        candidate.dataset.value === restore.value && candidate.dataset.folder === restore.folder) || (['extension-remove', 'extension-pick'].includes(restore.action || '') &&
          controls.find((candidate) => candidate.dataset.action === 'extension-pick' &&
            candidate.dataset.path === restore.path &&
            (candidate.dataset.value || '').toLowerCase() === (restore.value || '').toLowerCase()));
      if (!el && ['extension-remove', 'extension-pick'].includes(restore.action || '')) {
        const picker = /** @type {HTMLElement[]} */ ($$('.vf-extension-picker')).find((candidate) => candidate.dataset.path === restore.path);
        if (picker) el = extensionFocusTarget(picker);
      }
      if (!el && ['choice-pick', 'choice-remove', 'choice-folder-toggle'].includes(restore.action || '')) {
        el = controls.find((candidate) => candidate.dataset.path === restore.path &&
          candidate.dataset.action === 'choice-search');
      }
      if (el) {
        el.focus({ preventScroll: true });
        if (restore.start != null && el instanceof HTMLInputElement) {
          try { el.setSelectionRange(restore.start, restore.end); } catch (e) { /* selects */ }
        }
        if (restore.suggest && el instanceof HTMLInputElement) showValueSuggest(el);
      }
    }
  }

  /** @returns {string} */
  function renderNode(/** @type {FilterRule} */ node, /** @type {string} */ path, /** @type {number} */ depth) {
    if (isGroup(node)) {
      if (node._qs) {
        return `<div class="vf-rule-row vf-qs-row">
          <span class="vf-qs-label">${quickSearchLabel(node)}: ${escapeHtml(node._qs_text)}</span>
          <button class="vf-remove" data-action="remove" data-path="${path}" type="button" aria-label="Remove search">×</button>
        </div>`;
      }
      return `<div class="vf-group" data-depth="${depth}">
        <div class="vf-group-mode"><span>Match</span>
          <select data-action="mode" data-path="${path}" aria-label="Group logic">
            <option value="all" ${node.mode === 'all' ? 'selected' : ''}>all</option>
            <option value="any" ${node.mode === 'any' ? 'selected' : ''}>any</option>
            <option value="none" ${node.mode === 'none' ? 'selected' : ''}>none</option>
          </select><span>in this group</span>
          <button class="vf-remove" data-action="remove" data-path="${path}" type="button" aria-label="Remove group">×</button>
        </div>
        <div class="vf-group-children">${node.rules.map((c, i) => renderNode(c, `${path}.${i}`, depth + 1)).join('')}</div>
        <div class="vf-group-actions">
          <button class="vf-text-btn" data-action="add-child" data-path="${path}" type="button">＋ Rule</button>
          <button class="vf-text-btn" data-action="add-subgroup" data-path="${path}" type="button">＋ Group</button>
        </div>
      </div>`;
    }
    if (node.field === 'keyword_identity' || node.field === 'photo_ids') {
      // Chart links select a confirmed identity, which cannot be edited as
      // free text. Keep its readable label and allow removing the constraint.
      return `<div class="vf-rule-row vf-identity-row">
        <span>${escapeHtml(ruleLabel(node))}</span>
        <button class="vf-remove" data-action="remove" data-path="${path}" type="button" aria-label="Remove rule">×</button>
      </div>`;
    }
    const spec = fieldSpec(node.field) || { label: node.field, type: 'text', ops: ['is'] };
    const fieldOptions = state.fieldOrder.filter((key) =>
      (fieldAvailable(key) && !state.fields?.[key]?.picker_hidden) || key === node.field).map((key) =>
      `<option value="${key}" ${key === node.field ? 'selected' : ''}>${escapeHtml(state.fields?.[key]?.label || key)}</option>`).join('');
    // The row shows the operator of the same reading its value control shows.
    // An operator the field's list does not offer is listed as stored, so the
    // row never shows a different operator in its place.
    const shownOp = shownForm(node).op;
    const opOptions = spec.ops.concat(spec.ops.includes(shownOp) ? [] : [shownOp]).map((op) =>
      `<option value="${escapeHtml(op)}" ${op === shownOp ? 'selected' : ''}>${escapeHtml(OP_LABELS[op] || op)}</option>`).join('');
    return `<div class="vf-rule-row">
      <select data-action="field" data-path="${path}" aria-label="Filter field">${fieldOptions}</select>
      <select data-action="op" data-path="${path}" aria-label="Filter operator">${opOptions}</select>
      ${renderValueInput(node, spec, path)}
      <button class="vf-remove" data-action="remove" data-path="${path}" type="button" aria-label="Remove rule">×</button>
      ${spec.case_toggle ? `<div class="vf-rule-opts"><label><input data-action="case" data-path="${path}" type="checkbox" ${node.case ? 'checked' : ''}> Match case</label></div>` : ''}
      <div class="vf-rule-note" data-path="${path}" ${isUnsetRule(node) ? '' : 'hidden'}>${UNSET_RULE_NOTE}</div>
    </div>`;
  }

  function extensionValues(/** @type {FilterRule} */ node) {
    return (Array.isArray(node.value) ? node.value : [node.value]).filter((v) => v != null && v !== '').map(String);
  }

  function extensionLabel(/** @type {string} */ value) {
    return String(value).replace(/^\./, '').toUpperCase();
  }

  function extensionFocusTarget(/** @type {HTMLElement} */ picker) {
    return /** @type {HTMLElement} */ (picker.querySelector('[data-action="extension-pick"]')) ||
      /** @type {HTMLElement} */ (picker.querySelector('[data-action="extension-retry"]')) || picker;
  }

  function renderExtensionPicker(/** @type {FilterLeaf} */ node, /** @type {string} */ path) {
    const selected = extensionValues(node);
    const multiple = node.op === 'in' || node.op === 'not_in';
    // Preserve saved values, including formats no longer in the library.
    const values = new Map(selected.map((v) => [String(v).toLowerCase(), v]));
    (extensionOptions || []).forEach((v) => {
      if (!values.has(v.toLowerCase())) values.set(v.toLowerCase(), v);
    });
    const selectedKeys = new Set(selected.map((v) => String(v).toLowerCase()));
    return `<div class="vf-extension-picker" data-path="${path}" tabindex="-1">
      ${multiple && selected.length ? `<div class="vf-enum-multi">${selected.map((v) =>
        `<button type="button" class="vf-enum-pill active" data-action="extension-remove" data-path="${path}" data-value="${escapeHtml(v)}" aria-label="Remove ${escapeHtml(extensionLabel(v))}">${escapeHtml(extensionLabel(v))} ×</button>`).join('')}</div>` : ''}
      <div class="vf-extension-options" role="group" aria-label="File extensions">
        ${Array.from(values.values()).sort((a, b) => String(a).localeCompare(String(b))).map((v) =>
          `<label><input type="${multiple ? 'checkbox' : 'radio'}" name="extension-${path}" data-action="extension-pick" data-path="${path}" data-value="${escapeHtml(v)}" ${selectedKeys.has(String(v).toLowerCase()) ? 'checked' : ''}><span>${escapeHtml(extensionLabel(v))}</span></label>`).join('')}
      </div>
      <div class="vf-extension-status" role="status" tabindex="-1">${extensionOptions === null ? 'Loading formats…' : !values.size ? 'No file formats in this library.' : multiple ? 'Select one or more formats' : 'Select a format'}</div>
    </div>`;
  }

  function loadExtensionPickers() {
    const pickers = /** @type {HTMLElement[]} */ ($$('.vf-extension-picker'));
    if (!pickers.length || extensionOptions !== null) return;
    // One request per popover session, independent of the active rules so
    // selecting one format cannot hide the other choices. No facet counts.
    if (!extensionRequest) extensionRequest = /** @type {Promise<string[]>} */ (fetchJson('/api/photos/extensions'));
    const request = extensionRequest;
    request.then((data) => {
      if (extensionRequest !== request) return;
      extensionOptions = (Array.isArray(data) ? data : []).map((value) => String(value)).filter(Boolean);
      pickers.forEach((picker) => {
        if (!document.contains(picker)) return;
        const node = getNodeAtPath(picker.dataset.path); if (!node || isGroup(node)) return;
        if (!node || node.field !== 'extension') return;
        const active = document.activeElement instanceof HTMLElement && picker.contains(document.activeElement) ? document.activeElement : null;
        const path = picker.dataset.path || '';
        picker.outerHTML = renderExtensionPicker(node, path);
        if (active) {
          const replacement = /** @type {HTMLElement[]} */ ($$('.vf-extension-picker [data-action]')).find((el) =>
            el.dataset.path === path && el.dataset.action === active.dataset.action &&
            el.dataset.value === active.dataset.value);
          const updatedPicker = /** @type {HTMLElement[]} */ ($$('.vf-extension-picker')).find((el) => el.dataset.path === path);
          if (updatedPicker) (replacement || extensionFocusTarget(updatedPicker)).focus({ preventScroll: true });
        }
      });
    }).catch(() => {
      if (extensionRequest !== request) return;
      pickers.forEach((picker) => {
        if (!document.contains(picker)) return;
        const hadFocus = picker.contains(document.activeElement);
        const status = /** @type {HTMLElement} */ (picker.querySelector('.vf-extension-status'));
        status.innerHTML = 'Could not load formats. <button type="button" data-action="extension-retry">Retry</button>';
        if (hadFocus) /** @type {HTMLButtonElement} */ (status.querySelector('button')).focus({ preventScroll: true });
      });
    });
  }

  // Picker searches select stored values; typing here never changes a rule.
  // Per-node state keeps searches and expanded folders across value edits.
  let valuePickerStates = new WeakMap(/** @type {[FilterLeaf, FilterPicker][]} */ ([]));

  function valuePickerState(/** @type {FilterLeaf} */ node) {
    let picker = valuePickerStates.get(node);
    if (!picker || picker.field !== node.field) {
      picker = { field: node.field, query: '', open: false, values: null, scopedPaths: null, scopeKey: null, error: false, request: 0, pending: false, collapsed: new Set() };
      valuePickerStates.set(node, picker);
    }
    return picker;
  }

  // Stringified representation of everything the picker's value request
  // depends on, which ``loadValuePickers`` compares to detect that an
  // already-fetched list is stale after a sibling rule change. The query is
  // only part of the key for non-folder
  // pickers: the folder picker fetches a single tree and filters it
  // client-side, so typing in its search box must not invalidate the
  // cache.
  function pickerScopeKey(/** @type {FilterLeaf} */ node, /** @type {FilterPicker} */ picker) {
    const context = state.getContextRules ? state.getContextRules() : [];
    const scopedRules = composeScopeRules(context, rulesWithout(node));
    const scope = state.getScope ? state.getScope() : null;
    const visual = (state.visual && !state.muted) ? state.visual : null;
    const video = node.field === 'species' ? state.videoSpecies?.(scopedRules, picker.query.trim()) : undefined;
    const parts = { f: node.field, rules: scopedRules, scope, view: viewScope?.(scopedRules, visual), visual, video, q: /** @type {string | undefined} */ (undefined) };
    if (node.field !== 'folder') parts.q = picker.query.trim();
    return JSON.stringify(parts);
  }

  function usesValuePicker(/** @type {FilterLeaf} */ node) {
    const spec = fieldSpec(node.field);
    return spec && spec.picker && ['is', 'is not', 'in', 'not_in', 'under', 'not_under'].includes(node.op);
  }

  function pickerValueKey(/** @type {FilterLeaf} */ node, /** @type {string} */ value) {
    return ['camera_make', 'camera_model', 'lens'].includes(node.field)
      ? String(value).toLowerCase() : String(value);
  }

  function pickerChoice(/** @type {FilterLeaf} */ node, /** @type {string} */ path, /** @type {string} */ value, /** @type {string | undefined} */ label = undefined, detail = '') {
    const multiple = node.op === 'in' || node.op === 'not_in';
    const selected = extensionValues(node).some((v) => pickerValueKey(node, v) === pickerValueKey(node, value));
    return `<label class="vf-choice" title="${escapeHtml(detail ? `${label} (${detail})` : value)}"><input type="${multiple ? 'checkbox' : 'radio'}" name="choice-${path}" data-action="choice-pick" data-path="${path}" data-value="${escapeHtml(value)}" ${selected ? 'checked' : ''}><span>${escapeHtml(label || value)}${detail ? ` <small>${escapeHtml(detail)}</small>` : ''}</span></label>`;
  }

  /** @returns {string} */
  function renderFolderChoices(/** @type {FilterLeaf} */ node, /** @type {string} */ path, /** @type {FilterPicker} */ picker) {
    const folders = /** @type {FilterFolder[]} */ (picker.values || []);
    // ``scopedPaths`` is the subset of library folder paths that have at
    // least one photo matching the current sibling rules, visual clause
    // and page scope (folder/collection) — subtree-aggregated server-side.
    // Null means scope is inactive and every folder is reachable. Hiding
    // out-of-scope folders stops a folder-scoped Browse view from offering
    // picks that would silently empty the grid.
    const scopedPaths = picker.scopedPaths;
    // A folder the user has already picked must stay visible in the tree
    // even when the current scope would otherwise hide it, so they can
    // uncheck it in place instead of hunting for a pill at the top.
    const selectedPaths = new Set(extensionValues(node));
    const byId = new Map(/** @type {[number | null, FilterFolder][]} */ (folders.map((f) => [f.id, f])));
    const children = new Map(/** @type {[number | null, FilterFolder[]][]} */ ([]));
    const visible = new Set();
    const q = picker.query.trim();
    folders.forEach((f) => {
      const parent = byId.has(f.parent_id) ? f.parent_id : null;
      if (!children.has(parent)) children.set(parent, []);
      children.get(parent)?.push(f);
    });
    folders.forEach((f) => {
      const inScope = !scopedPaths || scopedPaths.has(f.path);
      if (!inScope && !selectedPaths.has(f.path)) return;
      if (!q || window.VireoTextSearch.matchesFields(f.path, q)) {
        let current = /** @type {FilterFolder | undefined} */ (f);
        while (current && !visible.has(current.id)) {
          visible.add(current.id);
          current = byId.get(current.parent_id);
        }
      }
    });
    /** @type {(parent: number | null) => string} */
    const renderBranch = (parent) => (children.get(parent) || [])
      .filter((f) => visible.has(f.id)).sort((a, b) => a.path.localeCompare(b.path)).map((f) => {
        const hasChildren = (children.get(f.id) || []).some((child) => visible.has(child.id));
        const expanded = Boolean(q) || !picker.collapsed.has(f.id);
        return `<li><div class="vf-folder-choice">${hasChildren
          ? `<button type="button" class="vf-folder-toggle" data-action="choice-folder-toggle" data-path="${path}" data-folder="${f.id}" aria-label="${expanded ? 'Collapse' : 'Expand'} ${escapeHtml(f.name || f.path)}" aria-expanded="${expanded}">${expanded ? '▾' : '▸'}</button>`
          : '<span class="vf-folder-spacer"></span>'}
          ${pickerChoice(node, path, f.path, parent === null ? f.path : f.name || f.path)}</div>
          ${hasChildren && expanded ? `<ul>${renderBranch(f.id)}</ul>` : ''}</li>`;
      }).join('');
    // Keep a saved folder available even after it leaves the library.
    const saved = extensionValues(node).filter((v) => !folders.some((f) => f.path === v));
    return saved.map((v) => pickerChoice(node, path, v)).join('') + `<ul class="vf-folder-choices">${renderBranch(null)}</ul>`;
  }

  function renderPickerChoices(/** @type {FilterLeaf} */ node, /** @type {string} */ path, /** @type {FilterPicker} */ picker) {
    if (node.field === 'folder') return renderFolderChoices(node, path, picker);
    const facets = /** @type {FilterFacet[]} */ (picker.values || []);
    const values = new Map(extensionValues(node).map((v) => [pickerValueKey(node, v), v]));
    facets.forEach((entry) => {
      const key = pickerValueKey(node, entry.value);
      if (entry.value != null && entry.value !== '' && !values.has(key)) values.set(key, entry.value);
    });
    const named = new Map(facets.filter((entry) => entry.label).map((entry) => [entry.value, entry]));
    return Array.from(values.values()).map((v) =>
      pickerChoice(node, path, v, named.get(v)?.label || node.value_labels?.[v], named.get(v)?.detail)).join('');
  }

  // A value stored as an identity keeps its name in the rule, so chips and
  // saved views can show it without asking the server.
  function rememberValueLabel(/** @type {FilterLeaf} */ node, /** @type {string} */ value) {
    const entry = (/** @type {FilterFacet[]} */ (valuePickerState(node).values || [])).find((v) => v.value === value);
    const labels = {...node.value_labels, ...(entry?.label ? {[value]: entry.label} : {})};
    const kept = Object.entries(labels).filter(([key]) => extensionValues(node).includes(key));
    if (kept.length) node.value_labels = Object.fromEntries(kept);
    else delete node.value_labels;
  }

  function pickerStatus(/** @type {FilterLeaf} */ node, /** @type {FilterPicker} */ picker) {
    if (picker.pending || picker.values === null && !picker.error) return 'Loading choices…';
    if (picker.error) return 'Could not load choices.';
    if (!picker.values?.length) return picker.query ? 'No matching choices.' : 'No choices in this library.';
    if (node.field === 'folder') {
      const q = picker.query.trim();
      const scoped = picker.scopedPaths;
      const inScope = scoped
        ? (/** @type {FilterFolder[]} */ (picker.values)).filter((f) => scoped.has(f.path))
        : /** @type {FilterFolder[]} */ (picker.values);
      if (!inScope.length) return 'No folders in the current scope.';
      if (q && !inScope.some((f) => window.VireoTextSearch.matchesFields(f.path, q))) return 'No matching folders.';
      return 'Includes the selected folder and its subfolders.';
    }
    if (node.field === 'taxon' && picker.values.length < 50) return 'Includes everything in the group.' +
      (node.op === 'not_in' ? ' Photos without an identification stay in.' : '');
    return picker.values.length >= 50 ? 'Showing up to 50 choices. Search to narrow the list.' : '';
  }

  function renderValuePicker(/** @type {FilterLeaf} */ node, /** @type {FilterField} */ spec, /** @type {string} */ path) {
    const picker = valuePickerState(node);
    const selected = extensionValues(node);
    return `<div class="vf-value-picker" data-path="${path}">
      <div class="vf-enum-multi">${selected.map((v) => {
        const name = escapeHtml(node.value_labels?.[v] || v);
        return `<button type="button" class="vf-enum-pill active" data-action="choice-remove" data-path="${path}" data-value="${escapeHtml(v)}" aria-label="Remove ${name}">${name} ×</button>`;
      }).join('')}</div>
      <details ${picker.open ? 'open' : ''}><summary data-action="choice-open" data-path="${path}">Choose ${escapeHtml(spec.label.toLowerCase())}…</summary>
        <input type="search" data-action="choice-search" data-path="${path}" value="${escapeHtml(picker.query)}" placeholder="Search choices…" aria-label="Search ${escapeHtml(spec.label.toLowerCase())} choices" autocomplete="off">
        <div class="vf-choice-options" role="group" aria-label="${escapeHtml(spec.label)} choices">${renderPickerChoices(node, path, picker)}</div>
        <div class="vf-choice-status" role="status">${escapeHtml(pickerStatus(node, picker))}</div>
        <button type="button" data-action="choice-retry" data-path="${path}" ${picker.error ? '' : 'hidden'}>Retry</button>
      </details>
    </div>`;
  }

  function refreshPickerOptions(/** @type {FilterLeaf} */ node, /** @type {FilterPicker} */ picker) {
    /** @type {HTMLElement[]} */ ($$('.vf-value-picker')).forEach((wrap) => {
      if (getNodeAtPath(wrap.dataset.path) !== node || !usesValuePicker(node)) return;
      const options = /** @type {HTMLElement} */ (wrap.querySelector('.vf-choice-options'));
      const active = document.activeElement instanceof HTMLElement && options.contains(document.activeElement) ? document.activeElement : null;
      options.innerHTML = renderPickerChoices(node, wrap.dataset.path || '', picker);
      if (active) {
        const replacement = Array.from(/** @type {NodeListOf<HTMLElement>} */ (options.querySelectorAll('[data-action]'))).find((el) =>
          el.dataset.action === active.dataset.action && el.dataset.value === active.dataset.value &&
          el.dataset.folder === active.dataset.folder);
        (replacement || /** @type {HTMLElement} */ (wrap.querySelector('[data-action="choice-search"]'))).focus({ preventScroll: true });
      }
      /** @type {HTMLElement} */ (wrap.querySelector('.vf-choice-status')).textContent = pickerStatus(node, picker);
      /** @type {HTMLElement} */ (wrap.querySelector('[data-action="choice-retry"]')).hidden = !picker.error;
    });
  }

  // Matches the server's non-folder clamp in ``/api/filters/values``. Past
  // this many matching photo species, a species missing from the photo list
  // is still merged as if it had no photos.
  const MIXED_PHOTO_FACET_LIMIT = 500;

  /** @param {URLSearchParams} params @param {FilterGroup} rules @returns {Promise<{values: FilterFacet[]}>} */
  function photoFacets(params, rules) {
    if (!viewScope) return /** @type {Promise<{values: FilterFacet[]}>} */ (fetchJson(`/api/filters/values?${params}`));
    const facet = {field:params.get('field'), q:params.get('q'), limit:Number(params.get('limit'))};
    return /** @type {Promise<{values: FilterFacet[]}>} */ (fetchJson('/api/library/resolve', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify({...viewScope(rules, state.muted ? null : state.visual), facet}),
    }));
  }

  // Browse has the clip library in memory. Other pages use photo facets alone.
  async function requestFacets(/** @type {URLSearchParams} */ params, /** @type {FilterGroup} */ rules) {
    const video = params.get('field') === 'species' ? state.videoSpecies?.(rules, params.get('q') || '') : undefined;
    const limit = Number(params.get('limit'));
    if (video?.only) return {media: 'videos', values: video.values.slice(0, limit)};
    // Merging needs each candidate's full photo count, not only the photo
    // top ``limit``: a species just outside it can climb into the combined
    // ranking on its clip count. Ask for the server's 500-value cap and
    // apply the caller's limit after merging.
    const photoParams = new URLSearchParams(params);
    if (video?.values.length) photoParams.set('limit', String(Math.max(limit, MIXED_PHOTO_FACET_LIMIT)));
    const {values} = await photoFacets(photoParams, rules);
    if (!video?.values.length) return {media: 'photos', values};
    const combined = new Map(values.map(entry => [entry.value.toLowerCase(), entry]));
    for (const entry of video.values) {
      const key = entry.value.toLowerCase();
      const photo = combined.get(key);
      if (photo) photo.count += entry.count;
      else combined.set(key, entry);
    }
    const ranked = [...combined.values()].sort((a, b) => b.count - a.count || a.value.localeCompare(b.value));
    return {media: 'photos and videos', values: ranked.slice(0, limit)};
  }

  function requestPickerValues(/** @type {FilterLeaf} */ node, /** @type {FilterPicker} */ picker) {
    const seq = ++picker.request;
    picker.pending = true;
    picker.error = false;
    refreshPickerOptions(node, picker);
    // Snapshot the scope key at request time so a sibling change
    // mid-request still forces a refetch on the next render.
    const scopeKey = pickerScopeKey(node, picker);
    const context = state.getContextRules ? state.getContextRules() : [];
    const scopedRules = composeScopeRules(context, rulesWithout(node));
    const scope = state.getScope ? state.getScope() : null;
    const hasVisual = state.visual && !state.muted;
    const scopeActive = (scopedRules.rules || []).length > 0
      || (scope && (scope.folder_id != null || scope.collection_id != null))
      || hasVisual;
    const scopeParams = () => {
      const params = new URLSearchParams({ field: node.field, limit: '50', q: picker.query.trim() });
      params.set('rules', JSON.stringify(scopedRules));
      if (hasVisual) params.set('visual', JSON.stringify(state.visual));
      if (scope) {
        if (scope.folder_id != null) params.set('folder_id', String(scope.folder_id));
        if (scope.collection_id != null) params.set('collection_id', String(scope.collection_id));
      }
      return params;
    };
    const finish = (/** @type {FilterPickerEntry[]} */ values, /** @type {Set<string> | null} */ scopedPaths) => {
      if (picker.request !== seq || valuePickerStates.get(node) !== picker) return;
      picker.values = values;
      picker.scopedPaths = scopedPaths;
      picker.scopeKey = scopeKey;
      picker.pending = false;
      refreshPickerOptions(node, picker);
      // A sibling rule, visual clause or page-scope change while this
      // request was in flight triggered a render whose ``loadValuePickers``
      // skipped it (``picker.pending`` was true). No later render fires
      // ``loadValuePickers`` on its own, so the pending request's
      // completion is where that re-check has to happen or the picker
      // stays scoped to the previous result set indefinitely. Re-run only
      // while the picker is still open
      // — a reopen will fire ``loadValuePickers`` on its own and refetch
      // against the fresh scope.
      if (picker.open && pickerScopeKey(node, picker) !== picker.scopeKey) {
        requestPickerValues(node, picker);
      }
    };
    const fail = () => {
      if (picker.request !== seq || valuePickerStates.get(node) !== picker) return;
      picker.pending = false;
      picker.error = true;
      refreshPickerOptions(node, picker);
    };
    if (node.field === 'folder') {
      // Folders need two reads: ``/api/folders`` for the id/parent_id
      // hierarchy the tree renders from, and the scoped folder facet
      // from ``/api/filters/values`` so the picker only lists folders
      // whose subtree has photos matching the current sibling rules,
      // visual clause and page scope. The
      // facet aggregates counts over each folder's subtree, so a scoped
      // path's ancestors are already in the response — no manual
      // ancestor hoisting needed. If the facet fails but the tree
      // succeeds, fall back to the unscoped tree.
      const foldersPromise = /** @type {Promise<FilterFolder[]>} */ (fetchJson('/api/folders'));
      // The folder facet uses a bump limit server-side so the tree is
      // not silently truncated past the typeahead's 50-cap when the
      // library has many scoped folders.
      let scopedPromise = /** @type {Promise<{values: FilterFacet[]} | null>} */ (Promise.resolve(null));
      if (scopeActive || viewScope) {
        const params = scopeParams();
        params.set('limit', '10000');
        params.delete('q');  // folder search is client-side
        scopedPromise = photoFacets(params, scopedRules).catch(() => null);
      }
      Promise.all([foldersPromise, scopedPromise]).then(([folders, scoped]) => {
        const paths = scoped && scoped.values
          ? new Set(scoped.values.map((v) => v.value))
          : null;
        finish(folders, paths);
      }).catch(fail);
      return;
    }
    // Mirror the typeahead's scope (other rules, visual, page scope) so a
    // folder- or collection-scoped Browse view lists values present in
    // the current grid. Without these the global 50-value cap can omit
    // values that are actually in scope.
    requestFacets(scopeParams(), scopedRules).then((data) => {
      finish(data.values, null);
    }).catch(fail);
  }

  function loadValuePickers() {
    /** @type {HTMLElement[]} */ ($$('.vf-value-picker')).forEach((wrap) => {
      const node = getNodeAtPath(wrap.dataset.path); if (!node || isGroup(node)) return;
      const picker = valuePickerState(node);
      if (!picker.open || picker.pending || picker.error) return;
      // Refetch when either the picker has never loaded or when a
      // sibling rule, visual clause or page-scope change has made the
      // cached values stale. Without this
      // the picker continues to show the previous scope's choices —
      // and with more than 50 values can omit newly valid ones — until
      // the user retypes the query or reopens the whole popover.
      const scopeKey = pickerScopeKey(node, picker);
      if (picker.values === null || picker.scopeKey !== scopeKey) {
        requestPickerValues(node, picker);
      }
    });
  }

  function renderValueInput(/** @type {FilterLeaf} */ node, /** @type {FilterField} */ spec, /** @type {string} */ path) {
    if (usesValuePicker(node)) return renderValuePicker(node, spec, path);
    if (['burst_id', 'duplicate_group'].includes(node.field)) {
      return `<span class="vf-group-reference" title="${escapeHtml(node.value)}">${escapeHtml(node.value_label || 'Saved group')}<small>Choose groups from a stack’s context menu.</small></span>`;
    }
    if (node.field === 'extension') return renderExtensionPicker(node, path);
    if ((node.op === 'in' || node.op === 'not_in') && spec.values) {
      const selected = Array.isArray(node.value) ? node.value : [node.value];
      const labels = spec.labels || {};
      return `<div class="vf-enum-multi" role="group">${spec.values.map((v) =>
        `<button type="button" class="vf-enum-pill ${selected.includes(v) ? 'active' : ''}" data-action="multi" data-path="${path}" data-value="${escapeHtml(v)}" aria-pressed="${selected.includes(v)}">${escapeHtml(labels[String(v)] || v)}</button>`).join('')}</div>`;
    }
    if ((node.op === 'in' || node.op === 'not_in') && !spec.values) {
      // Other suggest-backed enums retain a free-entry list via typeahead.
      const selected = Array.isArray(node.value) ? node.value : [];
      return `<span class="vf-value-wrap"><input data-action="multi-text" data-path="${path}" data-suggest="${spec.suggest ? '1' : ''}" type="text" autocomplete="off" spellcheck="false" value="${escapeHtml(selected.join(', '))}" placeholder="Comma-separated values" aria-label="Filter values"><div class="vf-suggest" hidden></div></span>`;
    }
    if (node.op === 'recent') {
      const v = node.value && typeof node.value === 'object' && !Array.isArray(node.value) ? node.value : {n: 12, unit: 'months'};
      return `<div class="vf-value-pair"><input data-action="recent-n" data-path="${path}" type="number" min="1" step="1" value="${escapeHtml(v.n)}" aria-label="Number"><select data-action="recent-unit" data-path="${path}" aria-label="Unit">${RECENT_UNITS.map(([k, , plural]) => `<option value="${k}" ${v.unit === k ? 'selected' : ''}>${plural}</option>`).join('')}</select></div>`;
    }
    if (node.op === 'between') {
      const pair = Array.isArray(node.value) ? node.value : ['', ''];
      const type = spec.type === 'date' ? 'date' : 'number';
      return `<div class="vf-value-pair"><input data-action="between-lo" data-path="${path}" type="${type}" value="${escapeHtml(pair[0])}" aria-label="Lower bound"><span>and</span><input data-action="between-hi" data-path="${path}" type="${type}" value="${escapeHtml(pair[1])}" aria-label="Upper bound"></div>`;
    }
    if (spec.type === 'boolean') {
      const shown = shownForm(node).value;
      // A value the engine cannot read as yes or no is shown as stored.
      const stored = shown === 1 || shown === 0 ? '' : `<option value="" selected>${escapeHtml(String(shown))}</option>`;
      return `<select data-action="value-bool" data-path="${path}" aria-label="Filter value">${stored}<option value="1" ${shown === 1 ? 'selected' : ''}>Yes</option><option value="0" ${shown === 0 ? 'selected' : ''}>No</option></select>`;
    }
    if (spec.type === 'enum' && spec.values) {
      const labels = spec.labels || {};
      return `<select data-action="value-select" data-path="${path}" aria-label="Filter value">${spec.values.map((v) => `<option value="${escapeHtml(v)}" ${v === node.value ? 'selected' : ''}>${escapeHtml(labels[String(v)] || v)}</option>`).join('')}</select>`;
    }
    const inputType = spec.type === 'number' || spec.type === 'rating' ? 'number' : (spec.type === 'date' ? 'date' : 'text');
    const extras = spec.type === 'rating' ? 'min="0" max="5" step="1"' : (inputType === 'number' ? 'step="any"' : '');
    if (spec.suggest && inputType === 'text') {
      return `<span class="vf-value-wrap"><input data-action="value-input" data-path="${path}" data-suggest="1" type="text" autocomplete="off" spellcheck="false" value="${escapeHtml(node.value)}" placeholder="Type or pick a value…" aria-label="Filter value"><div class="vf-suggest" hidden></div></span>`;
    }
    return `<input data-action="value-input" data-path="${path}" type="${inputType}" ${extras} value="${escapeHtml(node.value)}" aria-label="Filter value">`;
  }

  // ---- typeahead --------------------------------------------------------

  // Every show or hide bumps suggestSeq, so a /api/filters/values response
  // that lands after a newer keystroke (or after Escape closed the list) is
  // dropped instead of replacing the current list or reopening a closed one.
  let suggestSeq = 0;

  // Typing is debounced so each keystroke doesn't fire its own request.
  function scheduleValueSuggest(/** @type {HTMLInputElement} */ input) {
    clearTimeout(suggestTimer ?? undefined);
    suggestSeq++;
    suggestTimer = setTimeout(() => {
      suggestTimer = null;
      if (document.contains(input)) showValueSuggest(input);
    }, 150);
  }

  function showValueSuggest(/** @type {HTMLInputElement} */ input) {
    clearTimeout(suggestTimer ?? undefined);
    suggestTimer = null;
    const seq = ++suggestSeq;
    const wrap = /** @type {HTMLElement | null} */ (input.closest('.vf-value-wrap'));
    if (!wrap) return;
    const drop = /** @type {HTMLElement} */ (wrap.querySelector('.vf-suggest'));
    const node = getNodeAtPath(input.dataset.path);
    if (!node || isGroup(node)) { drop.hidden = true; return; }
    const spec = state.fields?.[node.field];
    if (!spec || !spec.suggest) { drop.hidden = true; return; }
    const raw = input.dataset.action === 'multi-text'
      ? String(input.value).split(',').pop() : input.value;
    const q = String(raw || '').trim();
    // Counts respect everything except the rule being edited, plus the
    // page's context rules — "how many results would I get".
    const context = state.getContextRules ? state.getContextRules() : [];
    const rules = composeScopeRules(context, rulesWithout(node));
    const params = new URLSearchParams({ field: node.field, limit: '8' });
    if (q) params.set('q', q);
    params.set('rules', JSON.stringify(rules));
    // A healthy visual clause narrows the count set server-side, so facet
    // counts keep describing the visually-filtered grid.
    if (state.visual && !state.muted) params.set('visual', JSON.stringify(state.visual));
    // Page scope (folder / dashboard-scoped collection) is passed as
    // separate params to /api/photos/query, so the visible grid is
    // restricted to that scope. Mirror it here or the counts advertised
    // beside each suggestion are computed over the whole library and a
    // pick can produce fewer (or zero) grid rows than the badge promised.
    const scope = state.getScope ? state.getScope() : null;
    if (scope) {
      if (scope.folder_id != null) params.set('folder_id', String(scope.folder_id));
      if (scope.collection_id != null) params.set('collection_id', String(scope.collection_id));
    }
    requestFacets(params, rules).then((data) => {
      if (seq !== suggestSeq || !document.contains(input)) return;
      if (!data.values.length) { drop.hidden = true; return; }
      drop.innerHTML = `<div class="vf-suggest-hint">In your ${data.media} · counts respect other filters</div>` +
        data.values.map((/** @type {FilterFacet} */ entry) =>
          `<button class="vf-value-option" data-suggest-value="${escapeHtml(entry.value)}" data-path="${input.dataset.path}" type="button"><span>${escapeHtml(entry.value)}</span><em>${entry.count}</em></button>`).join('');
      drop.hidden = false;
    }).catch(() => { if (seq === suggestSeq) drop.hidden = true; });
  }

  function hideSuggests() {
    clearTimeout(suggestTimer ?? undefined);
    suggestTimer = null;
    suggestSeq++;
    /** @type {HTMLElement[]} */ ($$('.vf-suggest')).forEach((d) => { d.hidden = true; });
  }

  // ---- popover ----------------------------------------------------------

  function openPopover(/** @type {boolean | undefined} */ open = undefined) {
    const pop = /** @type {HTMLElement} */ ($('.vf-popover'));
    const shouldOpen = open == null ? !!pop.hidden : Boolean(open);
    const restoreFocus = !shouldOpen && pop.contains(document.activeElement);
    pop.hidden = !shouldOpen;
    /** @type {HTMLButtonElement} */ ($('.vf-filters-btn')).classList.toggle('open', shouldOpen);
    /** @type {HTMLButtonElement} */ ($('.vf-filters-btn')).setAttribute('aria-expanded', String(shouldOpen));
    if (shouldOpen) {
      extensionOptions = null;
      extensionRequest = null;
      valuePickerStates = new WeakMap();
      renderRules();
    }
    if (restoreFocus) /** @type {HTMLButtonElement} */ ($('.vf-filters-btn')).focus();
  }

  function fieldAvailable(/** @type {string} */ field) {
    const spec = fieldSpec(field);
    if (!spec) return false;
    if (spec.type === 'enum' && Array.isArray(spec.values) && !spec.values.length) return false;
    return !spec.pages || spec.pages.includes(state.page);
  }

  function renderFieldPicker(/** @type {string | undefined} */ query = undefined) {
    const needle = String(query || '').trim();
    const byCategory = new Map(/** @type {[string, [string, FilterField][]][]} */ ([]));
    state.fieldOrder.forEach((key) => {
      const spec = fieldSpec(key);
      if (!spec || !fieldAvailable(key) || spec.picker_hidden) return;
      if (needle && !window.VireoTextSearch.matchesFields([spec.label, spec.category], needle)) return;
      if (!byCategory.has(spec.category || 'Other')) byCategory.set(spec.category || 'Other', []);
      byCategory.get(spec.category || 'Other')?.push([key, spec]);
    });
    /** @type {HTMLElement} */ ($('.vf-field-options')).innerHTML = Array.from(byCategory.entries()).map(([category, fields]) =>
      `<div class="vf-field-category">${escapeHtml(category)}</div>` + fields.map(([key, spec]) =>
        `<button class="vf-field-option" data-add-field="${key}" type="button"><span>${escapeHtml(spec.label)}</span><span>${escapeHtml(spec.type)}</span></button>`).join('')).join('')
      || '<div class="vf-empty-rules">No fields found</div>';
  }

  // ---- events -----------------------------------------------------------

  let editDebounce = /** @type {ReturnType<typeof setTimeout> | null} */ (null);

  function handleRuleEdit(/** @type {HTMLInputElement | HTMLSelectElement} */ target, /** @type {boolean | undefined} */ fromTyping = undefined) {
    const action = target.dataset.action;
    const path = target.dataset.path;
    if (!action || path == null) return;
    const nextValues = action === 'multi-text'
      ? String(target.value).split(',').map((s) => s.trim()).filter(Boolean)
      : null;
    const editedNode = getNodeAtPath(path);
    // A pure deletion from a free-entry list has the same meaning as
    // deselecting an enum pill. Replacements/additions remain ordinary edits.
    const removing = nextValues && editedNode && Array.isArray(editedNode.value) &&
      nextValues.length < editedNode.value.length &&
      nextValues.every((value) => Array.isArray(editedNode.value) && editedNode.value.includes(value));
    mutate(() => {
      const node = getNodeAtPath(path);
      if (!node) return;
      if (isGroup(node)) {
        if (action === 'mode') node.mode = target.value;
        return;
      }
      const spec = fieldSpec(node.field); if (!spec) return;
      if (action === 'field') {
        node.field = target.value;
        const next = fieldSpec(node.field); if (!next) return;
        node.op = defaultOp(next);
        node.value = defaultValue(next, node.op);
        delete node.case;
        delete node.value_label;
        delete node.value_labels;
      } else if (action === 'op') {
        node.op = target.value;
        node.value = coerceValue(spec, node.op, node.value);
      } else if (action === 'value-input') {
        node.value = ['number', 'rating'].includes(spec.type) ? Number(target.value) : target.value;
      } else if (action === 'value-select') {
        node.value = target.value;
      } else if (action === 'value-bool') {
        // The row showed the rule as "is Yes" or "is No", so the choice is
        // stored in that spelling.
        node.op = 'is';
        node.value = target.value === '1' ? 1 : 0;
      } else if (action === 'between-lo' || action === 'between-hi') {
        const pair = Array.isArray(node.value) ? node.value.slice() : ['', ''];
        const parsed = spec.type === 'date' ? target.value : Number(target.value);
        pair[action === 'between-lo' ? 0 : 1] = parsed;
        node.value = pair;
      } else if (action === 'recent-n') {
        node.value = { ...(node.value && typeof node.value === 'object' && !Array.isArray(node.value) ? node.value : {unit: 'months'}), n: Math.max(1, Number(target.value) || 1) };
      } else if (action === 'recent-unit') {
        node.value = { ...(node.value && typeof node.value === 'object' && !Array.isArray(node.value) ? node.value : {n: 12}), unit: target.value };
      } else if (action === 'multi-text') {
        node.value = nextValues;
      } else if (action === 'case') {
        if (target instanceof HTMLInputElement && target.checked) node.case = true;
        else delete node.case;
      }
    }, {
      reason: removing ? 'filterRemoved' : undefined,
      noSnapshot: ['value-input', 'between-lo', 'between-hi', 'recent-n', 'multi-text'].includes(action),
      // change-event edits (selects, checkboxes) re-render the row; live
      // typing must not destroy the input under the caret.
      lightRender: ['value-input', 'between-lo', 'between-hi', 'recent-n', 'multi-text'].includes(action) && fromTyping,
    });
  }

  function installSearchEvents() {
    const searchInput = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    searchInput.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        e.preventDefault();
        hideSearchSuggest();
        applyQuickSearch(searchInput.value);
      } else if (e.key === 'Escape') {
        cancelQuickSearchTimer();
        hideSearchSuggest();
        searchInput.blur();
      }
    });
    searchInput.addEventListener('input', (e) => {
      localEdits = true;
      if (!e.isComposing) scheduleQuickSearch();
    });
    searchInput.addEventListener('compositionend', scheduleQuickSearch);
    searchInput.addEventListener('focus', showSearchSuggest);
    searchInput.addEventListener('blur', () => {
      setTimeout(hideSearchSuggest, 150);
      // Blur with a cleared box removes the quick-search clause (a visual
      // clause set from this box clears the same way).
      if (!searchInput.value.trim() && quickSearchGroup()) applyQuickSearch('');
      else if (!searchInput.value.trim() && state.visual) applyVisualSearch('');
      else syncQuickSearchInput();
    });
    const searchSuggest = /** @type {HTMLElement} */ ($('.vf-search-suggest'));
    if (searchSuggest) {
      // mousedown beats the input's blur, so the pick is never lost.
      searchSuggest.addEventListener('mousedown', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
        const btn = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-search-kind]'));
        if (!btn) return;
        e.preventDefault();
        const value = searchInput.value;
        hideSearchSuggest();
        if (btn.dataset.searchKind === 'visual') applyVisualSearch(value);
        else applyQuickSearch(value);
      });
    }
  }

  function resetFilters() {
    state.root = { mode: 'all', rules: [] };
    state.mediaType = 'all';
    state.muted = false;
    state.visual = null;
    state.visualInfo = null;
  }

  function clearAllFilters() {
    mutate(resetFilters, { reason: 'filtersCleared' });
    toast('Filters cleared', true);
  }

  // The bar's buttons: the popover, mute, hand-off, the two clears, undo and
  // Save as collection.
  function installBarEvents() {
    /** @type {HTMLButtonElement} */ ($('.vf-filters-btn')).addEventListener('click', () => openPopover());
    /** @type {HTMLElement} */ ($('.vf-popover-close')).addEventListener('click', () => openPopover(false));
    /** @type {HTMLElement} */ ($('.vf-done')).addEventListener('click', () => openPopover(false));
    /** @type {HTMLElement} */ ($('.vf-overflow')).addEventListener('click', () => openPopover(true));
    /** @type {HTMLElement} */ ($('.vf-mute')).addEventListener('click', toggleMute);
    const handoffBtn = /** @type {HTMLElement} */ ($('.vf-handoff'));
    if (handoffBtn) {
      handoffBtn.addEventListener('click', openHandoffMenu);
      /** @type {HTMLElement} */ ($('.vf-handoff-menu')).addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
        const btn = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-handoff-path]'));
        if (!btn) return;
        // The expression transfers; the destination adds its own locked
        // page scope. URL param wins over the destination's persisted
        // state on load.
        const payload = encodeURIComponent(
          JSON.stringify({ root: appliedRoot(), visual: state.visual })
        );
        window.location.href = `${btn.dataset.handoffPath}?filters=${payload}`;
      });
    }
    /** @type {HTMLButtonElement} */ ($('.vf-clear')).addEventListener('click', () => {
      clearUnappliedQuickSearchText();
      if (!hasUserFilters() && !state.muted) return;
      // Kill any pending live-search debounce so it can't silently reinstate
      // the just-typed text after "Filters cleared".
      cancelQuickSearchTimer();
      clearAllFilters();
    });
    /** @type {HTMLElement} */ ($('.vf-clear-rules')).addEventListener('click', () => {
      clearUnappliedQuickSearchText();
      cancelQuickSearchTimer();
      // This control stays visible in the popover even when no filters are
      // active. A search may still be waiting on its live-input debounce, so
      // discard that text before avoiding the otherwise-no-op page reload.
      if (!hasUserFilters() && !state.muted) {
        clearUnappliedQuickSearchText();
        return;
      }
      clearAllFilters();
    });
    /** @type {HTMLButtonElement} */ ($('.vf-toast button')).addEventListener('click', () => { undo(); /** @type {HTMLElement} */ ($('.vf-toast')).hidden = true; });
    const saveCollectionBtn = /** @type {HTMLElement} */ ($('.vf-save-collection'));
    if (saveCollectionBtn) {
      saveCollectionBtn.addEventListener('click', openSaveModal);
      /** @type {HTMLElement} */ ($('.vf-save-cancel')).addEventListener('click', closeSaveModal);
      /** @type {HTMLElement} */ ($('.vf-save-backdrop')).addEventListener('click', closeSaveModal);
      /** @type {HTMLElement} */ ($('.vf-save-confirm')).addEventListener('click', confirmSaveCollection);
      /** @type {HTMLInputElement} */ ($('.vf-save-name')).addEventListener('keydown', (e) => {
        if (e.key === 'Enter') confirmSaveCollection();
        else if (e.key === 'Escape') closeSaveModal();
      });
    }
  }

  function installChipEvents() {
    /** @type {HTMLElement} */ ($('.vf-chip-row')).addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      const x = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-chip-x]'));
      if (x) {
        e.stopPropagation();
        const entry = chipEntries()[Number(x.dataset.chipX)];
        if (entry) {
          if (entry.media) {
            setMediaType('all');
            toast('Filter removed', true);
            return;
          }
          if (entry.visual || (entry.node && entry.node._qs)) {
            cancelQuickSearchTimer();
            clearUnappliedQuickSearchText();
          }
          mutate(() => {
            if (entry.visual) {
              state.visual = null;
              state.visualInfo = null;
            } else if (entry.node === state.root) {
              state.root = {mode: 'all', rules: []};
            } else if (isGroup(entry.node)) {
              state.root.rules = state.root.rules.filter((n) => n !== entry.node);
            } else if (entry.node) removeByReference(state.root, entry.node);
          }, { reason: 'filterRemoved' });
          toast('Filter removed', true);
        }
        return;
      }
      if (/** @type {HTMLElement | null} */ (eventTarget.closest('[data-chip]'))) openPopover(true);
    });
  }

  function getMediaType() {
    return state.muted ? 'all' : state.mediaType;
  }

  function setMediaType(/** @type {string} */ value) {
    mutate(() => {
      state.mediaType = value;
      if (!hasUserFilters()) state.muted = false;
    }, { reason: 'mediaType', noPersist: true });
  }

  function installQuickFilterEvents() {
    const media = /** @type {HTMLSelectElement | null} */ ($('#browseMediaType'));
    media?.addEventListener('change', () => setMediaType(media.value));
    // Quick filters
    /** @type {HTMLElement} */ ($('.vf-shortcuts')).addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      const btn = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-shortcut]'));
      const shortcut = btn ? shortcutById(btn.dataset.shortcut) : null;
      if (shortcut) toggleShortcut(shortcut);
    });
    /** @type {HTMLElement} */ ($('.vf-quick-rating')).addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      const btn = /** @type {HTMLButtonElement | null} */ (eventTarget.closest('.vf-star'));
      if (!btn) return;
      const op = /** @type {HTMLSelectElement} */ ($('.vf-quick-rating select')).value;
      toggleQuickRating(makeRule('rating', op, Number(btn.dataset.rating)));
    });
    /** @type {HTMLSelectElement} */ ($('.vf-quick-rating select')).addEventListener('change', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLInputElement || eventTarget instanceof HTMLSelectElement)) return;
      const rating = quickRatingRule();
      if (rating) mutate(() => { rating.op = eventTarget.value; });
    });
    /** @type {HTMLElement} */ ($('.vf-quick-colors')).addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      const btn = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-color]'));
      if (btn) toggleQuickEnum('color_label', btn.dataset.color || '');
    });
    renderPresetButtons();
    /** @type {HTMLElement} */ ($('.vf-preset-groups')).addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      const btn = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-preset]'));
      const preset = btn ? PRESETS.find(([label]) => label === btn.dataset.preset) : null;
      if (preset) togglePreset(preset);
    });
    /** @type {HTMLElement} */ ($('.vf-unrated')).addEventListener('click', () => {
      const shortcut = panelUnrated();
      if (shortcut) toggleShortcut(shortcut);
      else toggleQuickRating(UNRATED);
    });
  }

  function installRuleBuilderEvents() {
    /** @type {HTMLInputElement} */ ($('.vf-advanced input')).addEventListener('change', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLInputElement || eventTarget instanceof HTMLSelectElement)) return;
      // Only controls whether group tooling is offered — never rewrites
      // the rule tree (hard requirement from the prototype review).
      state.advanced = (eventTarget instanceof HTMLInputElement && eventTarget.checked);
      renderRules();
    });
    /** @type {HTMLElement} */ ($('.vf-add-group')).addEventListener('click', () => {
      mutate(() => state.root.rules.push({ mode: 'any', rules: [makeRule('flag', 'is', 'flagged'), makeRule('rating', 'is', 5)] }));
    });
    /** @type {HTMLElement} */ ($('.vf-add-filter')).addEventListener('click', () => {
      const picker = /** @type {HTMLElement} */ ($('.vf-field-picker'));
      picker.hidden = !picker.hidden;
      if (!picker.hidden) {
        renderFieldPicker('');
        const search = /** @type {HTMLInputElement} */ ($('.vf-field-search'));
        search.value = '';
        setTimeout(() => search.focus(), 0);
      }
    });
    /** @type {HTMLInputElement} */ ($('.vf-field-search')).addEventListener('input', (e) => { if (e.target instanceof HTMLInputElement) renderFieldPicker(e.target.value); });
    /** @type {HTMLElement} */ ($('.vf-field-options')).addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      const btn = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-add-field]'));
      if (!btn) return;
      mutate(() => state.root.rules.push(makeRule(btn.dataset.addField || '')));
      /** @type {HTMLElement} */ ($('.vf-field-picker')).hidden = true;
    });
  }

  /** @param {Event} e */
  function onRuleTreeToggle(e) {
    const eventTarget = e.target; if (!(eventTarget instanceof HTMLDetailsElement)) return;
    if (!eventTarget.matches('.vf-value-picker details') || !document.contains(eventTarget)) return;
    const wrap = /** @type {HTMLElement | null} */ (eventTarget.closest('.vf-value-picker')); if (!wrap) return;
    const node = getNodeAtPath(wrap.dataset.path); if (!node || isGroup(node)) return;
    valuePickerState(node).open = eventTarget.open;
    if (eventTarget.open) loadValuePickers();
  }

  /** @param {Event} e */
  function onRuleTreeChange(e) {
    const eventTarget = e.target; if (!(eventTarget instanceof HTMLInputElement || eventTarget instanceof HTMLSelectElement)) return;
    // Typed inputs commit through the debounced input path; their blur
    // 'change' would re-render mid-click and destroy a suggest option
    // before its pick lands (blur fires before click).
    const action = eventTarget.dataset.action || '';
    if (['value-input', 'between-lo', 'between-hi', 'recent-n', 'multi-text'].includes(action)) return;
    if (action === 'choice-search') return;
    if (action === 'choice-pick') {
      const node = getNodeAtPath(eventTarget.dataset.path); if (!node || isGroup(node)) return;
      const value = eventTarget.dataset.value || '';
      const checked = (eventTarget instanceof HTMLInputElement && eventTarget.checked);
      mutate(() => {
        if (node.op === 'in' || node.op === 'not_in') {
          const values = extensionValues(node).filter((v) => pickerValueKey(node, v) !== pickerValueKey(node, value));
          node.value = checked ? values.concat(value) : values;
        } else node.value = value;
        rememberValueLabel(node, value);
      }, { reason: checked ? undefined : 'filterRemoved' });
      return;
    }
    if (action === 'extension-pick') {
      const node = getNodeAtPath(eventTarget.dataset.path); if (!node || isGroup(node)) return;
      if (!node || node.field !== 'extension') return;
      const value = eventTarget.dataset.value || '';
      const checked = (eventTarget instanceof HTMLInputElement && eventTarget.checked);
      mutate(() => {
        if (node.op === 'in' || node.op === 'not_in') {
          const values = extensionValues(node).filter((v) => String(v).toLowerCase() !== value.toLowerCase());
          node.value = checked ? values.concat(value) : values;
        } else node.value = value;
      }, { reason: checked ? undefined : 'filterRemoved' });
      return;
    }
    handleRuleEdit(eventTarget);
  }

  /** @param {Event} e */
  function onRuleTreeInput(e) {
    const eventTarget = e.target; if (!(eventTarget instanceof HTMLInputElement || eventTarget instanceof HTMLSelectElement)) return;
    const action = eventTarget.dataset.action || '';
    if (action === 'choice-search') {
      const node = getNodeAtPath(eventTarget.dataset.path); if (!node || isGroup(node)) return;
      const picker = valuePickerState(node);
      picker.query = eventTarget.value;
      clearTimeout(picker.timer);
      picker.request++;
      if (node.field === 'folder' && picker.values !== null) refreshPickerOptions(node, picker);
      else {
        picker.pending = true;
        picker.timer = setTimeout(() => requestPickerValues(node, picker), 150);
      }
      return;
    }
    if (['value-input', 'between-lo', 'between-hi', 'recent-n', 'multi-text'].includes(action)) {
      clearTimeout(editDebounce ?? undefined);
      const target = eventTarget;
      editDebounce = setTimeout(() => {
        editDebounce = null;
        if (document.contains(target)) handleRuleEdit(target, true);
      }, 250);
    }
    if (eventTarget instanceof HTMLInputElement && eventTarget.dataset.suggest) scheduleValueSuggest(eventTarget);
  }

  // A click on a control inside a rule: the rule's own remove and add buttons,
  // its value picker, and the visual clause's strength and remove.
  /** @param {HTMLElement} target */
  function handleRuleTreeAction(target) {
    const action = target.dataset.action;
    const path = target.dataset.path;
    if (action === 'visual-strength') {
      mutate(() => { if (state.visual) state.visual.strength = target.dataset.strength || 'balanced'; });
      return;
    }
    if (action === 'visual-remove') {
      clearVisual();
      toast('Visual search removed', true);
      return;
    }
    if (action === 'choice-retry') {
      const node = getNodeAtPath(path); if (!node || isGroup(node)) return;
      requestPickerValues(node, valuePickerState(node));
      return;
    }
    if (action === 'choice-folder-toggle') {
      const node = getNodeAtPath(path); if (!node || isGroup(node)) return;
      const picker = valuePickerState(node);
      const folderId = Number(target.dataset.folder);
      if (picker.collapsed.has(folderId)) picker.collapsed.delete(folderId);
      else picker.collapsed.add(folderId);
      renderRules();
      return;
    }
    if (action === 'choice-remove') {
      const node = getNodeAtPath(path); if (!node || isGroup(node)) return;
      mutate(() => {
        if (node.op === 'in' || node.op === 'not_in') node.value = extensionValues(node).filter((v) => v !== target.dataset.value);
        else removeByReference(state.root, node);
        rememberValueLabel(node, '');
      }, { reason: 'filterRemoved' });
      return;
    }
    if (action === 'extension-retry') {
      const picker = /** @type {HTMLElement | null} */ (target.closest('.vf-extension-picker')); if (!picker) return;
      const restoreFocus = picker.contains(document.activeElement);
      extensionRequest = null;
      /** @type {HTMLElement[]} */ ($$('.vf-extension-status')).forEach((status) => { status.textContent = 'Loading formats…'; });
      if (restoreFocus) /** @type {HTMLElement} */ (picker.querySelector('.vf-extension-status')).focus({ preventScroll: true });
      loadExtensionPickers();
      return;
    }
    if (action === 'extension-remove') {
      const node = getNodeAtPath(path); if (!node || isGroup(node)) return;
      mutate(() => {
        node.value = extensionValues(node).filter((v) => v !== target.dataset.value);
      }, { reason: 'filterRemoved' });
      return;
    }
    if (action === 'multi') {
      const node = getNodeAtPath(path);
      if (!node || isGroup(node)) return;
      const values = enumClauseValues(node);
      const removing = values.includes(target.dataset.value || '');
      mutate(() => {
        node.value = removing
          ? values.filter((v) => v !== target.dataset.value)
          : values.concat([target.dataset.value || '']);
      }, { reason: removing ? 'filterRemoved' : undefined });
      return;
    }
    if (action === 'remove') {
      clearTimeout(editDebounce ?? undefined);
      if (getNodeAtPath(path)?._qs) {
        cancelQuickSearchTimer();
        clearUnappliedQuickSearchText();
      }
      mutate(() => {
        const ref = getParentAtPath(path || ''); if (!ref.parent) return;
        const container = ref.parent === state.root ? state.root.rules : ref.parent.rules;
        container.splice(ref.index, 1);
      }, { reason: 'filterRemoved' });
      toast('Rule removed', true);
    } else if (action === 'add-child') {
      mutate(() => { const group = getNodeAtPath(path); if (isGroup(group)) group.rules.push(makeRule('keyword')); });
    } else if (action === 'add-subgroup') {
      mutate(() => { const group = getNodeAtPath(path); if (isGroup(group)) group.rules.push({ mode: 'all', rules: [makeRule('rating', '>=', 3)] }); });
    }
  }

  /** @param {Event} e */
  function onRuleTreeClick(e) {
    const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
    const suggestion = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-suggest-value]'));
    if (suggestion) {
      mutate(() => {
        const node = getNodeAtPath(suggestion.dataset.path);
        if (!node || isGroup(node)) return;
        if (node.op === 'in' || node.op === 'not_in') {
          const values = Array.isArray(node.value) ? node.value.slice() : [];
          if (!values.includes((suggestion.dataset.suggestValue || ''))) values.push((suggestion.dataset.suggestValue || ''));
          node.value = values;
        } else node.value = (suggestion.dataset.suggestValue || '');
      });
      hideSuggests();
      return;
    }
    const target = /** @type {HTMLElement | null} */ (eventTarget.closest('[data-action]'));
    if (!target) return;
    handleRuleTreeAction(target);
  }

  function installRuleTreeEvents() {
    const tree = /** @type {HTMLElement} */ ($('.vf-rule-tree'));
    tree.addEventListener('toggle', onRuleTreeToggle, true);
    tree.addEventListener('change', onRuleTreeChange);
    tree.addEventListener('input', onRuleTreeInput);
    tree.addEventListener('focusin', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLInputElement)) return;
      if (eventTarget.dataset && eventTarget.dataset.suggest) showValueSuggest(eventTarget);
    });
    tree.addEventListener('click', onRuleTreeClick);
  }

  // Shortcuts and outside clicks, which close whatever the bar has open.
  function installDocumentEvents() {
    const searchInput = /** @type {HTMLInputElement} */ ($('.vf-search input'));
    document.addEventListener('keydown', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      if (viewScope && (rootEl?.closest('[inert]') || document.querySelector('dialog[open], #browseCompareOverlay.active'))) return;
      const typing = ['INPUT', 'SELECT', 'TEXTAREA'].includes(eventTarget.tagName) || eventTarget.isContentEditable;
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'f' && !e.shiftKey && !e.altKey) {
        e.preventDefault();
        searchInput.focus();
        searchInput.select();
      }
      if (e.key === '\\' && !typing && !e.metaKey && !e.ctrlKey) { e.preventDefault(); toggleMute(); }
      if (e.key === 'Escape') {
        hideSuggests();
        /** @type {HTMLElement} */ ($('.vf-field-picker')).hidden = true;
        if (!/** @type {HTMLElement} */ ($('.vf-popover')).hidden) openPopover(false);
      }
    });
    document.addEventListener('click', (e) => { const eventTarget = e.target; if (!(eventTarget instanceof HTMLElement)) return;
      // A click that triggered a re-render leaves a detached target by the
      // time this bubbles; treating it as an outside click would close the
      // popover after every suggestion pick.
      if (!document.contains(eventTarget)) return;
      if (!rootEl?.contains(eventTarget)) {
        hideSuggests();
        /** @type {HTMLElement} */ ($('.vf-field-picker')).hidden = true;
        const handoffMenu = /** @type {HTMLElement} */ ($('.vf-handoff-menu'));
        if (handoffMenu) handoffMenu.hidden = true;
        if (!/** @type {HTMLElement} */ ($('.vf-popover')).hidden && !/** @type {HTMLElement | null} */ (eventTarget.closest('.vf-popover'))) openPopover(false);
      } else {
        if (!/** @type {HTMLElement | null} */ (eventTarget.closest('.vf-value-wrap'))) hideSuggests();
        if (!/** @type {HTMLElement | null} */ (eventTarget.closest('.vf-add-wrap'))) /** @type {HTMLElement} */ ($('.vf-field-picker')).hidden = true;
        // Same rule as the field picker: clicks inside the filter bar but
        // outside the handoff wrap (search input, other dropdowns) should
        // close the menu — otherwise it stays open while the user moves
        // on to something else.
        if (!/** @type {HTMLElement | null} */ (eventTarget.closest('.vf-handoff-wrap'))) {
          const handoffMenu = /** @type {HTMLElement} */ ($('.vf-handoff-menu'));
          if (handoffMenu) handoffMenu.hidden = true;
        }
      }
    });
    window.addEventListener('resize', updateChipOverflow);
    if (rootEl) new ResizeObserver(updateChipOverflow).observe(rootEl);
  }

  function installEvents() {
    installSearchEvents();
    installBarEvents();
    installChipEvents();
    installQuickFilterEvents();
    installRuleBuilderEvents();
    installRuleTreeEvents();
    installDocumentEvents();
  }

  function expressionSummary() {
    const parts = [];
    if (state.visual) parts.push(`✦ Visually similar to “${state.visual.prompt}” (${state.visual.strength})`);
    chipEntries(appliedRoot()).forEach((entry) => { if (!entry.visual && !entry.media) parts.push(entry.label); });
    return parts.join(' AND ') || 'No filters';
  }

  function openSaveModal() {
    const modal = /** @type {HTMLElement} */ ($('.vf-save-modal'));
    const backdrop = /** @type {HTMLElement} */ ($('.vf-save-backdrop'));
    // Post-save semantics: the saved Collection reopens unmuted with the
    // visual clause applied — preview THAT count, never the paused view's.
    // Preview the same expression confirmSaveCollection persists
    // (state.root + visual), NOT the current view's page-context scope:
    // the reopened collection matches globally, so including
    // getContextRules() in the preview would show a folder-scoped count
    // that disagrees with what the collection actually contains on
    // reopen.
    // Preserve the root's group mode (any/none) so the count reflects
    // what the saved collection actually matches, not an all-mode
    // flattening of it. ``userRules()`` is
    // the shared helper for that shape.
    const rules = userRules();
    const preview = /** @type {HTMLElement} */ ($('.vf-save-preview'));
    preview.textContent = expressionSummary();
    /** @type {Promise<{total: number}>} */ (fetchJson('/api/photos/query', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ rules, per_page: 1, visual: state.visual || undefined }),
    })).then((data) => {
      preview.textContent = `${Number(data.total).toLocaleString()} matching photo${data.total === 1 ? '' : 's'} — ${expressionSummary()}`;
    }).catch(() => {
      preview.textContent = `Could not count the matching photos — ${expressionSummary()}`;
    });
    /** @type {HTMLInputElement} */ ($('.vf-save-name')).value = '';
    modal.hidden = false;
    backdrop.hidden = false;
    setTimeout(() => /** @type {HTMLInputElement} */ ($('.vf-save-name')).focus(), 0);
  }

  function closeSaveModal() {
    /** @type {HTMLElement} */ ($('.vf-save-modal')).hidden = true;
    /** @type {HTMLElement} */ ($('.vf-save-backdrop')).hidden = true;
  }

  function confirmSaveCollection() {
    const name = /** @type {HTMLInputElement} */ ($('.vf-save-name')).value.trim();
    if (!name) { /** @type {HTMLInputElement} */ ($('.vf-save-name')).focus(); return; }
    // The server reads an empty ``in`` list as "no photo", so a rule with
    // nothing chosen is left out of what is saved, as it is left out of the
    // count the modal shows.
    const rules = userRules();
    /** @type {Promise<unknown>} */ (fetchJson('/api/collections', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        name,
        rules: rules.rules.length ? rules : [],
        visual: state.visual || null,
      }),
    })).then(() => {
      closeSaveModal();
      toast(`Saved “${name}” as a Collection`);
      if (state.onCollectionSaved) state.onCollectionSaved();
    }).catch((e) => {
      toast(`Could not save: ${e.message}`);
    });
  }

  const HANDOFF_PAGES = /** @type {[string, string, string, string][]} */ ([
    ['browse', '/library', 'Browse', 'All photos in the library'],
    ['map', '/map', 'Map', 'Adds: plottable locations scope'],
    ['review', '/review', 'Identify', 'Adds: predictions scope'],
    ['duplicates', '/duplicates', 'Duplicates', 'Adds: duplicate groups scope'],
    ['misses', '/misses', 'Possible misses', 'Adds: detected misses scope'],
  ]);
  const HANDOFF_EXCLUDED_VALUES = /** @type {Record<string, Record<string, FilterScalar[]>>} */ ({
    misses: { flag: ['rejected'] },
  });

  function handoffPageAvailable(/** @type {string} */ page) {
    // Misses has bulk reject/recompute over the whole result set. The
    // handoff payload serializes only ``state.root``/``state.visual`` —
    // it drops any external scope the source page keeps outside the
    // filter tree (Browse sidebar folder, dashboard collection). Hand
    // off from ``folder A ∩ hawk`` → Misses would otherwise widen to
    // every ``hawk`` miss in the library and expose them to bulk
    // actions the user never asked for. Hide Misses whenever the source
    // exposes an external scope; the user can navigate manually if they
    // really want the library-wide view. Page context rules (the Browse
    // species refinement) are dropped by the handoff the same way.
    if (page === 'misses' && state.getContextRules && state.getContextRules().length) {
      return false;
    }
    if (page === 'misses' && state.getScope) {
      const scope = state.getScope();
      if (scope && (scope.folder_id != null || scope.collection_id != null)) {
        return false;
      }
    }
    const exclusions = HANDOFF_EXCLUDED_VALUES[page];
    if (!exclusions) return true;
    return !allLeaves(appliedRoot()).some((rule) => {
      const excluded = exclusions[rule.field];
      if (!excluded) return false;
      if (rule.op === 'is') return excluded.includes(/** @type {FilterScalar} */ (rule.value));
      if (rule.op === 'in' && Array.isArray(rule.value)) {
        return rule.value.every((value) => excluded.includes(value));
      }
      return false;
    });
  }

  function renderHandoff() {
    const btn = /** @type {HTMLElement} */ ($('.vf-handoff'));
    if (!btn) return;
    btn.hidden = state.mediaType === 'videos' || !hasPhotoFilters();
  }

  function openHandoffMenu() {
    const menu = /** @type {HTMLElement} */ ($('.vf-handoff-menu'));
    if (!menu.hidden) { menu.hidden = true; return; }
    menu.innerHTML = HANDOFF_PAGES.filter(([key]) =>
      key !== state.page && handoffPageAvailable(key)).map(([, path, label, detail]) =>
      `<button type="button" data-handoff-path="${path}"><span>${label}</span><small>${escapeHtml(detail)}</small></button>`).join('');
    menu.hidden = false;
  }

  function toggleMute() {
    if (!hasAppliedFilters() && !state.muted) { toast('No filters to pause'); return; }
    const mediaOnly = state.mediaType !== 'all' && !hasPhotoFilters();
    mutate(() => { state.muted = !state.muted; }, {
      reason: mediaOnly ? 'mediaType' : !state.muted ? 'filtersPaused' : undefined,
      noPersist: mediaOnly,
    });
    toast(state.muted ? 'Filters paused — press \\ to resume' : 'Filters resumed');
  }

  function configurePage(/** @type {FilterInitOptions} */ options) {
    state.page = options.page || 'browse';
    state.scopeLabel = options.scopeLabel || '';
    state.onChange = options.onChange || null;
    state.getContextRules = options.getContextRules || null;
    state.getScope = options.getScope || null;
    viewScope = options.viewScope;
    state.videoSpecies = options.videoSpecies;
    state.onCollectionSaved = options.onCollectionSaved || null;
    state.excludedValues = options.excludedValues || {};
  }

  // ---- public API -------------------------------------------------------

  window.VireoFilter = {
    init(options) {
      configurePage(options);
      rootEl = typeof options.root === 'string' ? /** @type {HTMLElement} */ (document.querySelector(options.root)) : options.root || null;
      if (!rootEl) return Promise.reject(new Error('VireoFilter: missing root element'));
      placeShortcuts(state.page);
      // The search box is already editable while its event handlers wait
      // for the registry. Remember even a type-then-clear during that gap.
      const searchInput = /** @type {HTMLInputElement} */ ($('.vf-search input'));
      let earlySearchEdited = false;
      let earlySearchComposing = false;
      const rememberEarlySearch = (/** @type {Event & {isComposing?: boolean}} */ event) => {
        localEdits = true;
        earlySearchEdited = true;
        earlySearchComposing = !!event.isComposing;
      };
      searchInput.addEventListener('input', rememberEarlySearch);
      // Scope is already visible during registry/shortcut loading. Bind it
      // once now so early choices survive the later library restore.
      const scopeBtn = /** @type {HTMLElement} */ ($('.vf-search-scope'));
      if (scopeBtn) {
        // Keep focus (and the suggestion list) in the search box.
        scopeBtn.addEventListener('mousedown', (e) => e.preventDefault());
        scopeBtn.addEventListener('click', toggleSearchScope);
      }
      renderSearchScope();
      // Both loads run together: the shortcut row paints as soon as its
      // config lands, without waiting on the (larger) field registry.
      return Promise.all([loadRegistry(), loadShortcuts()]).then(() => {
        installEvents();
        searchInput.removeEventListener('input', rememberEarlySearch);
        // A page can query Library membership while keeping its own saved filters.
        if (options.skipRestore ?? !!viewScope) {
          state.ready = true;
          render();
          return true;
        }
        const linked = linkedFilters(new URLSearchParams(window.location.search));
        const fromUrl = !!linked || !!options.startEmpty;
        if (linked) {
          // Drop page-excluded values, so ``flag=rejected`` from Browse does
          // not open an empty Misses grid.
          state.root = sanitizeRoot(linked.root);
          state.visual = linked.visual;
        }
        if (earlySearchEdited && !earlySearchComposing) scheduleQuickSearch();
        const finish = () => {
          state.ready = true;
          render();
          // Edits made before the catalog key arrived could not be saved.
          if (localEdits) schedulePersist();
          if (state.muted) refreshWouldMatch();
          return true;
        };
        if (fromUrl) {
          // Deep-link params win; still resolve the library for saves.
          return /** @type {Promise<FilterWorkspace>} */ (fetchJson('/api/catalog'))
            .then((ws) => { state.workspaceId = ws.id; })
            .catch(() => { /* The filters still work; this visit does not save them. */ })
            .then(finish);
        }
        return restorePersisted().then(finish);
      });
    },
    snapshot() {
      return clone({root: appliedRoot(), muted: state.muted, visual: state.visual});
    },
    restore(saved) {
      cancelQuickSearchTimer();
      clearTimeout(editDebounce ?? undefined);
      clearUnappliedQuickSearchText();
      snapshots = [];
      $('.vf-toast').hidden = true;
      scopeExplicit = false;
      state.root = clone(saved.root);
      state.visual = clone(saved.visual);
      state.muted = saved.muted;
      state.visualInfo = null;
      state.wouldMatch = null;
      syncQuickSearchInput(true);
      render();
      if (state.muted) refreshWouldMatch();
    },
    linkedFilters,
    getMediaType,
    setVideoTotal(total) {
      state.videoTotal = total;
      if (state.ready) renderTotal();
    },
    getRules() { return effectiveRules(); },
    // Settings renders the same sentence for a stored shortcut that the bar
    // will put on its chip, so what you configure is what you will read.
    // Operator wording, shared with Settings so both name an op the same way.
    opLabels() { return { ...OP_LABELS }; },
    describeRule(rule, fields) {
      const previous = state.fields;
      if (fields) state.fields = fields;
      try { return describeNode(rule, true); }
      finally { state.fields = previous; }
    },
    // The words the bar puts on a chip for this rule, for a page that draws
    // chips for rules it keeps outside the bar. Before the field list has
    // loaded only the panel's presets have words.
    chipLabel(rule) { return state.fields ? describeNode(rule) : presetLabelFor(rule) || ''; },
    getVisual() {
      // Pause disables the visual clause with the rest of the user filters.
      return (state.muted || !state.visual) ? null : clone(state.visual);
    },
    setVisualInfo(info) {
      state.visualInfo = info || null;
      if (state.ready) renderLight();
    },
    visualSearch(text) { applyVisualSearch(text); },
    loadExpression(rules, visual, opts) {
      // Open a saved Collection into the bar as editable chips. Accepts the
      // stored rules JSON (legacy flat list or grouped tree) and the
      // visual_json clause; both become live, editable state.
      //
      // The default 'expressionLoaded' reason lets pages preserve the photo
      // anchor — a selected member of the opened collection should stay in
      // place. Membership-refresh callers (a keyword/tag change while the
      // collection is open) pass ``{ reason: 'expressionRefreshed' }`` so
      // the anchor is NOT preserved: the selected photo may have just left
      // the collection, and loadUntilPhotoRendered would then page through
      // the whole refreshed set looking for it.
      let root = /** @type {FilterGroup} */ ({ mode: 'all', rules: [] });
      if (Array.isArray(rules)) root = { mode: 'all', rules: clone(rules) };
      else if (isGroup(rules)) root = clone(rules);
      // Legacy default collections use the {"field": "all"} sentinel (no
      // condition) — opening one is simply "show everything", not a chip.
      root.rules = root.rules.filter((r) => !(r && r.field === 'all'));
      const reason = (opts && opts.reason) || 'expressionLoaded';
      // A pending debounce from just-typed text would fire after the load
      // and overwrite the collection's expression.
      cancelQuickSearchTimer();
      clearUnappliedQuickSearchText();
      mutate(() => {
        state.root = root;
        state.mediaType = 'all';
        state.muted = false;
        state.visual = (
          visual && typeof visual.prompt === 'string' && visual.prompt
        ) ? { prompt: visual.prompt,
              strength: ['broad', 'balanced', 'strict'].includes(visual.strength)
                ? visual.strength : 'balanced' }
          : null;
        state.visualInfo = null;
        // See mutate()'s noPersist note: opening a
        // saved collection should not snapshot its expanded rule list
        // (e.g. a huge photo_ids array from a manual collection) into
        // catalog_settings.ui_state.
      }, { reason, noPersist: true });
    },
    getUserRules() { return userRules(); },
    addRule(field, op, value) {
      const rule = makeRule(field, op, value);
      const existing = state.root.rules.filter((n) => !isGroup(n) && n.field === field);
      const removing = existing.length === 1 && JSON.stringify(existing[0]) === JSON.stringify(rule);
      mutate(() => {
        // Toggle off when the sole existing rule of this field is
        // identical (sidebar keyword clicks re-toggle to clear).
        if (removing) {
          state.root.rules = state.root.rules.filter((n) => n !== existing[0]);
          return;
        }
        // Otherwise replace ALL same-field root leaves. Legacy deep
        // links can install more than one rule per field (e.g.
        // ?date_from=…&date_to=… → two `timestamp` rules), and
        // replacing only the first would leave the stale bound behind
        // — a calendar day pick would then compose "day X" with the
        // leftover ">= date_from" and silently show wrong results.
        state.root.rules = state.root.rules.filter((n) => isGroup(n) || n.field !== field);
        state.root.rules.unshift(rule);
      }, { reason: removing ? 'filterRemoved' : undefined });
    },
    selectPhotoGroup(photoIds, label) {
      if (!Array.isArray(photoIds) || !photoIds.length) return;
      mutate(() => {
        const rule = { field: 'photo_ids', op: 'in', value: photoIds.slice(), value_label: label };
        // Strip every ``photo_ids``/``burst_id``/``duplicate_group`` leaf
        // from the whole tree. A nested identity leaf (saved advanced
        // group, say) would otherwise intersect its disjoint old
        // membership with the new rule and empty the grid instead of
        // switching to the selected group.
        // ``rulesWithoutFields`` also prunes groups left empty by the
        // strip, so a nested empty ``any`` cannot compile to false and
        // AND-collapse the grid when the new rule is appended.
        const stripped = rulesWithoutFields(state.root, ['photo_ids', 'burst_id', 'duplicate_group']);
        if (stripped.mode === 'all') {
          stripped.rules.push(rule);
          state.root = stripped;
        } else {
          state.root = { mode: 'all', rules: [stripped, rule] };
        }
        state.muted = false;
      });
    },
    quickSearch(text) { applyQuickSearch(text); },
    removeField(field, opts) {
      // Remove ALL matching root leaves — legacy `?date_from=…&date_to=…`
      // and other multi-rule param combinations can install more than
      // one leaf per field. Returns true when a rule was actually
      // removed (and onChange fired) so callers that were relying on the
      // reload — e.g. filterByFolder handing off after dropping a
      // sidebar-installed keyword rule — can fall back to their own
      // reload when this is a no-op.
      const hasMatch = state.root.rules.some((n) => !isGroup(n) && n.field === field);
      if (!hasMatch) return false;
      // A caller changing page scope can override the removal reason so
      // its new view does not inherit the old view's selected photo.
      mutate(() => {
        state.root.rules = state.root.rules.filter((n) => isGroup(n) || n.field !== field);
      }, { reason: (opts && opts.reason) || 'filterRemoved' });
      return true;
    },
    hasFilters() { return hasAppliedFilters(); },
    // Can one of the named in-grid mutations ("keyword", "prediction",
    // "wildlife_excluded") change which photos this expression matches?
    // Pages ask before re-running a query behind the user's back: reloading
    // costs them their place in the grid, so a rating filter must not be
    // reloaded because a keyword was added. The answer comes from the field
    // registry's `changed_by`, which is declared per field in
    // vireo/filter_fields.py, so the two cannot drift.
    dependsOnMutation(mutations) {
      const kinds = Array.isArray(mutations) ? mutations : [mutations];
      /** @type {(node: FilterRule) => boolean} */
      const affected = (node) => {
        if (isGroup(node)) return (node.rules || []).some(affected);
        if (!node || !node.field) return false;
        const spec = state.fields && state.fields?.[node.field];
        // A field the registry cannot describe — `keyword_identity`, a rule
        // saved by a newer build — might depend on anything. Re-running the
        // query is the answer that cannot show a stale grid.
        if (!spec) return true;
        const changedBy = spec.changed_by || [];
        return kinds.some((kind) => changedBy.indexOf(kind) !== -1);
      };
      return affected(appliedRoot());
    },
    // Wipe restored/current filters without firing onChange. Used when the
    // page detects a deep-link (e.g. plain collection view) that must
    // ignore whatever was persisted — the alternative (applying then
    // dropping them on the first filter interaction) briefly paints the
    // wrong photo set and desyncs chips from the visible grid.
    clearAll(silent) {
      cancelQuickSearchTimer();
      clearUnappliedQuickSearchText();
      if (silent) {
        resetFilters();
        schedulePersist();
        if (state.ready) render();
        return;
      }
      if (!hasUserFilters() && !state.muted) {
        clearUnappliedQuickSearchText();
        return;
      }
      mutate(resetFilters, { reason: 'filtersCleared' });
    },
    isReady() { return !!state.ready && !!state.fields; },
    isMuted() { return state.muted; },
    setScopeLabel(label) {
      state.scopeLabel = label;
      if (state.ready) renderChips();
    },
    setShortcutContext(tool, fields) {
      shortcutTool = tool;
      placeShortcuts(tool);
      state.hiddenMissingFields = fields.slice();
      if (state.ready) {
        renderQuick();
        renderChips();
      }
    },
    setResultTotal(total) {
      state.resultTotal = total;
      if (!state.ready) return;  // painted by renderTotal() once init finishes
      renderTotal();
    },
    refresh() { if (state.ready) render(); },
  };
})();
