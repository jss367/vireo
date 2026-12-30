import {sourceName} from './map-filters.js';
import {dateLabel,taxonChip} from './shared.js';

/** @typedef {Record<string, any>} Rule */

/** @param {number} count */
function specificPhotos(count) {
  return count.toLocaleString() + (count === 1 ? ' specific photo' : ' specific photos');
}

// Highlights and Life List group photos by their species tags. A filter for
// photos missing a species tag empties Life List and leaves Highlights only
// the tags above or below species rank; one for photos missing a place tag
// is a tagging chore, not a way to choose photos. Those tabs offer neither.
const TAG_GROUPED_TOOLS = new Set(['highlights','life-list']);
const MISSING_TAG_FIELDS = ['has_species','has_location_keyword'];

/** @param {Rule} rule */
function missingTag(rule) {
  return MISSING_TAG_FIELDS.includes(rule.field) && rule.op === 'is' && [false,0,'0'].includes(rule.value);
}

// Rules the Library adds itself. The filter bar has no field for most of them,
// so their words are written here. A rule made from a named row carries that
// name in `label`; the stored value is an identity no user has seen.
/** @type {Record<string, (rule:Rule) => string|undefined>} */
const leaves = {
  library_media: rule => rule.value === 'photos' ? 'Photos only' : 'Videos only',
  available_photos: () => 'Hide offline photos',
  top_predicted_species: rule => 'Top predicted species is ' + rule.value,
  // A review set opens under its own name.
  photo_ids: rule => {
    const count = Array.isArray(rule.value) ? rule.value.length : 0;
    return rule.value_label ? rule.value_label + ' (' + count.toLocaleString() + ')' : specificPhotos(count);
  },
  metadata: rule => rule.op === 'contains' ? 'Exact text: ' + rule.value
    : rule.op === 'not_contains' ? 'Without the text: ' + rule.value : undefined,
  capture_period: rule => chipLabel('dates', {id:rule.value, op:rule.op}),
  keyword_identity: rule => rule.label ? 'Keyword: ' + rule.label : 'Keyword filter',
  species_branch: rule => chipLabel('species', {id:rule.value, op:rule.op}, rule.label),
  place_branch: rule => chipLabel('places', {id:rule.value, op:rule.op}, rule.label),
  direct_folder: rule => chipLabel('folders', {id:rule.value, op:rule.op}, rule.label),
};

/** @param {Rule} rule */
function fieldWords(rule) {
  // The filter bar words a rule here as it words its own chips, so a rule
  // reads the same inside the bar and outside it. For a field outside the
  // bar's list it returns the raw field name, which is replaced below.
  const text = bar.chipLabel(/** @type {FilterRule} */ (rule));
  if (text && text.split(/[ :]/)[0] !== rule.field) return text;
  const name = rule.field.replaceAll('_', ' ');
  const value = rule.value === true ? 'yes' : rule.value === false ? 'no' : rule.value;
  return [name.charAt(0).toUpperCase() + name.slice(1), bar.opLabels()[rule.op] || rule.op,
    value == null ? '' : String(value)].filter(Boolean).join(' ');
}

// Offer the filters that mean something in this tab among the Filters
// panel's quick filters. A filter already in force keeps its chip and its
// button either way.
/** @param {string} tool */
export function showFilters(tool) {
  bar.setShortcutContext(tool, TAG_GROUPED_TOOLS.has(tool) ? MISSING_TAG_FIELDS : []);
}

// The leaves every photo in the view must match. The bar stores a quick
// filter as a one-rule "any" group, which requires its rule too.
/** @param {Rule[]} rules @returns {Rule[]} */
function required(rules) {
  return rules.flatMap(rule => !Array.isArray(rule.rules) ? [rule]
    : (rule.mode ?? 'all') === 'all' || (rule.mode === 'any' && rule.rules.length === 1)
      ? required(rule.rules) : []);
}

// The sentence a tag-grouped tab shows while a "Missing species" filter
// narrows every photo in the view, so an empty or thin page has its reason.
/** @param {string} tool @param {Rule} view @returns {string} */
export function missingTagNote(tool, view) {
  if (!TAG_GROUPED_TOOLS.has(tool)) return '';
  if (!required(fields(view)).some(rule => rule.field === 'has_species' && missingTag(rule))) return '';
  return tool === 'life-list'
    ? '“Missing species” is on. Life List counts only species-rank tags, which that filter excludes.'
    : '“Missing species” is on, so only tags above or below species rank, such as a genus, appear here.';
}

/** @param {Rule} rule @returns {string} */
export function describe(rule) {
  if (rule.rules) {
    const source = sourceName(rule);
    if (source) return 'Coordinates: ' + source;
    if (rule.rules.length === 1 && rule.mode !== 'none') return describe(rule.rules[0]);
    const mode = rule.mode === 'any' ? 'Any of' : rule.mode === 'none' ? 'None of' : 'All of';
    return mode + ' (' + rule.rules.map(describe).join(', ') + ')';
  }
  return leaves[rule.field]?.(rule) || fieldWords(rule);
}

/** @type {Record<string, string>} */
const sections = {places:'Place', dates:'Date', folders:'Folder', trips:'Trip',
  imports:'Import', cameras:'Camera', lenses:'Lens'};

/**
 * The words on the chip for one sidebar choice. `label` is the chosen row's
 * name, which is unknown until its section has loaded; a date names itself.
 * @param {string} section @param {{id:unknown, op:string}} choice @param {string} [label]
 */
export function chipLabel(section, choice, label) {
  if (section === 'species') return taxonChip(choice.op,label);
  const name = sections[section] || 'View';
  if (section === 'dates') {
    const text = dateLabel(/** @type {{id:string, op:string}} */ (choice));
    if (choice.op === 'days') return 'Dates: ' + text;
    if (choice.op === 'range') return 'Dates: ' + text.replace(/^(From|Through) /, word => word.toLowerCase());
    return choice.id === 'none' ? text : 'Date: ' + text;
  }
  if (!label) return name + ' filter';
  // "No place tag" already says what it filters.
  if (choice.op === 'unassigned') return label;
  if (section === 'folders' && Array.isArray(choice.id) && choice.id.length > 1) return 'Folders: ' + label;
  return name + ': ' + label;
}

// A library view can also contain imported collection expressions and
// sidebar refinements. Keep them outside the editable group, so Clear and
// Pause in the filter bar never discard those constraints.
const bar = window.VireoFilter;

/** @param {Rule} view */
function fields(view) {
  return Array.isArray(view.rules) ? view.rules : view.rules ? [view.rules] : [];
}

/** @param {Rule} view */
export function barIndex(view) {
  return fields(view).findIndex(rule => rule._library_filters === true && Array.isArray(rule.rules));
}

// Only the bar's rules are covered by the field registry. Other constraints
// (including a saved collection) may have their own keyword dependencies.
/** @param {Rule} view */
export function independentOfKeywords(view) {
  return view.source.kind === 'library' && !view.visual && !Object.keys(view.choices).length &&
    fields(view).every(rule => rule._library_filters === true) &&
    bar.isReady() && !bar.dependsOnMutation('keyword');
}

/** @param {Rule} view @param {FilterSnapshot} filters */
function apply(view, {root, visual, muted}) {
  const rules = fields(view).slice();
  const index = barIndex(view);
  if (index !== -1) rules.splice(index, 1);
  if (!muted && root.rules.length) rules.push({...root, _library_filters:true});
  if (rules.length) view.rules = rules;
  else delete view.rules;
  if (!muted && visual) view.visual = visual;
  else delete view.visual;
}

/** @param {()=>Rule} current @param {(reason:string|null)=>void} changed */
export function initBar(current, changed) {
  const host = /** @type {HTMLElement} */ (document.getElementById('vireoFilterBar'));
  const input = /** @type {HTMLInputElement} */ (host.querySelector('.vf-search input'));
  input.id = 'findPhotos';
  // Saving and switching tools must include the Library scope too.
  host.querySelectorAll('.vf-save-collection,.vf-save-modal,.vf-save-backdrop,.vf-handoff-wrap')
    .forEach(element => element.remove());
  return bar.init({
    root:host, page:'browse',
    viewScope(root, visual) {
      const scope = structuredClone(current());
      apply(scope.view, {root, visual, muted:false});
      return scope;
    },
    onChange({reason}) {
      apply(current().view, bar.snapshot());
      changed(reason);
    },
  });
}

/** @param {Rule} view @param {FilterSnapshot} [paused] */
export function restoreBar(view, paused) {
  const group = fields(view)[barIndex(view)];
  bar.restore(paused || {
    root:group ? {mode:group.mode, rules:group.rules} : {mode:'all', rules:[]},
    visual:view.visual || null, muted:false,
  });
}

export function pausedBar() {
  return bar.isMuted() ? bar.snapshot() : undefined;
}
