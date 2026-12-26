import {dateLabel} from './shared.js';

/** @typedef {Record<string, any>} Rule */

/** @type {[string, Rule][]} */
const shortcuts = [
  ['Picked', {field:'flag',op:'is',value:'flagged'}],
  ['Exclude rejected', {field:'flag',op:'is not',value:'rejected'}],
  ['Unrated', {field:'rating',op:'equals',value:0}],
  ['Three stars and up', {field:'rating',op:'>=',value:3}],
  ['Four stars and up', {field:'rating',op:'>=',value:4}],
  ['Five stars', {field:'rating',op:'>=',value:5}],
  ['With GPS', {field:'has_gps',op:'is',value:true}],
  ['Missing GPS', {field:'has_gps',op:'is',value:false}],
  ['With a place tag', {field:'has_location_keyword',op:'is',value:true}],
  ['Missing place tag', {field:'has_location_keyword',op:'is',value:false}],
  ['Exported', {field:'has_exports',op:'is',value:true}],
  ['Not yet exported', {field:'has_exports',op:'is',value:false}],
  ['Edited', {field:'has_edits',op:'is',value:true}],
  ['Rejected', {field:'flag',op:'is',value:'rejected'}],
  ['Missing species', {field:'has_species',op:'is',value:false}],
  ['Not yet edited', {field:'has_edits',op:'is',value:false}],
];

/** @param {HTMLSelectElement} field @param {(rule:Rule)=>void} apply */
export function initFilters(field,apply) {
  shortcuts.forEach(([label],i)=>field.add(new Option(label,String(i))));
  field.addEventListener('change',()=>{
    if (!field.value) return;
    const option = shortcuts[Number(field.value)];
    field.value = '';
    if (option) apply(option[1]);
  });
}

/** @param {number} count */
function specificPhotos(count) {
  return count.toLocaleString() + (count === 1 ? ' specific photo' : ' specific photos');
}

// Rules the Library adds itself. The filter bar has no field for most of them,
// so their words are written here. A rule made from a named row carries that
// name in `label`; the stored value is an identity no user has seen.
/** @type {Record<string, (rule:Rule) => string|undefined>} */
const leaves = {
  top_predicted_species: rule => 'Top predicted species is ' + rule.value,
  photo_ids: rule => specificPhotos(Array.isArray(rule.value) ? rule.value.length : 0),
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
  // The filter bar words every field in its own list. For a field outside
  // that list it returns the raw field name, which is replaced below.
  if (bar.isReady()) {
    const text = bar.describeRule(/** @type {FilterRule} */ (rule));
    if (text.split(/[ :]/)[0] !== rule.field) return text;
  }
  const name = rule.field.replaceAll('_', ' ');
  const value = rule.value === true ? 'yes' : rule.value === false ? 'no' : rule.value;
  return [name.charAt(0).toUpperCase() + name.slice(1), bar.opLabels()[rule.op] || rule.op,
    value == null ? '' : String(value)].filter(Boolean).join(' ');
}

/** @param {Rule} rule @returns {string} */
export function describe(rule) {
  if (rule.rules) {
    if (rule.rules.length === 1 && rule.mode !== 'none') return describe(rule.rules[0]);
    const mode = rule.mode === 'any' ? 'Any of' : rule.mode === 'none' ? 'None of' : 'All of';
    return mode + ' (' + rule.rules.map(describe).join(', ') + ')';
  }
  const preset = shortcuts.find(([,s])=>s.field === rule.field && s.op === rule.op && s.value === rule.value);
  return preset?.[0] || leaves[rule.field]?.(rule) || fieldWords(rule);
}

/** @type {Record<string, string>} */
const sections = {species:'Species', places:'Place', dates:'Date', folders:'Folder', trips:'Trip',
  imports:'Import', cameras:'Camera', lenses:'Lens'};

/**
 * The words on the chip for one sidebar choice. `label` is the chosen row's
 * name, which is unknown until its section has loaded; a date names itself.
 * @param {string} section @param {{id:unknown, op:string}} choice @param {string} [label]
 */
export function chipLabel(section, choice, label) {
  const name = sections[section] || 'View';
  if (section === 'dates') {
    const text = dateLabel(/** @type {{id:string, op:string}} */ (choice));
    if (choice.op === 'days') return 'Dates: ' + text;
    if (choice.op === 'range') return 'Dates: ' + text.replace(/^(From|Through) /, word => word.toLowerCase());
    return choice.id === 'none' ? text : 'Date: ' + text;
  }
  if (!label) return name + ' filter';
  // "No place tag" and "No identification" already say what they filter.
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
