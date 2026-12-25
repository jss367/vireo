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

/** @param {Rule} rule @returns {string} */
export function describe(rule) {
  if (rule.rules) {
    const mode = rule.mode === 'any' ? 'Any' : rule.mode === 'none' ? 'None' : 'All';
    return mode + ' (' + rule.rules.map(describe).join(', ') + ')';
  }
  if (rule.field === 'top_predicted_species') return 'Top predicted species is ' + rule.value;
  if (rule.field === 'photo_ids') return rule.value.length + ' specific photos';
  if (rule.field === 'metadata' && rule.op === 'contains') return 'Exact text · ' + rule.value;
  const preset = shortcuts.find(([,s])=>s.field === rule.field && s.op === rule.op && s.value === rule.value);
  return preset?.[0] || [rule.field.replaceAll('_',' '),rule.op,String(rule.value)].filter(Boolean).join(' ');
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
