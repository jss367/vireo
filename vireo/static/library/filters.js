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
  ['Edited', {field:'has_edits',op:'is',value:true}],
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
  if (rule.field === 'photo_ids') return rule.value.length + ' specific photos';
  if (rule.field === 'metadata') return 'Search · ' + rule.value;
  const preset = shortcuts.find(([,s])=>s.field === rule.field && s.op === rule.op && s.value === rule.value);
  return preset?.[0] || [rule.field.replaceAll('_',' '),rule.op,String(rule.value)].filter(Boolean).join(' ');
}
