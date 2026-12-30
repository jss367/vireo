import {button, entry, node} from './controls.js';
import {placeSearch} from './place-search.js';
import {placeEditor, request} from './shared.js';

/** @typedef {KeywordRecord & {type:string, count:number, parent?:string}} Tag */
/** @typedef {{name:string, change:Record<string,unknown>}} Choice */
/** @typedef {{keywords:Tag[], count:number, unlocated:number}} Selection */
/** @typedef {(action:string, body:Record<string,unknown>, confirmation?:VireoConfirmOptions)=>Promise<void>} Save */

const groups = new Map([
  ['taxonomy','Taxa'], ['individual','Individuals'], ['genre','Genres'], ['general','Keywords'],
]);

/** @param {Selection} data @param {Save} save @param {Tag} tag */
function tagRow(data, save, tag) {
  const row = node('div', '', 'li-tag');
  row.setAttribute('role','group');
  row.setAttribute('aria-label',tag.name);
  const label = node('div');
  label.append(node('span', tag.name), node('small', tag.count === data.count
    ? (data.count === 1 ? 'On this photo' : 'On all ' + data.count)
    : 'On ' + tag.count + ' of ' + data.count));
  row.append(label);
  const missing = data.count - tag.count;
  if (tag.type === 'location') {
    const pinned = tag.latitude != null && tag.longitude != null;
    if (tag.latitude != null && tag.longitude != null) {
      label.append(node('small', 'Place pin · ' + tag.latitude.toFixed(5) + ', ' + tag.longitude.toFixed(5) +
        (tag.accuracy_m ? ' · ±' + tag.accuracy_m.toLocaleString() + ' m' : '')));
    }
    const pin = button(pinned ? 'Edit place pin…' : 'Set place pin…', async () => {
      const editor = await placeEditor();
      if (row.isConnected) editor.editPoint(tag, () => document.dispatchEvent(new Event('photo:metadatachanged')));
    });
    label.append(pin);
    if (data.unlocated) {
      const fill = button('Fill ' + data.unlocated, () => save('location', {keyword_id:tag.id, only_unlocated:true}));
      fill.title = 'Assign ' + tag.name + ' only to photos with no location';
      row.append(fill);
    }
  } else if (missing) {
    row.append(button('Add to ' + missing, () => save('keyword', {keyword_id:tag.id})));
  }
  const count = tag.count === 1 ? '1 photo' : tag.count + ' photos';
  const remove = button('×', () => save('keyword-remove', {keyword_id:tag.id}, {
    title:'Remove “' + tag.name + '” from ' + count + '?',
    message:'Only selected photos with this tag will change.',confirmLabel:'Remove',danger:true,
  }), 'li-remove');
  remove.title = 'Remove ' + tag.name + ' from ' + count;
  remove.setAttribute('aria-label',remove.title);
  row.append(remove);
  return row;
}

/** @param {Tag} tag */
function describe(tag) {
  const kind = tag.type === 'location' ? 'Location' : tag.type === 'taxonomy' ? 'Taxon' : groups.get(tag.type);
  return [tag.name, tag.parent, kind].filter(Boolean).join(' · ');
}

// A saved place can share its name with a different place. Keep the chosen
// identity until the user edits the text again.
/** @param {HTMLInputElement} input @param {boolean} place @param {AbortSignal} signal */
function suggestions(input, place, signal) {
  const list = node('div','','li-choices');
  /** @type {Promise<Choice>|undefined} */ let chosen;
  /** @type {Promise<Tag[]>|undefined} */ let matches;
  let timer = 0;
  // Counts edits and picks. Two places can share a name, so the text alone
  // cannot show that a waiting submission is out of date.
  let revision = 0;
  const google = place ? placeSearch(input,choice => {
    revision++;
    clearTimeout(timer);
    list.replaceChildren();
    chosen = choice;
    // After a failed load, Set uses the text in the field again.
    choice.catch(() => { if (chosen === choice) chosen = undefined; });
  },signal) : undefined;
  signal.addEventListener('abort',() => clearTimeout(timer),{once:true});
  /** @returns {Promise<Tag[]>} */
  function lookup() {
    const query = new URLSearchParams({q:input.value.trim(),type:place ? 'location' : 'keyword'});
    return matches ??= request('library/keyword-choices?' + query, undefined, signal);
  }
  function show() {
    const pending = lookup();
    pending.then(tags => {
      if (signal.aborted || pending !== matches || chosen) return;
      list.replaceChildren();
      for (const tag of tags) list.append(button(describe(tag), () => choose(tag)));
    }).catch(() => {
      if (signal.aborted || pending !== matches) return;
      matches = undefined;
      list.textContent = 'Could not load saved tags. Try typing again.';
    });
  }
  /** @param {Tag} tag @returns {Choice} */
  function saved(tag) { return {name:tag.name, change:{keyword_id:tag.id}}; }
  /** @param {Tag} tag */
  function choose(tag) {
    revision++;
    chosen = Promise.resolve(saved(tag));
    google?.reset();
    input.value = tag.name;
    list.replaceChildren();
    input.focus();
  }
  input.addEventListener('input', () => {
    revision++;
    chosen = undefined;
    list.replaceChildren();
    clearTimeout(timer);
    matches = undefined;
    google?.reset();
    if (!input.value.trim()) return;
    timer = window.setTimeout(show,150);
    google?.offer();
  });
  input.addEventListener('keydown', event => {
    if (event.key === 'Escape') {
      clearTimeout(timer);
      matches = undefined;
      list.replaceChildren();
      if (!chosen) google?.reset();
    }
    const first = list.querySelector('button') || google?.panel.querySelector('button');
    if (event.key === 'ArrowDown' && first) {
      event.preventDefault();
      first.focus();
    }
  });
  /** @returns {Promise<Choice|undefined>} */
  async function exact() {
    if (chosen) return chosen;
    clearTimeout(timer);
    if (!matches) show();
    const same = (await lookup()).filter(tag => tag.name.toLowerCase() === input.value.trim().toLowerCase());
    if (same.length > 1) throw new Error('Several tags have this name. Choose one from the suggestions.');
    return same[0] && saved(same[0]);
  }
  return {lists:google ? [list,google.panel] : [list], exact, revision:() => revision};
}

/** @param {Selection} data @param {Save} save @param {AbortSignal} signal @param {boolean} place */
export function addForm(data, save, signal, place) {
  const form = node('form','','li-add');
  const input = entry(place ? 'Add location' : 'Add keyword');
  input.required = true;
  input.autocomplete = 'off';
  const choices = suggestions(input, place, signal);
  const apply = node('button',place ? (data.count === 1 ? 'Set' : 'Set on all') : 'Add','lv-primary');
  const fill = node('button','Fill ' + data.unlocated + ' missing');
  const error = node('small');
  error.setAttribute('role','alert');
  form.append(input,apply);
  if (place && data.unlocated && data.unlocated < data.count) form.append(fill);
  form.append(...choices.lists,error);

  /** @param {boolean} missing */
  async function submit(missing) {
    const name = input.value.trim();
    if (!name) return;
    const revision = choices.revision();
    const choice = await choices.exact();
    if (signal.aborted || choices.revision() !== revision) return;
    const body = choice?.change || {name};
    if (!place) return save('keyword',body);
    const replace = data.count - data.unlocated;
    return save(choice ? 'location' : 'location/text',missing ? {...body,only_unlocated:true} : body,
      !missing && replace ? {
        title:'Set “' + (choice?.name || name) + '” on ' + (data.count === 1 ? 'this photo' : 'all ' + data.count + ' photos') + '?',
        message:(replace === 1 ? '1 photo has' : replace + ' photos have') +
          ' an assigned location. Any different location will be replaced.',
        confirmLabel:'Set location',
      } : undefined);
  }
  form.addEventListener('submit', event => {
    event.preventDefault();
    error.textContent = '';
    submit(event.submitter === fill).catch(e => { error.textContent = e.message; });
  });
  return form;
}

/** @param {HTMLElement} body @param {Selection} data @param {Save} save @param {AbortSignal} signal
 * @param {HTMLElement|null} position */
export function tagControls(body, data, save, signal, position) {
  const places = data.keywords.filter(tag => tag.type === 'location');
  body.append(node('h3','Location'));
  if (data.unlocated) body.append(node('small',data.count === 1 ? 'No location assigned' :
    'No location assigned on ' + data.unlocated + ' of ' + data.count));
  body.append(addForm(data,save,signal,true));
  for (const tag of places) body.append(tagRow(data, save, tag));
  if (position) body.append(position);
  body.append(node('h3','Keywords'),addForm(data,save,signal,false));
  if (data.keywords.length === places.length) body.append(node('small','No other keywords assigned.'));
  for (const [kind,title] of groups) {
    const tags = data.keywords.filter(tag => tag.type === kind);
    if (!tags.length) continue;
    body.append(node('h4',title));
    for (const tag of tags) body.append(tagRow(data, save, tag));
  }
}
