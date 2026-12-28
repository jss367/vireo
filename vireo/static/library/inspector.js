import {button, el, failure, node, select} from './controls.js';
import {confirmInPage, request} from './shared.js';
import {keepPosition} from './scroll.js';
import {layoutPanels} from './sidebar.js';
import {detailedGrid,evidence} from './photo-tools.js';
import {tagControls} from './inspector-tags.js';
import {gpsPanel,placeSuggestion} from './inspector-gps.js';
import {fileDetails} from './metadata.js';

/** @typedef {Record<string, any>} Data */
/** @typedef {import('./inspector-tags.js').Selection & {editable:boolean, revision:string, photo:Data|null, gps:LibraryGps|null,
 *  ratings:number[], flags:string[], colors:string[], wildlife_excluded:number}} Metadata */
/** @typedef {import('./inspector-tags.js').Save} Save */

const pane = el('libraryInspector');
const title = el('inspectorTitle');
const body = el('inspectorBody');
const toggle = el('toggleInspector');
const wide = matchMedia('(min-width: 1050px)');
const preference = 'vireo.library.inspectorOpen';

/**
 * How much of the view visual search can reach. A photo can be found by
 * description once the Classify stage has stored its features for the active
 * model. `line` goes in the count line and `stat` in the Inspector.
 * @param {Data} result @returns {{line:string, stat?:[string, number]}}
 */
export function visualSearchStatus(result) {
  if (result.coverage) {
    const {indexed, candidates} = result.coverage;
    return {line:'visual search compared ' + indexed.toLocaleString() + ' of ' + photos(candidates),
      stat:['Compared by visual search', indexed]};
  }
  if (!result.model) return {line:'visual search unavailable: no active model'};
  if (!result.visual_search) return {line:'visual search unavailable: the active model cannot search by description'};
  return {line:result.indexed.toLocaleString() + ' of ' + result.total.toLocaleString() + ' ready for visual search',
    stat:['Ready for visual search', result.indexed]};
}
/** @param {number} n */
function photos(n) { return n.toLocaleString() + (n === 1 ? ' photo' : ' photos'); }

/** @param {Data} result */
function summary(result) {
  title.textContent = 'Current view';
  const counts = node('dl');
  function stat(/** @type {string} */ name, /** @type {number} */ count) {
    counts.append(node('dt',name), node('dd',count.toLocaleString()));
  }
  stat('Photos',result.total);
  stat('Available',result.available);
  stat('Offline',result.offline);
  const visual = visualSearchStatus(result).stat;
  if (visual) stat(...visual);
  body.append(node('strong',el('navPhotoView').title || result.source),counts);
  if (result.total) body.append(node('p','Click a photo to see its details here. Double-click to open it.'),
    node('small','Use the checkboxes to add or remove photos. Shift-click to select a range.'));
}

/** @param {Data} scope @param {AbortSignal} signal */
async function viewTags(scope, signal) {
  try {
    const {tags} = await request('library/inspector',{...scope,summary:true},signal);
    if (signal.aborted) return;
    const limit = 5;
    for (const [type,label] of [['taxonomy','species'],['location','locations']]) {
      const rows = tags.filter((/** @type {Data} */ tag) => tag.type === type);
      if (!rows.length) continue;
      const counts = node('dl');
      counts.id = 'inspector-' + type;
      body.append(node('h3','Top ' + label),counts);
      let expanded = false;
      const more = button('Show all',() => {
        expanded = !expanded;
        render();
      },'li-show-tags');
      more.setAttribute('aria-controls',counts.id);
      function render() {
        counts.replaceChildren();
        for (const tag of expanded ? rows : rows.slice(0,limit)) {
          counts.append(node('dt',tag.name),node('dd',tag.total.toLocaleString()));
        }
        more.textContent = expanded ? 'Show less' : 'Show all';
        more.setAttribute('aria-label',more.textContent + ' ' + label);
        more.setAttribute('aria-expanded',String(expanded));
      }
      render();
      if (rows.length > limit) body.append(more);
    }
  } catch {
    if (signal.aborted) return;
    const message = node('p','Could not load keyword counts. ');
    message.append(button('Retry',() => {
      message.remove();
      void viewTags(scope,signal);
    }));
    body.append(message);
  }
}

/** @param {HTMLElement} parent @param {Metadata} data @param {Save} save */
function reviewControls(parent, data, save) {
  const row = node('div','','li-review');
  /** @param {string} name @param {string} action @param {string[][]} options @param {(string|number)[]} values */
  function control(name, action, options, values) {
    const label = node('label',name);
    const field = select(name,options);
    if (values.length > 1) {
      const mixed = new Option('Mixed','mixed');
      mixed.disabled = true;
      field.add(mixed);
    }
    const initial = values.length > 1 ? 'mixed' : String(values[0]);
    field.value = initial;
    field.addEventListener('change', () => {
      const value = field.value;
      field.value = initial;
      void save(action, action === 'color_label' ? {color:value || null} :
        {[action]:action === 'rating' ? Number(value) : value});
    });
    label.append(field);
    row.append(label);
  }
  control('Rating','rating',Array.from({length:6},(_,n) => [String(n),n ? n + ' ★' : 'None']), data.ratings);
  control('Flag','flag',[['none','None'],['flagged','Pick'],['rejected','Reject']],data.flags);
  control('Color','color_label',[['','None'],['red','Red'],['yellow','Yellow'],['green','Green'],
    ['blue','Blue'],['purple','Purple']],data.colors);
  parent.append(row);
  const excluded = data.wildlife_excluded;
  const mixed = excluded > 0 && excluded < data.count;
  const wildlife = node('div','','li-wildlife');
  const choices = node('div','','lv-tools');
  const label = node('label');
  const skip = node('input');
  skip.type = 'checkbox';
  skip.checked = excluded === data.count;
  skip.indeterminate = mixed;
  skip.setAttribute('aria-describedby','wildlifeDescription');
  skip.addEventListener('change', () => void save('wildlife-excluded',{excluded:skip.checked}));
  label.append(skip,' No wildlife');
  choices.append(label);
  if (mixed) choices.append(button('Include all',() => save('wildlife-excluded',{excluded:false})));
  const status = node('small',mixed
    ? 'Mixed · ' + excluded.toLocaleString() + ' of ' + data.count.toLocaleString() + ' excluded from wildlife detection and classification.'
    : (excluded ? 'Excluded from' : 'Included in') + ' wildlife detection and classification.');
  status.id = 'wildlifeDescription';
  wildlife.append(choices,status);
  parent.append(wildlife);
}

/** @param {Metadata} data @param {Save} save @param {AbortSignal} signal @param {Data} scope */
function showMetadata(data, save, signal, scope) {
  body.replaceChildren();
  const photo = data.photo;
  if (photo) {
    const info = node('div','','li-photo');
    info.append(node('strong',photo.filename));
    if (photo.timestamp) info.append(node('small',window.VireoTime.captureDateTime(photo.timestamp)));
    body.append(info);
  }
  if (!data.editable) body.append(node('p','Read only. Some selected photos are offline or have pending transfers.'));
  const editor = node('fieldset');
  editor.disabled = !data.editable;
  reviewControls(editor,data,save);
  tagControls(editor,data,save,signal,photo ? gpsPanel(scope,photo.id,data.gps,signal) : null);
  if (data.unlocated && data.gps?.source === 'camera') editor.append(placeSuggestion(data.gps,signal,save));
  body.append(editor);
  if (photo) body.append(
    button('Species evidence and predictions…',()=>evidence(scope,photo.id)),
    button('More place tools in detailed grid…',()=>detailedGrid(scope,'location',[photo.id])),
    fileDetails(photo,scope,signal));
}

/** @param {unknown} error @param {()=>void} refresh */
function retry(error, refresh) {
  body.replaceChildren(node('p',error instanceof Error ? error.message : String(error)),
    button('Refresh metadata',refresh));
}

/** @param {Data} scope @param {number[]} ids @param {AbortSignal} signal
 *  @param {()=>void} refresh @param {()=>void} saved */
async function inspect(scope, ids, signal, refresh, saved) {
  const target = {...scope,selection:ids};
  try {
    /** @type {Metadata} */
    const data = await request('library/inspector',target,signal);
    if (signal.aborted) return;
    if (data.count !== ids.length) throw new Error('Selection changed. Select the photos again.');
    /** @type {Save} */
    async function save(action, change, confirmation) {
      if (signal.aborted || body.inert || !data.editable) return;
      const heading = title.textContent;
      body.inert = true;
      try {
        if (confirmation && !await confirmInPage(confirmation)) return;
        if (signal.aborted) return;
        title.textContent = 'Saving changes…';
        const check = await request('library/resolve',{...target,check_edits:true},signal);
        if (signal.aborted) return;
        if (!check.editable) throw new Error('Some photos are offline or have pending transfers.');
        // After dispatch the write can commit even if the selection changes.
        // Always reconcile the current grid, never restore the old selection.
        const result = await request('batch/' + action, {
          photo_ids:ids,...change,require_editable:true,inspector_revision:data.revision,
        });
        window.showToast?.(result.updated === 1 ? 'Updated 1 photo' : 'Updated ' + result.updated + ' photos','success');
        saved();
      } catch (error) {
        if (!signal.aborted) retry(error,refresh);
        else failure(error);
      } finally {
        if (!signal.aborted) { body.inert = false; title.textContent = heading; }
      }
    }
    showMetadata(data,save,signal,scope);
  } catch (error) {
    if (!signal.aborted) retry(error,refresh);
  }
}

/** @param {()=>{browse:boolean, ready:boolean, scope:Data, result:Data, selected:Set<number>}} state
 *  @param {()=>void} saved */
export function bindInspector(state, saved) {
  let open = wide.matches && localStorage.getItem(preference) !== 'false';
  let controller = new AbortController();
  function refresh() {
    controller.abort();
    controller = new AbortController();
    const {signal} = controller;
    const {browse,ready,scope,result,selected} = state();
    toggle.hidden = !browse;
    toggle.setAttribute('aria-expanded',String(open && browse));
    pane.hidden = el('inspectorDivider').hidden = !open || !browse;
    layoutPanels();
    body.replaceChildren();
    body.inert = false;
    if (pane.hidden) return;
    title.textContent = 'Inspector';
    if (!ready) { body.append(node('small','Waiting for photos…')); return; }
    if (!selected.size) {
      summary(result);
      if (result.total) {
        const timer = setTimeout(() => void viewTags(scope,signal),300);
        signal.addEventListener('abort',() => clearTimeout(timer),{once:true});
      }
      return;
    }
    const ids = [...selected];
    title.textContent = ids.length === 1 ? '1 photo selected' : ids.length.toLocaleString() + ' photos selected';
    body.append(node('small','Loading metadata…'));
    const timer = setTimeout(() => void inspect(scope,ids,signal,refresh,saved),80);
    signal.addEventListener('abort',() => clearTimeout(timer),{once:true});
  }
  function change(/** @type {boolean} */ value) {
    open = value;
    if (wide.matches) localStorage.setItem(preference,String(open));
    keepPosition(refresh);
    if (!open) toggle.focus({preventScroll:true});
  }
  toggle.addEventListener('click',() => change(!open));
  el('closeInspector').addEventListener('click',() => change(false));
  wide.addEventListener('change',() => {
    open = wide.matches && localStorage.getItem(preference) !== 'false';
    keepPosition(refresh);
  });
  return refresh;
}
