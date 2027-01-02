import {button, el, failure, node, select} from './controls.js';
import {confirmInPage, request} from './shared.js';
import {bindPanels} from './sidebar.js';
import {evidence} from './photo-tools.js';
import {tagControls} from './inspector-tags.js';
import {gpsPanel,placeSuggestion} from './inspector-gps.js';
import {fileDetails} from './metadata.js';
import {inlinePredictions} from './predictions.js';

/** @typedef {Record<string, any>} Data */
/** @typedef {(action:string, keywordType?:string)=>void} Saved */
/** @typedef {import('./inspector-tags.js').Selection & {editable:boolean, revision:string, photo:Data|null, gps:LibraryGps|null, anchor_gps?:LibraryGps, anchor_name?:string,
 *  ratings:number[], flags:string[], rejection_statuses:string[], colors:string[], wildlife_excluded:number}} Metadata */
/** @typedef {import('./inspector-tags.js').Save} Save */

const pane = el('libraryInspector');
const title = el('inspectorTitle');
const body = el('inspectorBody');
let histogramOpen = false;

/**
 * How much of the view visual search can reach. A photo can be found by
 * description once Classify has stored features for the search model.
 * `line` goes in the count line and `stat` in the Inspector.
 * @param {Data} result @returns {{line:string, stat?:[string, number]}}
 */
export function visualSearchStatus(result) {
  if (result.coverage) {
    const {indexed, candidates} = result.coverage;
    return {line:'visual search compared ' + indexed.toLocaleString() + ' of ' + photos(candidates),
      stat:['Compared by visual search', indexed]};
  }
  if (!result.visual_search) return {line:'Set up visual search'};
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

// Delay the detection and classification counts until the panel is opened.
/** @param {Data} scope @param {AbortSignal} signal */
function analysis(scope,signal) {
  const section = node('details');
  const values = node('dl');
  section.append(node('summary','Analysis coverage · available photos'),values);
  let started = false;
  async function read() {
    started = true;
    values.textContent = 'Counting…';
    try {
      const data = await request('library/resolve',{...scope,analysis:true},signal);
      if (signal.aborted) return;
      values.replaceChildren();
      const counts = {...data,...data.analysis};
      for (const [name,label] of Object.entries({
        filtered_total:'Available',classified:'Classified',unclassified:'Unclassified',
        with_detection_run:'Detection checked',with_detection:'Animal detected',
        with_quality:'Quality scored',with_eye:'Eye focus',with_misses:'Misses checked',
      })) values.append(node('dt',label),node('dd',counts[name].toLocaleString()));
    } catch {
      if (!signal.aborted) values.replaceChildren(button('Retry analysis counts',read));
    }
  }
  section.addEventListener('toggle',()=>{ if (section.open && !started) void read(); },{signal});
  body.append(section);
}

/** @param {Data} scope @param {AbortSignal} signal */
async function viewTags(scope, signal) {
  try {
    const {tags} = await request('library/inspector',{...scope,summary:true},signal);
    if (signal.aborted) return;
    const limit = 5;
    for (const [type,label] of [['taxonomy','taxa'],['location','locations']]) {
      const rows = tags.filter((/** @type {Data} */ tag) => tag.type === type);
      if (!rows.length) continue;
      const counts = node('dl');
      counts.id = 'inspector-' + type;
      body.append(node('h3',type === 'taxonomy' ? 'Top taxa · confirmed tags' : 'Top ' + label),counts);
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

// A rating, flag or color label is a mark in the catalog that reads no file, so an offline photo
// takes one. Every other field waits for the photo's drive.
const MARKS = new Set(['rating','flag','color_label']);

/** @param {HTMLElement} parent @param {Metadata} data @param {Save} save */
function markControls(parent, data, save) {
  const row = node('div','','li-review');
  /** @param {string} name @param {string} action @param {string[][]} options @param {(string|number)[]} values */
  function control(name, action, options, values) {
    const label = node('label',name);
    const field = select(name,options);
    const suggested = action === 'flag' && values.length === 1 &&
      data.rejection_statuses.length === 1 && data.rejection_statuses[0] === 'suggested';
    const multiple = values.length > 1 || (action === 'flag' && data.rejection_statuses.length > 1);
    if (multiple || suggested) {
      const mixed = new Option(suggested ? 'Suggested reject' : 'Mixed','mixed');
      mixed.disabled = true;
      field.add(mixed);
    }
    const initial = multiple || suggested ? 'mixed' : String(values[0]);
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
}

/** @param {HTMLElement} parent @param {Metadata} data @param {Save} save */
function wildlifeControl(parent, data, save) {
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
  if (!data.editable) body.append(node('p',(data.count === 1 ? 'This photo is offline.' : 'Some selected photos are offline.')
    + ' You can still rate, flag and color label ' + (data.count === 1 ? 'it' : 'them') + '. Other fields are read only.'));
  markControls(body,data,save);
  const editor = node('fieldset');
  editor.disabled = !data.editable;
  wildlifeControl(editor,data,save);
  tagControls(editor,data,save,signal,photo ? gpsPanel(scope,photo.id,data.gps,signal) : null);
  if (data.count > 1 && data.unlocated && data.anchor_gps?.source === 'camera') {
    editor.append(placeSuggestion(data.anchor_gps,signal,save,data.unlocated,data.anchor_name));
  }
  if (data.unlocated && data.gps?.source === 'camera') editor.append(placeSuggestion(data.gps,signal,save));
  body.append(editor);
  if (photo) body.append(
    button('Species evidence and predictions…',()=>evidence(scope,photo.id)),
    fileDetails(photo,scope,signal));
  const plot = body.querySelector('.lv-histogram');
  if (plot instanceof HTMLDetailsElement) plot.open = histogramOpen;
}

/** @param {unknown} error @param {()=>void} refresh */
function retry(error, refresh) {
  body.replaceChildren(node('p',error instanceof Error ? error.message : String(error)),
    button('Refresh metadata',refresh));
}

/** @param {Data} scope @param {number[]} ids @param {AbortSignal} signal
 *  @param {()=>void} refresh @param {Saved} saved */
async function inspect(scope, ids, signal, refresh, saved) {
  const target = {...scope,selection:ids};
  try {
    /** @type {Metadata & {mark_revision?:string}} */
    const data = await request('library/inspector',target,signal);
    if (signal.aborted) return;
    if (data.count !== ids.length) throw new Error('Selection changed. Select the photos again.');
    /** @type {Save} */
    async function save(action, change, confirmation) {
      const mark = MARKS.has(action);
      if (signal.aborted || body.inert || !data.editable && !mark) return;
      const heading = title.textContent;
      body.inert = true;
      try {
        if (confirmation && !await confirmInPage(confirmation)) return;
        if (signal.aborted) return;
        title.textContent = 'Saving changes…';
        const check = await request('library/resolve',{...target,check_edits:true},signal);
        if (signal.aborted) return;
        if (!check.editable && !mark) throw new Error('Some photos are offline.');
        // After dispatch the write can commit even if the selection changes.
        // Always reconcile the current grid, never restore the old selection.
        const result = await request('batch/' + action, {
          photo_ids:ids,...change,require_editable:true,
          inspector_revision:mark && data.mark_revision || data.revision,
        });
        window.showToast?.(result.updated === 1 ? 'Updated 1 photo' : 'Updated ' + result.updated + ' photos','success');
        saved(action, result.keyword_type);
      } catch (error) {
        if (!signal.aborted) retry(error,refresh);
        else failure(error);
      } finally {
        if (!signal.aborted) { body.inert = false; title.textContent = heading; }
      }
    }
    showMetadata(data,save,signal,scope);
    if (ids.length > 1 && ids.length <= 1000) {
      const panel = node('section','','li-predictions');
      body.querySelector('fieldset')?.before(panel);
      void inlinePredictions(scope,ids,signal,panel).catch(()=>{
        if (!signal.aborted) panel.replaceChildren(button('Retry predictions',refresh));
      });
    }
  } catch (error) {
    if (!signal.aborted) retry(error,refresh);
  }
}

/** @param {()=>{tool:string, ready:boolean, scope:Data, result:Data, selected:Set<number>}} state
 *  @param {Saved} saved */
export function bindInspector(state, saved) {
  const syncPanels = bindPanels(refresh);
  let controller = new AbortController();
  function refresh() {
    controller.abort();
    controller = new AbortController();
    const {signal} = controller;
    const {tool,ready,scope,result,selected} = state();
    const plot = body.querySelector('.lv-histogram');
    if (plot instanceof HTMLDetailsElement) histogramOpen = plot.open;
    syncPanels(tool);
    body.replaceChildren();
    body.inert = false;
    if (pane.hidden) return;
    title.textContent = 'Inspector';
    if (!ready) { body.append(node('small','Waiting for photos…')); return; }
    if (!selected.size) {
      summary(result);
      if (result.total) analysis(scope,signal);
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
  return refresh;
}
