import {dialog, failure} from './controls.js';
import {request} from './shared.js';
import {composites} from './photo-tools.js';
import {originalsMenu} from './originals.js';

/** @typedef {Record<string,any>} Data */
const pairs = window.VireoBrowseCompare.create({
  // The comparison needs the full photo record, including edit metadata.
  findPhoto:() => null,
  fetch:url => request(url.slice('/api/'.length)),
  showToast:message => failure(new Error(message)),
});
window.VireoBrowseCompare.bindControls(document, () => pairs);
document.addEventListener('photo:metadatachanged',event => {
  if (!pairs.isOpen() || !(event instanceof CustomEvent)) return;
  for (const id of event.detail?.photoIds || []) void pairs.refreshMetadata(id).catch(failure);
});
window.addEventListener('keydown', event => {
  if (!pairs.isOpen() || event.defaultPrevented || event.isComposing || event.ctrlKey || event.altKey || event.metaKey || event.shiftKey ||
      document.querySelector('.shortcuts-overlay.open, #commandPalette:not([hidden])')) return;
  if (event.key === 'ArrowLeft') pairs.step(-1);
  else if (event.key === 'ArrowRight') pairs.step(1);
  else if (event.key === 'Escape') pairs.close();
  else return;
  event.preventDefault();
  event.stopImmediatePropagation();
}, {capture:true});

/** @param {number[]} ids */
export function compare(ids) {
  if (dialog.open) dialog.close();
  return pairs.open(ids);
}

/** @param {number[]} ids */
export function rank(ids) {
  if (!ids[0]) return;
  try {
    sessionStorage.setItem('vireo.bestBatchIds', JSON.stringify(ids));
    sessionStorage.setItem('vireo.bestBatchSeedId', String(ids[0]));
    location.assign('/best-batch?photo_id=' + ids[0]);
  } catch (error) { failure(error); }
}

/** @param {number[]} ids */
export function burst(ids) {
  if (ids.length < 2) return;
  try {
    sessionStorage.setItem('vireo.browseBurstReviewIds', JSON.stringify(ids));
    location.assign('/pipeline/review?browse_burst=1');
  } catch (error) { failure(error); }
}

/** The delete command's label, shared by the photo menu and Actions.
 * @param {number[]} ids */
export function deleteLabel(ids) {
  return ids.length === 1 ? 'Delete photo…' : 'Delete ' + ids.length.toLocaleString() + ' photos…';
}

/**
 * Why Show on map cannot work for these photos. Every loaded card carries
 * `location_status`, whatever card fields are shown. An unexpanded stack lists
 * its frames by id alone, so a photo this cannot read keeps the command enabled.
 * @param {number[]} ids @param {Data[]} rows the loaded cards
 */
export function mapHint(ids, rows) {
  /** @type {Map<number,string|undefined>} */
  const known = new Map();
  for (const row of rows) {
    known.set(row.id, row.location_status);
    for (const frame of row.frames || []) known.set(frame.id, frame.location_status);
  }
  if (!ids.length || !ids.every(id => known.get(id) === 'none')) return undefined;
  return ids.length === 1 ? 'This photo has no coordinates' : 'None of these photos has coordinates';
}

/** @param {MouseEvent} event @param {number[]} ids @param {Data} row
 * @param {{locations:(time:boolean)=>void, open:()=>void, map:()=>void, mapHint?:string, paste:()=>Promise<boolean>, details:(action?:string)=>void, exportPhotos:()=>void,
 *   edit:()=>void, versions:()=>void, copy:()=>void, evidence:()=>void, review:import('./keyboard.js').Review, narrow:()=>void}} handlers */
export function photoMenu(event, ids, row, {locations,open,map,mapHint,paste,details,exportPhotos,edit,versions,copy,evidence,review,narrow}) {
  event.preventDefault();
  const menu = window.buildPhotoMenu(ids, {
    here:'browse', filename:row.filename,
    lightbox:open, previewClickedPhoto:true, exportPhotos, edit,
    keyword:() => details('keyword'), collection:() => details('collection'),
    rate:value => review(ids, {action:'rating',value}),
    color:value => review(ids, {action:'color_label',value:value || ''}),
    flag:value => review(ids, {action:'flag',value}),
    editBatch:() => details('edit'),
  });
  if (ids.length === 1) {
    menu.push({label:'Create virtual copy',onClick:copy}, {label:'View versions',onClick:versions},
      {label:'Species evidence and predictions…',onClick:evidence});
  } else menu.push({label:'Review predictions…',onClick:evidence},...composites(ids));
  menu.push(...window.buildOpenInEditorMenuItems(ids));
  const copied = window.vireoEditNav?.getCopiedRecipe();
  menu.push({separator:true},
    {label:'Details and metadata…',onClick:() => details()},
    {label:'Name locations from GPS',onClick:()=>locations(false)},
    {label:'Group missing GPS by time',onClick:()=>locations(true)},
    {label:'Set photo pin…',onClick:() => details('pin')},
    {label:'Show on map',disabled:!!mapHint,disabledHint:mapHint,onClick:map},
    {label:'Copy edit settings',onClick:() => copySettings(row).catch(failure)},
    {label:'Paste edit settings', disabled:pasting || !copied?.recipe,
      disabledHint:pasting ? 'Already pasting edit settings' : 'Copy edit settings from a photo first',
      onClick:() => paste().then(ok => ok ? pasteSettings(ids) : undefined).catch(failure)},
    originalsMenu(ids, details),
    {label:'Adjust capture time…',onClick:() => details('time')});
  if (row.members?.length > 1) menu.push({label:'Filter to this stack',onClick:narrow});
  if (ids.length > 1) menu.push({label:'Compare in pairs',onClick:() => compare(ids)},
    {label:'Review as a burst',onClick:() => burst(ids)});
  menu.push({label:ids.length > 1 ? 'Rank these photos' : 'Rank this burst',onClick:() => rank(ids)});
  menu.push({separator:true},{label:deleteLabel(ids),danger:true,onClick:() => details('delete')});
  window.openContextMenu(event,menu);
}

// Copy always reads the clicked photo, even inside a batch. The shared edit
// clipboard serializes claims across tabs as well as within this window.
/** @param {Data} row */
async function copySettings(row) {
  const nav = window.vireoEditNav;
  if (!nav) return;
  const token = await nav.beginCopiedRecipe();
  try {
    const {recipe} = await request('photos/' + row.id + '/edit-recipe');
    if (!recipe || !Object.keys(recipe).some(key => key !== 'version')) {
      throw new Error('This photo has no edit settings to copy');
    }
    const meta = {source:row.filename, unsaved:false, at:Date.now()};
    if (await nav.setCopiedRecipeIfCurrent(recipe,meta,token)) {
      window.showToast?.('Copied saved edits from ' + row.filename,'success');
    }
  } catch (error) {
    if (await nav.cancelCopiedRecipe(token)) failure(error);
  }
}

let pasting = false;
/** @param {number[]} ids */
async function pasteSettings(ids) {
  if (pasting) return;
  pasting = true;
  try {
    const data = await window.VireoBatchEdits.paste(ids.slice(), {requireEditable:true});
    if (data) {
      window.showToast?.(window.VireoBatchEdits.resultMessage(data),data.skipped?.length ? 'warning' : 'success');
      document.dispatchEvent(new Event('photo:metadatachanged'));
    }
  } catch (error) { failure(error); }
  finally { pasting = false; }
}
