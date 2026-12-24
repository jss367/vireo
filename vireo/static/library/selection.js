import {dialog, failure} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */
const pairs = window.VireoBrowseCompare.create({
  // The comparison needs the full photo record, including edit metadata.
  findPhoto:() => null,
  fetch:url => request(url.slice('/api/'.length)),
  showToast:message => failure(new Error(message)),
});
window.VireoBrowseCompare.bindControls(document, () => pairs);
window.addEventListener('keydown', event => {
  if (!pairs.isOpen()) return;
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

/** @param {MouseEvent} event @param {number[]} ids @param {Data} row
 * @param {{open:()=>void, details:(action?:string)=>void, exportPhotos:()=>void,
 *   review:import('./keyboard.js').Review, narrow:()=>void}} handlers */
export function photoMenu(event, ids, row, {open,details,exportPhotos,review,narrow}) {
  event.preventDefault();
  const menu = window.buildPhotoMenu(ids, {
    here:'browse', filename:row.filename,
    lightbox:open, previewClickedPhoto:true, exportPhotos,
    keyword:() => details('keyword'), collection:() => details('collection'),
    rate:value => review(ids, {action:'rating',value}),
    color:value => review(ids, {action:'color_label',value:value || ''}),
    flag:value => review(ids, {action:'flag',value}),
    editBatch:() => details('edit'),
  });
  menu.push({separator:true}, {label:'Details and metadata…',onClick:() => details()});
  if (row.members?.length > 1) menu.push({label:'Filter to this stack',onClick:narrow});
  if (ids.length > 1) menu.push({label:'Compare in pairs',onClick:() => compare(ids)},
    {label:'Review as a burst',onClick:() => burst(ids)});
  menu.push({label:ids.length > 1 ? 'Rank these photos' : 'Rank related frames',onClick:() => rank(ids)});
  window.openContextMenu(event,menu);
}
