import {el,input,node,failure,panel,panelSignal,modal,reopenOnHistoryChange} from './controls.js';
import {showPhotoPredictions} from './predictions.js';
import {saveViewHistory} from './scroll.js';
import {browseForFolder,editNavigation,request,renderSpeciesProvenance} from './shared.js';

/** @typedef {Record<string,any>} Data */

/** @typedef {{version?:string,comparison?:Data,showVersions?:boolean}} EditorOptions */

/** @param {number} id @param {number[]} order @param {Set<number>} selected
 * @param {EditorOptions} options */
export function editPhoto(id,order,selected,{version,comparison,showVersions}) {
  const ids = order.includes(id) ? [...new Set(order)] : [id];
  editNavigation()?.setList(ids,id);
  const back = {id, comparison, selected:[...selected], top:el('library').querySelector('main')?.scrollTop,
    sort:input('viewSort').value, group:input('viewGroup').value, stacks:input('viewStacks').checked};
  saveViewHistory({...history.state, [comparison ? 'editorReturn' : 'detailsReturn']:back});
  const url = new URL('/edit/' + id,location.href);
  if (version) url.searchParams.set('version',version);
  if (showVersions) url.hash = 'versions';
  location.assign(url);
}

// Marks refer to the visible frame, including on a collapsed stack.
/** @param {HTMLElement} preview @param {Data} row */
export function cardBadges(preview,row) {
  const badges = node('span','','lv-badges');
  if (row.virtual_copy_count) badges.append(node('b',row.virtual_copy_count === 1
    ? '1 virtual copy' : row.virtual_copy_count + ' virtual copies'));
  if (row.inat_submitted) badges.append(node('b','iNaturalist'));
  if (row.is_species_representative) badges.append(node('b','Best of all time'));
  if (row.wildlife_excluded) badges.append(node('b','No wildlife'));
  if (row.companion_path && window.vireoPhotoIsRawJpegPair(row)) {
    const source = window._vireoPairSource(row.id);
    const pair = node('b',source === 'raw' ? 'RAW · JPEG pair' : 'JPEG · RAW pair');
    // Inspect updates these badges when a source switch succeeds.
    pair.dataset.pairSourceId = row.id;
    badges.append(pair);
  }
  if (row.similarity != null) badges.append(node('b',Math.round(row.similarity * 100) + '% similarity'));
  if (badges.childElementCount) preview.append(badges);
}

let copying = false;
/** @param {Data} scope @param {number} id @param {AbortSignal} signal @param {(version:string)=>void} open */
export async function createCopy(scope,id,signal,open) {
  if (copying || signal.aborted) return;
  copying = true;
  try {
    const check = await request('library/resolve',{...scope,selection:[id],check_edits:true},signal);
    if (!check.editable) throw new Error('This photo is offline.');
    if (signal.aborted) return;
    const data = await request('photos/' + id + '/versions',{kind:'copy'});
    if (!data.version?.id) throw new Error('Could not create a virtual copy.');
    if (!signal.aborted) open(data.version.id);
  } catch (error) { failure(error); }
  finally { copying = false; }
}

/** @param {number[]} ids */
export function composites(ids) {
  return (/** @type {const} */ ([
    ['Merge to HDR…','hdr',12], ['Stack focus…','stack',300], ['Create panorama…','panorama',12],
  ])).map(([label,kind,max]) => ({label,disabled:ids.length < 2 || ids.length > max,
    disabledHint:'Select 2–' + max + ' photos', onClick:()=>window.openPanoramaModal(ids,kind)}));
}

export function bindComposites() {
  el('panoramaBrowse').addEventListener('click',() =>
    browseForFolder(input('panoramaDestination'),'Choose Output Folder').catch(failure));
  el('panoramaSubmit').addEventListener('click',()=>window.startPanorama());
  el('panoramaClose').addEventListener('click',()=>window.closePanoramaModal());
  document.addEventListener('keydown',event=>{
    if (event.key !== 'Escape' || !el('panoramaOverlay').classList.contains('open') ||
        document.querySelector('.folder-browser-overlay.open')) return;
    event.preventDefault();
    event.stopImmediatePropagation();
    window.closePanoramaModal();
  }, {capture:true});
}

// Keep a separate tab-local snapshot for each visit to location review.
/** @param {number[]} ids @param {number} owner @param {boolean} time */
export function reviewLocations(ids,owner,time) {
  if (!ids.length || !owner) return;
  const token = Array.from(crypto.getRandomValues(new Uint32Array(4))).join('-');
  const prefix = 'vireoLocationReview:';
  const key = prefix + owner + ':' + token;
  try {
    // Each history entry owns its selection. Retire older snapshots rather
    // than let an expired address resolve to the most recent photo IDs.
    /** @type {string[]} */
    const snapshots = JSON.parse(sessionStorage.getItem(prefix + 'recent') || '[]');
    const limit = 12;
    const recent = [...snapshots, key];
    sessionStorage.setItem(key, JSON.stringify({photo_ids: ids, returnUrl: window.location.href}));
    sessionStorage.setItem(prefix + 'recent', JSON.stringify(recent.slice(-limit)));
    for (const expired of recent.slice(0, -limit)) {
      if (expired.startsWith(prefix)) sessionStorage.removeItem(expired);
    }
  } catch {
    try { sessionStorage.removeItem(key); } catch { /* The message below covers both failures. */ }
    failure('Could not store this selection for location review. Save it as a collection, then choose it in Review Photo Locations under Photos.');
    return;
  }
  window.location.href = '/locations/review?source=selection&selection=' + token + (time ? '&mode=time' : '');
}

// Recheck membership after every save. A species change can remove this photo from the view.
/** @param {Data} scope @param {number} id */
export async function evidence(scope,id) {
  panel('Species evidence and predictions');
  const signal = panelSignal();
  reopenOnHistoryChange(signal, () => evidence(scope,id));
  const body = node('div','Loading species evidence…');
  modal.append(body);
  async function draw() {
    const {editable} = await request('library/resolve',{...scope,selection:[id],check_edits:true},signal);
    const photo = await request('photos/' + id,undefined,signal);
    if (signal.aborted) return;
    const forms = node('fieldset');
    forms.disabled = !editable;
    renderSpeciesProvenance(photo,forms,async()=>{
      document.dispatchEvent(new Event('photo:metadatachanged'));
      if (!signal.aborted) {
        body.replaceChildren();
        await draw().catch(failure);
      }
    });
    for (const row of forms.querySelectorAll('details')) row.open = true;
    body.replaceChildren(node('strong',photo.filename));
    if (!editable) body.append(node('p','Read only. This photo is offline.'));
    body.append(forms.childElementCount ? forms : node('p','No species evidence recorded for this photo.'));
    await showPhotoPredictions(body,scope,id,editable,signal,draw);
  }
  await draw().catch(failure);
}
