// All entry points (including native menus and Compare) supply explicit IDs.
// Checking a selection must never fall back to acting on the whole view.
import {button, dialog, el, modal, node, panel, panelSignal, select} from './controls.js';
import {confirmInPage,filesMoving,request} from './shared.js';
import {manageOriginals} from './originals.js';
import {captureTime} from './capture-time.js';
import {openPhotoPins} from './inspector-gps.js';
import {addForm} from './inspector-tags.js';
import {showDetails} from './metadata.js';

/** @typedef {Record<string,any>} Data */
function changed() { document.dispatchEvent(new Event('photo:metadatachanged')); }

/** @param {string} name @param {string} id */
function started(name,id) {
  window.showToast?.(name + ' started. See Jobs for progress.','info');
  window.safeEventSource('/api/jobs/' + id + '/stream',{
    onComplete:result => {
      changed();
      const data = result.result || {};
      const counts = [];
      for (const key of ['ready','copied','cached','updated','skipped','skipped_deleted','failed']) {
        const n = data[key];
        if (typeof n === 'number' && n) counts.push(n.toLocaleString() + ' ' + (key === 'skipped_deleted' ? 'removed during preparation' : key));
      }
      const failed = Boolean(data.failed || (result.status && result.status !== 'completed'));
      const status = failed ? (result.status === 'cancelled' ? 'stopped' : 'had errors') : 'complete';
      const message = [name + ' ' + status,counts.join(', '),result.errors?.[0]].filter(Boolean).join(' · ');
      window.showToast?.(message,failed ? 'error' : 'success');
    },
    onError:()=>window.showToast?.('Lost the connection. Check Jobs for the result.','warning'),
  });
}

/** @param {Data} scope @param {number[]} ids @param {AbortSignal} signal @param {boolean} place */
async function tag(scope,ids,signal,place) {
  const data = await request('library/inspector',{...scope,selection:ids},signal);
  if (signal.aborted) return;
  if (!data.editable || data.count !== ids.length) throw new Error('Some photos are offline or no longer in this view.');
  // A link from another page opens this form before the grid shows the photo.
  if (data.photo) modal.append(node('p',data.photo.filename));
  const form = addForm(data,async (action,body,confirmation)=>{
    if (form.inert || signal.aborted) return;
    if (confirmation && !await confirmInPage(confirmation)) return;
    if (signal.aborted) return;
    form.inert = true;
    try {
      await request('batch/' + action,{...body,photo_ids:ids,require_editable:true,inspector_revision:data.revision});
      if (!signal.aborted) dialog.close();
      changed();
    } finally { form.inert = false; }
  },signal,place);
  modal.append(form);
  form.querySelector('input')?.focus();
}

/** @param {number[]} ids @param {AbortSignal} signal @param {()=>Promise<void>} verify @param {()=>unknown} create */
async function collection(ids,signal,verify,create) {
  const rows = await request('collections',undefined,signal);
  if (signal.aborted) return;
  const manual = rows.filter(/** @param {Data} row */ row=>row.can_add_photos);
  if (manual.length) {
    const picker = select('Collection',manual.map(/** @param {Data} row */ row=>[String(row.id),row.name]));
    const submit = button('Add to collection',async ()=>{
      if (submit.disabled) return;
      picker.disabled = submit.disabled = true;
      try {
        await verify();
        if (signal.aborted) return;
        await request('collections/' + picker.value + '/add-photos',{photo_ids:ids});
        if (!signal.aborted) dialog.close();
        window.showToast?.('Added to ' + picker.selectedOptions[0]?.text,'success');
        changed();
      } finally { picker.disabled = submit.disabled = false; }
    },'lv-primary');
    modal.append(picker,submit);
  } else modal.append(node('p','No fixed collections yet.'));
  modal.append(button('New fixed collection…',create));
}

/** @param {Data} scope @param {number[]} ids @param {string} action @param {AbortSignal} viewSignal
 * @param {()=>unknown} create */
export async function runAction(scope,ids,action,viewSignal,create) {
  if (!ids.length || viewSignal.aborted) return;
  if (!action) return showDetails(scope,ids);
  if (action === 'pin') return openPhotoPins(scope,ids,document.activeElement);
  const count = ids.length.toLocaleString() + (ids.length === 1 ? ' photo' : ' photos');
  const titles = new Map([['keyword','Add keyword to '],['location','Add location to '],['collection','Add to collection · '],['time','Adjust capture time · ']]);
  panel((titles.get(action) || 'Checking ') + count);
  const signal = panelSignal();
  const target = {...scope,selection:ids};
  async function verify() {
    const data = await request('library/resolve',{...target,check_edits:true},signal);
    if (!data.editable && action !== 'collection' && action !== 'delete') {
      throw new Error('Some photos are offline.');
    }
    // Capture time is written into the originals.
    if (action === 'time' && data.files_moving) throw new Error(filesMoving);
  }
  if (action === 'keyword' || action === 'location') return tag(scope,ids,signal,action === 'location');
  if (action === 'collection') return collection(ids,signal,verify,create);
  if (['cache','prepare','release'].includes(action)) {
    return manageOriginals(scope,ids,action,signal,viewSignal,started);
  }
  await verify();
  if (signal.aborted || !dialog.open) return;
  if (action === 'time') return captureTime(ids,signal,verify,id=>started('Capture time adjustment',id));
  if (action === 'delete') {
    const companions = await request('photos/companion-count',{photo_ids:ids},signal);
    if (signal.aborted || !dialog.open) return;
    dialog.close();
    if (!el('deleteModal').classList.contains('open')) window.showDeleteDialog(ids,companions.count,changed);
  } else if (action === 'edit') {
    dialog.close();
    await window.VireoBatchEdits.open(ids,{requireEditable:true,onApplied:changed});
  }
}
