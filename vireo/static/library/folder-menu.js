import {confirmInPage,request} from './shared.js';
import {failure} from './controls.js';

/** @typedef {Record<string,any>} Data */

// An import awaiting transfer may be the only copy. It must never be
// presented as a remote original available for local staging.
/** @param {number} id @param {Data} folder @returns {LibraryMenuItem} */
function storageAction(id,folder) {
  const pending = window.vireoPendingArchives;
  const archive = pending?.find(row=>row.folder_ids?.some(fid=>Number(fid) === id));
  if (archive) {
    const ready = archive.state === 'ready' && archive.source_available !== false && !archive.error;
    return {label:ready ? 'Send to NAS…' : 'View NAS transfer…',onClick:()=>{
      window.dispatchEvent(new CustomEvent('vireo:show-pending-archive',{detail:{folderId:id}}));
    }};
  }
  if (folder.is_staged) return {label:'View staged imports…',onClick:()=>location.assign('/import')};
  const local = window.vireoLocalFolders;
  const job = local?.jobFor(id);
  if (job) return {label:'View local copy job…',onClick:()=>location.assign('/jobs?job=' + encodeURIComponent(job.id))};
  const item = local?.statusFor(id);
  if (!pending || !local || !item || local.busy() || item.state !== 'remote') {
    return {label:item && item.state !== 'remote' ? 'Manage local copy…' : 'View local storage in Library tools…',
      onClick:()=>location.assign('/library-tools#work-locally')};
  }
  const blocker = local.blockingJobFor(id);
  return {label:'Work Locally…',disabled:!!blocker,disabledHint:blocker ? local.blockingMessage(blocker) : undefined,
    onClick:()=>local.stage(id).catch(failure)};
}

/** @param {number} id @param {string} path @param {number} workspace @param {()=>void} removed */
async function removeRoot(id,path,workspace,removed) {
  const ok = await confirmInPage({title:'Remove this folder from this library?',
    message:'Photos in this folder and its subfolders will be hidden, along with their predictions and pending changes. Files stay on disk. You can add the folder again later.',
    details:[path],confirmLabel:'Remove folder',danger:true});
  if (!ok) return;
  const current = await request('catalog');
  if (Number(current.id) !== workspace) throw new Error('Library changed. Reload before removing this folder.');
  await window.safeFetch('/api/catalog/folders/' + id,{method:'DELETE'});
  removed();
}

/** @param {number} id */
async function rescan(id) {
  const job = await request('folders/' + id + '/rescan',{incremental:true});
  window.showToast?.('Folder rescan queued. See Jobs for progress.','success');
  if (job.job_id) {
    window.safeEventSource('/api/jobs/' + encodeURIComponent(job.job_id) + '/stream',{
      onComplete:()=>document.dispatchEvent(new Event('photo:metadatachanged')),
      onError:()=>failure('Lost contact with the folder rescan. Check Jobs for its status.'),
    });
  }
}

let sequence = 0;
/** @param {number} id @param {string} path @param {HTMLElement} anchor
 * @param {()=>void} filter @param {()=>void} removed @param {AbortSignal} signal */
export async function folderMenu(id,path,anchor,filter,removed,signal) {
  const mine = ++sequence;
  const tree = await request('folders?with_workspace=1',undefined,signal);
  if (mine !== sequence || signal.aborted || !anchor.isConnected) return;
  const folder = tree.folders.find(/** @param {Data} f */ f=>f.id === id && f.path === path);
  if (!folder) throw new Error('Folder changed. Refresh the library before continuing.');
  const rect = anchor.getBoundingClientRect();
  const release = window.VireoReleaseOriginals;
  /** @type {LibraryMenuItem[]} */
  const items = [
    {label:'Filter by this folder',onClick:filter},
    {separator:true},
    {label:window.VIREO_REVEAL_LABEL,onClick:()=>request('files/reveal',{folder_id:id}).then(window.showRevealFeedback).catch(failure)},
    {label:'Copy path',onClick:()=>navigator.clipboard.writeText(path).catch(failure)},
    {separator:true},storageAction(id,folder),
    {label:'Release cached originals in this folder and subfolders…',disabled:release.isRunning(),
      onClick:()=>release.release({folder_id:id},'this folder and its subfolders')},
    {label:'Move folder on disk…',onClick:()=>location.assign('/move?folder_id=' + id)},
    {label:'Rescan this folder',onClick:()=>rescan(id).catch(failure)},
  ];
  if (folder.is_workspace_root && tree.active_workspace_id != null) {
    items.push({separator:true},{label:'Remove from Library…',danger:true,
      onClick:()=>removeRoot(id,path,Number(tree.active_workspace_id),removed).catch(failure)});
  }
  window.openContextMenu({clientX:rect.left,clientY:rect.bottom,target:anchor},items,{returnFocus:anchor});
}
