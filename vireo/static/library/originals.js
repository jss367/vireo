// The context menu and Actions both use an explicit list, even for a single frame.
import {dialog} from './controls.js';
import {confirmInPage, request} from './shared.js';

/** @param {number[]} ids */
function selection(ids) {
  return ids.length.toLocaleString() + (ids.length === 1 ? ' selected photo' : ' selected photos');
}

/** @param {number[]} ids @param {(action:string)=>void} run @returns {LibraryMenuItem} */
export function originalsMenu(ids, run) {
  return {label:'Local storage', children:[
    {label:'Cache originals for offline use', onClick:()=>run('cache')},
    {label:'Prepare full-resolution files', onClick:()=>run('prepare')},
    {separator:true},
    {label:'Release cached originals for ' + selection(ids) + '…',
      disabled:window.VireoReleaseOriginals.isRunning(), onClick:()=>run('release')},
  ]};
}

/**
 * Capture the selected sources before a confirmation can outlive a view refresh.
 * The job launcher rechecks this token. Cache release additionally previews
 * space used and verifies each source through the same flow as Storage.
 * @param {Record<string,any>} scope @param {number[]} ids @param {string} action
 * @param {AbortSignal} signal @param {AbortSignal} viewSignal
 * @param {(name:string,id:string)=>void} started
 */
export async function manageOriginals(scope, ids, action, signal, viewSignal, started) {
  if (!ids.length) return;
  const data = await request('library/resolve',{...scope,selection:ids,browse_rules:true,prepare:true},signal);
  if (signal.aborted || viewSignal.aborted || !dialog.open) return;
  if (!data.preparation_token) throw new Error('Select the photos again in Library.');
  const targets = {photo_ids:ids,preparation_token:data.preparation_token};
  dialog.close();
  if (action === 'release') return window.VireoReleaseOriginals.release(targets,selection(ids));
  if (action === 'cache') {
    const job = await request('jobs/offline-cache',targets);
    started('Offline caching',job.job_id);
    return;
  }
  const count = ids.length.toLocaleString() + (ids.length === 1 ? ' photo' : ' photos');
  const ok = await confirmInPage({title:'Prepare full-resolution files for ' + count + '?',
    message:'This may copy originals to the local cache and use disk space.',confirmLabel:'Prepare'});
  if (!ok || viewSignal.aborted) return;
  const job = await request('jobs/prepare-full-resolution',targets);
  started('Full-resolution preparation',job.job_id);
}
