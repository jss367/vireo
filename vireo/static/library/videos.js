import {el,failure} from './controls.js';
import {request,videoDialog} from './shared.js';

/** @typedef {Awaited<ReturnType<typeof videoDialog>>} Videos */

/**
 * Manage videos, opened from the tools menu, ?panel=videos or a link to one
 * moment (?video_id=…&version=…&seconds=…).
 * @param {URLSearchParams} link @param {()=>number} folder the folder in view, or 0
 */
export function bindVideos(link, folder) {
  /** @type {Promise<Videos>|undefined} */ let loading;
  async function connect() {
    const videos = await videoDialog();
    videos.connectVideos({link, folders:async () => {
      const rows = /** @type {{id:number,path:string}[]} */ (await request('folders'));
      return {paths:rows.map(row => row.path), current:rows.find(row => row.id === folder())?.path || ''};
    }});
    return videos;
  }
  function load() { return loading ||= connect(); }
  /** @param {()=>Promise<unknown>} action */
  function run(action) {
    action().catch(() => failure('Video controls couldn’t load. Reload the Library to try again.'));
  }
  el('openVideos').addEventListener('click', () => run(async () => (await load()).manageVideos()));
  if (link.has('video_id')) run(load);
}
