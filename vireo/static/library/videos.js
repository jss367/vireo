import {button,el,failure,node,results} from './controls.js';
import {align} from './scroll.js';
import {clipDuration,request,videoDialog} from './shared.js';

/** @typedef {Record<string, any>} Row */
/** @typedef {import('../videos/clips.js').Clip} Clip */
/** @typedef {{clips:Clip[], total:number, hidden_by:string|null}} ViewClips */
/** @typedef {Awaited<ReturnType<typeof videoDialog>>} Videos */

const cards = results.getElementsByClassName('lv-card');

/**
 * Manage videos, opened from the tools menu, ?panel=videos or a link to one
 * moment (?video_id=…&version=…&seconds=…), and playback of a clip in the grid.
 * @param {URLSearchParams} link @param {()=>number} folder the folder in view, or 0
 * @param {()=>void} edited called once the dialog has closed on a changed clip
 */
export function bindVideos(link, folder, edited) {
  const dialog = /** @type {HTMLDialogElement} */ (el('videoLibrary'));
  let changed = false;
  // Rebuilding the grid behind the dialog would drop the card that takes
  // the focus back when it closes.
  function settle() {
    if (!changed || dialog.open) return;
    changed = false;
    edited();
  }
  dialog.addEventListener('close', settle);
  /** @type {Promise<Videos>|undefined} */ let loading;
  async function connect() {
    const videos = await videoDialog();
    videos.connectVideos({link, edited:() => { changed = true; settle(); }, folders:async () => {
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
  /** @param {Clip} clip @param {Clip[]} ordered the clips Previous and Next step through */
  return (clip, ordered) => run(async () => (await load()).playClip(clip, ordered));
}

/** @param {number} n */
function videoCount(n) { return n.toLocaleString() + (n === 1 ? ' video' : ' videos'); }

// Clips have no quality, sharpness or species score to be ordered by.
const SHARED_SORTS = ['date','date_desc','name','name_desc','rating'];

/**
 * How many clips the grid holds and where, or the filter that leaves them out.
 * @param {ViewClips|undefined} videos @param {string} sort @param {string} group
 */
export function videoSummary(videos, sort, group) {
  if (!videos) return '';
  if (videos.hidden_by) return videoCount(videos.total) + ' hidden by ' + videos.hidden_by;
  if (!videos.clips.length) return '';
  const last = !group && !SHARED_SORTS.includes(sort);
  return videoCount(videos.clips.length) + (last ? ' after the last photo' : '');
}

/** @param {string} a @param {string} b */
function compare(a, b) { return a < b ? -1 : a > b ? 1 : 0; }

/**
 * Compare two items as the server orders photos.
 * @param {Row} a @param {Row} b @param {string} sort
 */
function order(a, b, sort) {
  const byName = compare(a.filename, b.filename);
  if (sort === 'name' || sort === 'name_desc') return sort === 'name' ? byName : -byName;
  if (sort === 'rating') return (b.rating || 0) - (a.rating || 0) || byName;
  if (!a.timestamp || !b.timestamp) return Number(!a.timestamp) - Number(!b.timestamp) || byName;
  // Both are the camera's clock time, to the fraction of a second it recorded.
  const date = compare(a.timestamp, b.timestamp);
  return (sort === 'date_desc' ? -date : date) || byName;
}

/** @param {Row} row @param {boolean} named @param {(row:Row)=>Node} info @param {()=>void} play */
function tile(row, named, info, play) {
  const card = node('article','','lv-video');
  card.dataset.video = String(row.id);
  const open = button('', play);
  open.title = 'Click to play ' + row.path;
  const preview = node('span','','lv-thumbnail');
  const placeholder = node('span', row.warning ? 'Preview unavailable' : 'Loading preview…');
  if (!row.warning) {
    const img = node('img');
    img.alt = '';
    img.dataset.thumbnailSrc = '/api/videos/' + row.id + '/poster?v=' + row.version;
    img.addEventListener('error', () => { placeholder.textContent = 'Preview unavailable'; });
    img.addEventListener('load', () => { placeholder.hidden = true; });
    preview.append(img);
  }
  const badge = node('span','','lv-badges');
  badge.append(node('b', '▶ ' + (clipDuration(row.duration) || 'Video')));
  preview.append(placeholder, badge);
  open.append(preview);
  if (named) open.append(node('strong', row.filename));
  else open.setAttribute('aria-label', 'Play ' + row.filename);
  open.append(info(row));
  card.append(open);
  return card;
}

/**
 * The clips of one view, drawn between its photo cards. Photo paging, selection
 * and counts never see them. showGrid lifts them out, changes its photos, then
 * places them again against the photos now loaded.
 * @param {{clips:Clip[], sort:string, group:string, named:boolean, info:(row:Row)=>Node,
 *   play:(clip:Clip, ordered:Clip[])=>void}} options
 */
export function videoTiles({clips, sort, group, named, info, play}) {
  const mixed = SHARED_SORTS.includes(sort);
  const byDay = group === 'day';
  /** @type {Clip[]} */ let ordered = [];
  /** @type {{row:Row, clip:Clip, card:HTMLElement}[]} */
  const items = clips.map(clip => {
    const row = {...clip, filename:clip.name, species:[...new Set(clip.sightings?.map(sighting => sighting.species))],
      browse_group:byDay ? clip.timestamp?.slice(0,10) || 'Unknown date' : ''};
    return {row, clip, card:tile(row, named, info, () => play(clip, ordered))};
  });
  /** @param {Row} a @param {Row} b */
  const days = (a, b) => byDay ? compare(a.browse_group, b.browse_group) : 0;
  items.sort((a, b) => days(a.row, b.row) || order(a.row, b.row, sort));
  ordered = items.map(item => item.clip);
  /** @type {HTMLElement[]} */ let drawn = [];
  /** @type {HTMLElement|null} */ let focused = null;

  function lift() {
    focused = drawn.find(item => item.contains(document.activeElement)) || null;
    for (const item of drawn) item.remove();
    drawn = [];
  }
  /** @param {HTMLElement} item @param {Element|null} next */
  function draw(item, next) {
    results.insertBefore(item, next);
    drawn.push(item);
  }
  // A place, species or folder heading describes photos. Clips stand under
  // a heading of their own, ahead of the first one.
  function separately() {
    const first = results.firstElementChild;
    if (items.length) draw(node('h3','Videos'), first);
    for (const item of items) draw(item.card, first);
  }
  /**
   * A clip past either end of the loaded photos waits for the batch it falls in.
   * @param {Row[]} photos @param {boolean} start @param {boolean} end whether the first and last photos are loaded
   */
  function between(photos, start, end) {
    let index = 0, day = '';
    for (const {row, card} of items) {
      // A stack stands where its leading photo would. Its card shows another one.
      const after = (/** @type {Row} */ photo) =>
        (days(row, photo) || (mixed ? order(row, photo.lead || photo, sort) : 1)) >= 0;
      for (let photo = photos[index]; photo && after(photo); photo = photos[index]) index++;
      if (!index && !start) continue;
      if (index === photos.length && !end) break;
      let next = cards.item(index);
      if (byDay && photos[index]?.browse_group !== row.browse_group) {
        // The next photo starts another day. Stay ahead of its heading.
        next = next && next.previousElementSibling;
        if (photos[index - 1]?.browse_group !== row.browse_group && day !== row.browse_group) {
          draw(node('h3', row.browse_group), next);
        }
      }
      day = row.browse_group;
      draw(card, next);
    }
  }
  /** @param {Row[]} photos @param {boolean} start @param {boolean} end */
  function place(photos, start, end) {
    if (!group || byDay) between(photos, start, end);
    else if (start) separately();
    if (focused?.isConnected) focused.querySelector('button')?.focus({preventScroll:true});
  }
  return {lift, place};
}

/** The clip card that has the focus and its place on screen, to give both back after the grid is rebuilt. */
export function focusedVideo() {
  const card = document.activeElement?.closest('.lv-video');
  return card ? {id:card.getAttribute('data-video'), top:card.getBoundingClientRect().top} : undefined;
}
/** @param {ReturnType<typeof focusedVideo>} video @param {boolean} scroll whether no photo keeps the grid in place */
export function focusVideo(video, scroll) {
  // The user may have moved on to another control while the grid was loading.
  if (document.activeElement && document.activeElement !== document.body) return;
  const card = video && results.querySelector('.lv-video[data-video="' + video.id + '"]');
  if (!card) return;
  if (scroll) align(card, video.top);
  card.querySelector('button')?.focus({preventScroll:true});
}
