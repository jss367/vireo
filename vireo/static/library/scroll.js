import {button, el, node, results} from './controls.js';

/** @typedef {Record<string, any>} Row */

const library = el('library');
const main = /** @type {HTMLElement} */ (results.parentElement);
const cards = results.getElementsByClassName('lv-card');
const toolbar = /** @type {HTMLElement} */ (main.querySelector('.lv-search'));

// Toolbar and filter controls take focus before their change events. Retain
// the last photo the user touched while it is on screen.
/** @type {HTMLElement|null} */
let engaged = null;
// Filter controls can shrink before their change callback. Keep the last
// painted offset while the browser reflows the bar above a scrolled grid.
/** @type {{item:HTMLElement,top:number}|undefined} */
let painted;
/**
 * Where to put which photo when filters come off. Without a touched photo on
 * screen, go to the checked one, even after the user has scrolled away from it.
 * @param {number} [checked]
 */
export function filterPosition(checked = 0) {
  const touched = onScreen(engaged);
  const target = !touched && checked && results.querySelector('.lv-card[data-photo="' + checked + '"]');
  const item = target instanceof HTMLElement && onScreen(target) ? target : anchorCard();
  if (!item?.dataset.photo) return;
  if (checked && !touched && item !== target) return {photo:String(checked),top:middle(item)};
  return {photo:item.dataset.photo,top:painted?.item === item ? painted.top : item.getBoundingClientRect().top};
}
// The top a card of this height needs to sit halfway down the visible grid.
/** @param {HTMLElement} card */
function middle(card) {
  const bounds = library.getBoundingClientRect();
  const top = Math.max(bounds.top, toolbar.getBoundingClientRect().bottom);
  return Math.max(top, (top + bounds.bottom - card.getBoundingClientRect().height) / 2);
}
/** @param {Event} event */
function engage(event) {
  if (event.target instanceof Element) engaged = event.target.closest('.lv-frame,.lv-card');
}
results.addEventListener('focusin',engage);
results.addEventListener('pointerdown',engage);

// Search suggestions take room above the grid. Put them away when the user
// scrolls down the photos, so they don't stay open over the results. Typing
// brings them back, and the new results then load from the top.
const pinned = /** @type {HTMLElement} */ (toolbar.parentElement);
let offset = 0;
function scrolled() { return main.scrollTop + library.scrollTop; }
/** @param {boolean} hidden */
function setSuggestions(hidden) {
  if (pinned.classList.contains('lv-scrolled') === hidden) return;
  if (scrolled()) keepPosition(() => pinned.classList.toggle('lv-scrolled', hidden));
  else pinned.classList.toggle('lv-scrolled', hidden);
  offset = scrolled();
}
function hideSuggestions() {
  const before = offset;
  offset = scrolled();
  if (offset > before) setSuggestions(true);
}
main.addEventListener('scroll',hideSuggestions,{passive:true});
library.addEventListener('scroll',hideSuggestions,{passive:true});
pinned.addEventListener('input',() => setSuggestions(false),true);
pinned.addEventListener('focusin',event => {
  if (!scrolled() && event.target === el('findPhotos')) setSuggestions(false);
});

/** @param {Element|null|undefined} item */
export function onScreen(item) {
  const rect = item?.isConnected && item.getBoundingClientRect();
  return !!rect && rect.bottom > toolbar.getBoundingClientRect().bottom &&
    rect.top < library.getBoundingClientRect().bottom;
}
export function anchorCard() {
  return onScreen(engaged) ? engaged : firstVisibleCard();
}

export function resetScroll() {
  engaged = null;
  painted = undefined;
  main.scrollTop = library.scrollTop = 0;
}

/** The first photo card in sight, or the first of the given tiles. @param {ArrayLike<Element>} tiles */
export function firstVisibleCard(tiles = cards) {
  const top = Math.max(library.getBoundingClientRect().top, toolbar.getBoundingClientRect().bottom);
  let lo = 0, hi = tiles.length;
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2);
    const card = tiles[mid];
    if (card && card.getBoundingClientRect().bottom <= top) lo = mid + 1;
    else hi = mid;
  }
  return /** @type {HTMLElement|null} */ (tiles[lo] || null);
}

// Prefer a neighbor that is not being tagged. The checked photo may leave
// the view, and the user can keep scrolling while the new page is in flight.
/** @param {(id:number)=>boolean} keep */
export function editPosition(keep) {
  const first = firstVisibleCard();
  if (!first) return;
  let item = first;
  for (let row = first; row && onScreen(row);) {
    if (row.dataset.photo && keep(Number(row.dataset.photo))) { item = row; break; }
    const next = row.nextElementSibling;
    if (!(next instanceof HTMLElement)) break;
    row = next;
  }
  return {photo:item.dataset.photo || '', top:item.getBoundingClientRect().top, page:Number(item.dataset.page)};
}

// A batch can start halfway across a row. When earlier batches drop out
// of the DOM, start this batch in the same column until they load again.
/** @param {Row[]} photos @param {number} page */
export function survivingPosition(photos, page) {
  const ids = new Set(photos.map(row => row.id));
  const position = editPosition(id => ids.has(id));
  if (!position || !photos[0] || page === 1) return position;
  const first = results.querySelector('.lv-card[data-photo="' + photos[0].id + '"]');
  if (!first) return position;
  const box = first.getBoundingClientRect();
  const gap = parseFloat(getComputedStyle(results).columnGap);
  const column = 1 + Math.round((box.left - results.getBoundingClientRect().left) / (box.width + gap));
  return {...position,column};
}

// Browser Back and Forward use the same entries and popstate handler.
const previousView = /** @type {HTMLButtonElement} */ (el('previousView'));
const nextView = /** @type {HTMLButtonElement} */ (el('nextView'));
// WebKit can leave navigation.entries() unchanged after pushState. Track
// our own steps and carry the forward limit on the current entry for reload.
let lastStep = history.state?.lastViewStep ?? 0;

function syncHistory() {
  const step = history.state?.viewStep ?? 0;
  lastStep = Math.max(lastStep,step);
  // An older entry predates later pushes. Persist its new Forward limit
  // before a reload, without rewriting unchanged entries on every step.
  if (history.state?.scope && history.state.lastViewStep !== lastStep) saveViewHistory(history.state);
  previousView.disabled = step === 0 || history.length <= 1;
  nextView.disabled = step >= lastStep;
  el('viewHistory').hidden = previousView.disabled && nextView.disabled;
}

for (const [control, direction] of /** @type {const} */ ([[previousView,-1],[nextView,1]])) {
  control.addEventListener('click', () => {
    if (!results.inert) savePosition();
    history.go(direction);
  });
}
window.addEventListener('popstate',syncHistory);
window.addEventListener('pageshow',syncHistory);

// WebKit can temporarily reject both history methods during rapid filter
// changes. Losing a Back step must not leave the grid on the previous query.
/** @param {Row} state @param {URL} [url] @param {boolean} [push] */
export function saveViewHistory(state, url, push = false) {
  try {
    const step = history.state?.viewStep ?? 0;
    if (push) {
      history.pushState({...state,viewStep:step + 1,lastViewStep:step + 1}, '', url);
      lastStep = step + 1;
      syncHistory();
    } else history.replaceState({...state,viewStep:step,lastViewStep:lastStep}, '', url);
  } catch (error) {
    if (!(error instanceof DOMException && error.name === 'SecurityError')) throw error;
  }
}

// A history entry can start halfway through a batch. Save a visible card
// before leaving the view so Back can go straight to its batch.
export function savePosition() {
  const item = firstVisibleCard();
  if (!item || !history.state?.scope) return;
  if (!main.scrollTop && !library.scrollTop && !history.state.position && item.dataset.page === '1') return;
  const position = {photo:item.dataset.photo || '', group:item.dataset.group, top:item.getBoundingClientRect().top};
  saveViewHistory({...history.state, page:Number(item.dataset.page), position});
  // At the top, let new arrivals appear above the previous first photo.
  if (main.scrollTop || library.scrollTop) return position;
}

/** @param {Element} item @param {number} top */
export function align(item, top) {
  const delta = item.getBoundingClientRect().top - top;
  const viewport = main.scrollHeight > main.clientHeight ? main : library;
  // WebKit truncates fractional offsets. Round in both directions so a
  // collapse and reopen don't move the same photo farther down each time.
  viewport.scrollTop += Math.round(delta);
}

// Measuring the same card on both sides of a prepend accounts for partial
// rows, shared group headings and any anchoring already done by the browser.
/** @param {() => void} update */
export function keepPosition(update) {
  // A prepend can rewrap a partial row. Keep the focused photo on screen
  // when it is visible, and let a user who has scrolled away stay there.
  const anchor = anchorCard();
  const top = anchor?.getBoundingClientRect().top;
  update();
  if (anchor && top != null) align(anchor, top);
}

/**
 * @param {Row[]} batch
 * @param {number} page
 * @param {(row:Row)=>HTMLElement} card
 */
function draw(batch, page, card, group = '') {
  const fragment = document.createDocumentFragment();
  for (const row of batch) {
    if (row.browse_group && row.browse_group !== group) {
      group = row.browse_group;
      fragment.append(node('h3', group));
    }
    const item = card(row);
    item.dataset.page = String(page);
    if (row.identity || row.contenders) item.dataset.group = row.identity || row.label;
    fragment.append(item);
  }
  return fragment;
}

export function firstColumn(column = 1) {
  const first = cards.item(0);
  if (first instanceof HTMLElement) first.style.gridColumnStart = column > 1 ? String(column) : '';
}

function trackWidth() {
  let width = results.clientWidth;
  let pinned = false;
  return () => {
    if (width !== results.clientWidth) firstColumn();
    if (width !== results.clientWidth && pinned && engaged?.isConnected && !document.querySelector('dialog[open]')) {
      engaged.scrollIntoView({block:'nearest'});
    }
    width = results.clientWidth;
    pinned = !!engaged && engaged === anchorCard();
    painted = engaged && pinned ? {item:engaged,top:engaged.getBoundingClientRect().top} : undefined;
  };
}

// The viewer shares this array. Keep existing nodes and decoded thumbnails
// in place and only draw the new cards.
/**
 * @param {Row[]} rows
 * @param {Row[]} batch
 * @param {number} page
 * @param {boolean} earlier
 * @param {(row:Row)=>HTMLElement} card
 */
function insert(rows, batch, page, earlier, card) {
  if (!batch.length) return;
  if (!rows.length) results.replaceChildren();
  if (earlier) {
    firstColumn();
    const group = rows[0]?.browse_group;
    if (group && group === batch.at(-1)?.browse_group) results.firstElementChild?.remove();
    results.prepend(draw(batch, page, card));
    rows.unshift(...batch);
  } else {
    results.append(draw(batch, page, card, rows.at(-1)?.browse_group));
    rows.push(...batch);
  }
}

/** @param {() => void} schedule @param {AbortSignal} signal @param {() => void} cancel */
function watchGrid(schedule, signal, cancel) {
  // In a narrow window the whole library scrolls, including the sidebar.
  results.addEventListener('focusin',schedule,{signal});
  main.addEventListener('scroll', schedule, {passive:true, signal});
  library.addEventListener('scroll', schedule, {passive:true, signal});
  const resize = new ResizeObserver(schedule);
  resize.observe(library);
  resize.observe(results);
  signal.addEventListener('abort', () => {
    resize.disconnect();
    cancel();
  }, {once:true});
}

/** @param {Row} data @param {number} size @param {AbortSignal} signal */
function earlierResults(data, size, signal) {
  const notice = node('small','','lv-earlier');
  notice.setAttribute('role','status');
  signal.addEventListener('abort', () => notice.remove(), {once:true});
  /** @param {number} first */
  function earlierNotice(first) {
    if (first <= 1 || !data.photos) return notice.remove();
    const unit = data.card_total == null ? 'photos' : 'cards';
    notice.textContent = 'Scroll up for ' + ((first - 1) * size).toLocaleString() + ' earlier ' + unit;
    toolbar.querySelector('.lv-view-controls')?.append(notice);
  }
  return earlierNotice;
}

/**
 * @param {{data:Row, page:number, size:number, signal:AbortSignal,
 *   card:(row:Row)=>HTMLElement, read:(page:number,anchor?:number)=>Promise<Row>,
 *   remember:(page:number)=>void, videos?:ReturnType<typeof import('./videos.js').videoTiles>}} options
 */
export function showGrid({data, page, size, signal, card, read, remember, videos}) {
  const rows = /** @type {Row[]} */ (data.photos || data.groups);
  const seen = new Set(rows.map(row => row.id));
  results.append(draw(rows, page, card));
  const earlierNotice = earlierResults(data,size,signal);
  earlierNotice(page);

  // A viewer step and a scroll can need the same batch at the same time.
  // Each end owns one request, including its retry after a failure.
  /** @param {boolean} earlier @param {HTMLElement} status */
  function edge(earlier, status) {
    let index = page;
    let more = earlier ? page > 1 : page * size < (data.card_total ?? data.total);
    let failed = false;
    /** @type {Promise<void>|undefined} */
    let pending;
    /** @param {() => void} update */
    function change(update) {
      if (earlier) keepPosition(update);
      else update();
    }
    async function extend() {
      const target = index + (earlier ? -1 : 1);
      change(() => { status.textContent = earlier ? 'Loading earlier results…' : 'Loading more results…'; });
      try {
        const next = await read(target);
        if (signal.aborted) return;
        // A live import can shift an offset. Separate groups can legitimately
        // share a cover photo, so only deduplicate individual photos.
        const batch = next.photos ? next.photos.filter(/** @param {Row} row */ row => !seen.has(row.id)) : next.groups;
        index = target;
        more = earlier ? index > 1 : index * size < (next.card_total ?? next.total);
        if (!(next.photos || next.groups).length) more = false;
        change(() => {
          status.replaceChildren();
          if (earlier) earlierNotice(target);
          videos?.lift();
          insert(rows, batch, target, earlier, card);
          placeVideos();
        });
        for (const row of batch) seen.add(row.id);
        failed = false;
        schedule();
      } catch (error) {
        if (signal.aborted) return;
        failed = true;
        const message = error instanceof Error ? error.message : 'Could not load more results.';
        change(() => status.replaceChildren(node('span', message), button('Retry', load)));
      } finally {
        pending = undefined;
      }
    }
    function load() {
      if (signal.aborted || !more) return;
      return pending ??= extend();
    }
    return {load, more:()=>more, auto:()=>{ if (!failed) void load(); }};
  }

  const previous = edge(true, el('earlierResults'));
  const next = edge(false, el('laterResults'));
  function placeVideos() { videos?.place(rows, !previous.more(), !next.more()); }
  placeVideos();
  let frame = 0;
  const keepVisible = trackWidth();
  function check() {
    frame = 0;
    // A hidden grid has zero height. It can't tell us to fetch another page.
    if (!results.getClientRects().length) return;
    keepVisible();
    const bounds = library.getBoundingClientRect();
    const grid = results.getBoundingClientRect();
    if (grid.top >= bounds.top - 800) previous.auto();
    if (grid.bottom <= bounds.bottom + 1200) next.auto();
    const visible = firstVisibleCard();
    if (visible) remember(Number(visible.dataset.page));
  }
  function schedule() {
    if (!frame && !signal.aborted) frame = requestAnimationFrame(check);
  }
  watchGrid(schedule, signal, () => cancelAnimationFrame(frame));
  schedule();
  // The saved card can be on the last row of this batch. Scrolling clamps
  // at the current end until the adjacent batch arrives.
  /** @param {{photo:string, group?:string, top:number, column?:number}} position */
  async function restore(position) {
    // Separate groups can use the same cover, or acquire a new one.
    const item = position.group ?
      results.querySelector('[data-group="' + CSS.escape(position.group) + '"]') :
      results.querySelector('[data-photo="' + CSS.escape(position.photo) + '"]');
    if (!item) return;
    firstColumn(position.column);
    align(item, position.top);
    const clamped = item.getBoundingClientRect().top;
    if (Math.abs(clamped - position.top) < 1) return;
    await (clamped > position.top ? next : previous).load();
    if (!signal.aborted && Math.abs(item.getBoundingClientRect().top - clamped) < 1) align(item, position.top);
  }
  return {previous, next, restore, read};
}
