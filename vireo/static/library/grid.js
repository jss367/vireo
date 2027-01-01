import {dialog, el, failure, input, results} from './controls.js';
import {showSelection} from './actions-menu.js';
import {compare} from './selection.js';
import {bindKeys, matches, plain, reviewKey} from './keyboard.js';
import {firstColumn, firstVisibleCard, keepPosition} from './scroll.js';

/** @typedef {Record<string, any>} Row */
/** @typedef {ReturnType<typeof import('./scroll.js').showGrid>} Grid */
const cards = results.getElementsByClassName('lv-card');

/** @param {Element|null} item @returns {number} */
function index(item) { return Array.prototype.indexOf.call(cards, item); }

/** @param {Element|null} card */
export function focusCard(card) {
  if (!card?.isConnected || document.activeElement?.closest('#similarOverlay,#pipelineOverlay')) return;
  card.querySelector('button')?.focus({preventScroll:true});
  card.scrollIntoView({block:'nearest'});
}

// Keep the position for Space and arrow navigation after deselection.
// Only a focused photo button can act as an implicit target for edits.
function focusCheckbox(card = document.activeElement?.closest('.lv-frame,.lv-card')) {
  card?.querySelector('input')?.focus({preventScroll:true});
}

/** @param {Row} row @returns {number[]} */
export function members(row) {
  return row.members?.length ? [row.id, ...row.members.filter(/** @param {number} id */ id => id !== row.id)] : [row.id];
}

/** @param {HTMLInputElement} tick @param {Row} row @param {Set<number>} selected */
export function checkCard(tick, row, selected) {
  const ids = members(row);
  tick.checked = ids.every(id => selected.has(id));
  tick.indeterminate = !tick.checked && ids.some(id => selected.has(id));
  tick.title = (tick.checked ? 'Deselect ' : 'Select ') +
    (ids.length > 1 ? 'all ' + ids.length.toLocaleString() + ' frames' : 'photo');
}

/** @param {Row[]} rows @param {Set<number>} selected @param {()=>void} changed */
function selection(rows, selected, changed) {
  let revision = 0;
  let selecting = false;
  const menu = el('actionMenu');
  function cancelAll() {
    revision++;
    if (!selecting) return;
    selecting = false;
    menu.inert = false;
    changed();
  }
  /** @type {Row|undefined} */ let anchor;
  /** @type {Set<number>|undefined} */ let base;
  function paint() {
    cancelAll();
    rows.forEach((row,i) => {
      const tick = cards.item(i)?.querySelector('input');
      if (tick) checkCard(tick, row, selected);
      for (const frame of cards.item(i)?.querySelectorAll('.lv-frame') || []) {
        const checkbox = frame.querySelector('input');
        if (checkbox) checkCard(checkbox, {id:Number(frame.getAttribute('data-photo'))}, selected);
      }
    });
    changed();
  }
  function clear() {
    cancelAll();
    anchor = base = undefined;
    if (!selected.size) return;
    selected.clear();
    paint();
  }
  /** @param {Row} row */
  function toggle(row) {
    anchor = row;
    base = undefined;
    const ids = members(row);
    const remove = ids.every(id => selected.has(id));
    for (const id of ids) {
      if (remove) selected.delete(id);
      else selected.add(id);
    }
    paint();
  }
  /** @param {Row} row @param {Row} from */
  function range(row, from) {
    anchor ??= from;
    base ??= new Set(selected);
    const order = rows.flatMap(item => item.frames ? [item,...item.frames] : [item]);
    let start = order.indexOf(anchor);
    const end = order.indexOf(row);
    if (start < 0) { start = end; anchor = row; }
    selected.clear();
    for (const id of base) selected.add(id);
    for (const item of order.slice(Math.min(start,end), Math.max(start,end)+1)) {
      if (item.frames && item !== row && item !== anchor) continue;
      for (const id of members(item)) selected.add(id);
    }
    paint();
  }
  /** @param {()=>Promise<number[]>} read */
  async function all(read) {
    const seq = ++revision;
    selecting = true;
    changed();
    menu.inert = true;
    showSelection(selected.size, true);
    try {
      const ids = await read();
      if (seq !== revision || dialog.open) return;
      anchor = base = undefined;
      selected.clear();
      for (const id of ids) selected.add(id);
      paint();
    } finally {
      if (seq === revision) cancelAll();
    }
  }
  /** @param {Row} row */
  function start(row) {
    cancelAll();
    anchor = row;
    base = undefined;
  }
  // Opening a photo in a checked group must keep the rest of the group.
  /** @param {Row} row */
  function activate(row) {
    start(row);
    const ids = members(row);
    if (ids.every(id => selected.has(id))) return;
    selected.clear();
    for (const id of ids) selected.add(id);
    paint();
    return true;
  }
  return {activate, toggle, range, clear, all, start, cancelAll, pending:() => selecting};
}

// Follow rendered rows, including short rows on either side of a heading.
// Shift+arrow selects photos, so it steps over the videos between them.
/** @param {Element} from @param {string} key @param {boolean} photosOnly @returns {Element|null} */
function adjacent(from, key, photosOnly) {
  const step = key === 'ArrowLeft' || key === 'ArrowUp' ? -1 : 1;
  const tiles = [...results.querySelectorAll('.lv-card,.lv-video')]
    .filter(tile => !photosOnly || tile === from || tile.matches('.lv-card'));
  const start = tiles.indexOf(from);
  if (key === 'ArrowLeft' || key === 'ArrowRight') return tiles[start+step] || null;
  const origin = from.getBoundingClientRect();
  /** @type {DOMRect|undefined} */ let nearest;
  /** @type {Element|null} */ let target = null;
  for (let i = start+step; i >= 0 && i < tiles.length; i += step) {
    const card = tiles[i];
    if (!card) break;
    const rect = card.getBoundingClientRect();
    if (rect.top === origin.top) continue;
    if (nearest && (rect.top !== nearest.top || Math.abs(rect.left-origin.left) >= Math.abs(nearest.left-origin.left))) break;
    nearest = rect;
    target = card;
  }
  return target;
}

/** @param {AbortSignal} signal @param {ReturnType<typeof selection>} select
 *  @param {(target:Element|null)=>Row|undefined} item @param {Set<number>} selected */
function bindPointer(signal, select, item, selected) {
  // A double-click creates a check on its first click. Only that check
  // follows the viewer. Checks made before opening are a deliberate batch.
  let firstClick = 0, opened = 0;
  /** @param {MouseEvent} event */
  function pointer(event) {
    if (!(event.target instanceof Element)) return;
    if (event.target.closest('.lv-stack') && !event.target.closest('.lv-frame')) return;
    const card = event.target.closest('.lv-frame,.lv-card');
    const row = item(card);
    if (!row) return;
    const first = firstClick;
    firstClick = opened = 0;
    if (event.type === 'contextmenu') {
      select.activate(row);
      focusCard(card);
      return;
    }
    const toggle = event.metaKey || event.ctrlKey || event.target instanceof HTMLInputElement;
    // Let the button open on keyboard/assistive activation or the second
    // click of a double-click. The first click selects immediately.
    if (!toggle && !event.shiftKey && (event.detail === 0 || event.detail === 2)) {
      if (event.detail === 2 && first === row.id) opened = first;
      select.start(row);
      return;
    }
    event.stopPropagation();
    if (event.shiftKey) select.range(row, item(document.activeElement) || row);
    else if (toggle) select.toggle(row);
    else if (select.activate(row)) firstClick = row.id;
    // Scrolling a partially visible card here would move the second click.
    if (selected.size) card?.querySelector('button')?.focus({preventScroll:true});
    else focusCheckbox(card);
  }
  results.addEventListener('contextmenu', pointer, {capture:true, signal});
  results.addEventListener('click', pointer, {capture:true, signal});
  results.parentElement?.addEventListener('click', event => {
    if (event.target === results || event.target === event.currentTarget) select.clear();
  }, {signal});
  /** @param {Element} card */
  return card => {
    if (opened && opened !== Number(card.getAttribute('data-photo'))) select.clear();
    opened = 0;
  };
}

/**
 * @param {{grid:Grid, rows:Row[], photos:boolean, signal:AbortSignal,
 *   selected:Set<number>, changed:()=>void, read:()=>Promise<number[]>,
 *   inspect:(id:number)=>boolean, open:(row:Row, full:boolean)=>Promise<void>, review:import('./keyboard.js').Review}} options
 */
export function bindGrid({grid, rows, photos, signal, selected, changed, read, open, review, inspect}) {
  const select = selection(rows, selected, changed);
  signal.addEventListener('abort',select.cancelAll,{once:true});
  /** @param {Element|null} target */
  function item(target) {
    const row = rows[index(target?.closest('.lv-card') || null)];
    const id = target?.closest('.lv-frame')?.getAttribute('data-photo');
    return id ? row?.frames?.find(/** @param {Row} frame */ frame => frame.id === Number(id)) : row;
  }
  const focused = () => document.activeElement?.closest('.lv-card,.lv-video') || null;
  const returned = photos ? bindPointer(signal, select, item, selected) : undefined;

  function targets() {
    if (selected.size) return [...selected];
    const button = document.activeElement?.closest('.lv-card > button:first-child,.lv-frame > button:first-child');
    const row = photos && button && item(button);
    return row ? members(row) : [];
  }

  /** @param {string} key @param {boolean} [extend] */
  async function move(key, extend = false) {
    const from = focused();
    let target = from ? adjacent(from,key,extend) :
      firstVisibleCard(results.querySelectorAll(extend ? '.lv-card' : '.lv-card,.lv-video'));
    if (from && !target) {
      const edge = key === 'ArrowLeft' || key === 'ArrowUp' ? grid.previous : grid.next;
      if (!edge.more()) return false;
      await edge.load();
      if (signal.aborted || dialog.open || focused() !== from) return;
      target = adjacent(from,key,extend);
    }
    if (target?.matches('.lv-video')) {
      select.clear();
      return focusCard(target);
    }
    const row = rows[index(target)];
    if (!row) return false;
    if (extend && photos) select.range(row, rows[index(from)] || row);
    else { select.clear(); select.start(row); }
    focusCard(target);
  }

  bindKeys(signal, false, event => {
    if (plain(event) && event.key === 'Escape' && (selected.size || select.pending())) {
      select.clear();
      focusCheckbox();
      return true;
    }
    if (document.activeElement?.closest('.lv-stack') && !document.activeElement.closest('.lv-frame')) return false;
    const row = item(document.activeElement);
    if (photos && matches(event,'select_all')) {
      if (!event.repeat) void select.all(read).catch(failure);
      return true;
    }
    if (photos && matches(event,'compare') && selected.size > 1) {
      if (!event.repeat && !select.pending()) void compare([...selected]);
      return true;
    }
    const edit = photos && (matches(event, 'clear_grid')
      ? /** @type {const} */ ({action:'rating',value:0}) : reviewKey(event));
    if (edit) {
      if (select.pending()) return true;
      const ids = targets();
      if (!ids.length) return false;
      if (!event.repeat) review(ids, edit);
      return true;
    }
    if (!plain(event)) return false;
    if (event.key.startsWith('Arrow')) void move(event.key, event.shiftKey).catch(failure);
    else if (event.shiftKey || !row || event.repeat) return false;
    else if (event.key === 'i' && photos) inspect(row.id);
    else if (event.key === ' ' && photos) {
      select.toggle(row);
      if (!selected.size) focusCheckbox();
    } else if (event.key === 'e' || event.key === 'v' || event.key === 'f' ||
             (event.key === 'Enter' && event.target instanceof HTMLInputElement)) {
      select.start(row);
      const frame = document.activeElement?.closest('.lv-frame');
      const photo = frame ? {...row, cover:rows[index(focused())]} : row;
      if (!event.repeat) void open(photo,event.key === 'f').catch(failure);
    } else return false;
    return true;
  });
  return {clear:select.clear, pending:select.pending, move, targets, returned};
}

const size = input('viewSize');
function resize() {
  firstColumn();
  results.style.setProperty('--lv-size', size.value + 'px');
}

/** @param {number} initial */
export function initSize(initial) {
  size.value = localStorage.getItem('vireo.library.viewSize') || window.VireoViewPreferences.read('vireo.browse.thumbSize') ||
    String(initial || size.value);
  resize();
}
size.addEventListener('input', () => keepPosition(resize));
size.addEventListener('change', () => localStorage.setItem('vireo.library.viewSize', size.value));
