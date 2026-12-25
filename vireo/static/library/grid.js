import {dialog, el, failure, input, results} from './controls.js';
import {showSelection} from './actions-menu.js';
import {compare} from './selection.js';
import {bindKeys, matches, plain, reviewKey} from './keyboard.js';
import {firstVisibleCard, keepPosition} from './scroll.js';

/** @typedef {Record<string, any>} Row */
/** @typedef {ReturnType<typeof import('./scroll.js').showGrid>} Grid */
const cards = results.getElementsByClassName('lv-card');

/** @param {Element|null} item @returns {number} */
function index(item) { return Array.prototype.indexOf.call(cards, item); }

/** @param {Element|null} card */
export function focusCard(card) {
  if (!card?.isConnected) return;
  card.querySelector('button')?.focus({preventScroll:true});
  card.scrollIntoView({block:'nearest'});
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
        if (checkbox) checkbox.checked = selected.has(Number(frame.getAttribute('data-photo')));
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
  return {toggle, range, clear, all, start, cancelAll, pending:() => selecting};
}

// Follow rendered rows, including short rows on either side of a heading.
/** @param {Element} from @param {string} key */
function adjacent(from, key) {
  const step = key === 'ArrowLeft' || key === 'ArrowUp' ? -1 : 1;
  const start = index(from);
  if (key === 'ArrowLeft' || key === 'ArrowRight') return cards.item(start+step);
  const origin = from.getBoundingClientRect();
  /** @type {DOMRect|undefined} */ let nearest;
  /** @type {Element|null} */ let target = null;
  for (let i = start+step; i >= 0 && i < cards.length; i += step) {
    const card = cards.item(i);
    if (!card) break;
    const rect = card.getBoundingClientRect();
    if (rect.top === origin.top) continue;
    if (nearest && (rect.top !== nearest.top || Math.abs(rect.left-origin.left) >= Math.abs(nearest.left-origin.left))) break;
    nearest = rect;
    target = card;
  }
  return target;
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
  const focused = () => document.activeElement?.closest('.lv-card') || null;
  results.addEventListener('contextmenu', event => {
    if (!photos || !(event.target instanceof Element)) return;
    if (event.target.closest('.lv-stack') && !event.target.closest('.lv-frame')) return;
    const card = event.target.closest('.lv-frame,.lv-card');
    const row = item(card);
    if (!row) return;
    select.start(row);
    if (!members(row).every(id => selected.has(id))) {
      selected.clear();
      select.toggle(row);
    }
    focusCard(card);
  }, {capture:true, signal});
  results.addEventListener('click', event => {
    if (!photos || !(event.target instanceof Element)) return;
    if (event.target.closest('.lv-stack') && !event.target.closest('.lv-frame')) return;
    const card = event.target.closest('.lv-frame,.lv-card');
    const row = item(card);
    if (!row) return;
    if (!event.shiftKey && !event.metaKey && !event.ctrlKey && !(event.target instanceof HTMLInputElement)) {
      select.start(row);
      return;
    }
    event.stopPropagation();
    if (event.shiftKey) select.range(row, rows[index(focused())] || row);
    else select.toggle(row);
    focusCard(card);
  }, {capture:true, signal});

  /** @param {string} key @param {boolean} [extend] */
  async function move(key, extend = false) {
    const from = focused();
    let target = from ? adjacent(from,key) : firstVisibleCard();
    if (from && !target) {
      const edge = key === 'ArrowLeft' || key === 'ArrowUp' ? grid.previous : grid.next;
      if (!edge.more()) return false;
      await edge.load();
      if (signal.aborted || dialog.open || focused() !== from) return;
      target = adjacent(from,key);
    }
    const row = rows[index(target)];
    if (!row) return false;
    if (extend && photos) select.range(row, rows[index(from)] || row);
    else { select.clear(); select.start(row); }
    focusCard(target);
  }

  bindKeys(signal, false, event => {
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
    const edit = photos && reviewKey(event);
    if (edit && select.pending()) return true;
    if (edit && (selected.size || row)) {
      if (!event.repeat) review(selected.size ? [...selected] : row ? [...members(row)] : [],edit);
      return true;
    }
    if (!plain(event)) return false;
    if (event.key.startsWith('Arrow')) void move(event.key, event.shiftKey).catch(failure);
    else if (event.key === 'Escape' && (selected.size || select.pending())) select.clear();
    else if (event.shiftKey || !row) return false;
    else if (event.key === 'i' && photos) inspect(row.id);
    else if (event.key === ' ' && photos) select.toggle(row);
    else if (event.key === 'e' || event.key === 'f' ||
             (event.key === 'Enter' && event.target instanceof HTMLInputElement)) {
      select.start(row);
      const frame = document.activeElement?.closest('.lv-frame');
      const photo = frame ? {...row, cover:rows[index(focused())]} : row;
      if (!event.repeat) void open(photo,event.key === 'f').catch(failure);
    } else return false;
    return true;
  });
  return {clear:select.clear, pending:select.pending, move};
}

const size = input('viewSize');
function resize() {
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
