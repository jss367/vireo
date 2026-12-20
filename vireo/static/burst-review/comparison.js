import { bindRanking } from './ranking.js';

/** @type {ReturnType<typeof bindRanking> | undefined} */
let ranking;

// One comparison surface per page. The host owns selection, staged decisions,
// and image transforms. Navigation and filtering never change save membership.
/** @typedef {{id:number, filename?:string}} BurstFrame */
/**
 * @typedef {object} BurstHost
 * @property {() => BurstFrame[]} available
 * @property {() => BurstFrame[]} all
 * @property {() => number | null} selected
 * @property {(id:number) => boolean} isSelected
 * @property {() => Set<number>} picks
 * @property {() => Set<number>} rejects
 * @property {() => string} [counts]
 * @property {() => boolean} busy
 * @property {(id:number) => void} select
 * @property {(id:number, action:string) => void} decide
 * @property {(photo:BurstFrame) => string} thumbnail
 * @property {(text:string) => string} escape
 * @property {() => void} transform
 * @property {(size:{width:number, height:number} | null) => boolean} setSize
 * @property {(scroll:HTMLElement, count:number) => void} fitGrid
 * @property {() => void} autoSize
 * @property {(width:number) => void} tileSize
 * @property {() => void} fit
 * @property {() => void} eyes
 * @property {(direction:string) => void} zoom
 */
/** @type {BurstHost} */
let host;

/** @typedef {'grid' | 'pair' | 'single'} BurstLayout */
/** @type {BurstLayout} */
let layout = 'grid';
/** @type {Set<number> | null} */
let shortlist = null;
/** @type {number | null} */
let reference = null;
let referenceOnLeft = true;

/** @param {string} id */
function burstElement(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

export function resetBurstComparison(keepLayout = false) {
  ranking?.close();
  if (!keepLayout) layout = 'grid';
  shortlist = null;
  reference = null;
  referenceOnLeft = true;
  burstElement('grmScroll').scrollTop = 0;
  burstElement('grmFilmstrip').replaceChildren();
  burstElement('grmOverlay').dataset.layout = layout;
  host.setSize(null);
}

export function comparisonItems() {
  return host.available().filter(photo => !shortlist || shortlist.has(photo.id));
}

export function inComparisonGrid() {
  return layout === 'grid';
}

/** @param {number} id */
function comparisonIsReference(id) {
  return layout === 'pair' && reference === id;
}

export function pairReference() {
  return layout === 'pair' ? reference : null;
}

function swapReference() {
  reference = host.selected();
  referenceOnLeft = !referenceOnLeft;
}

/** @param {number} id */
export function focusBurstFrame(id) {
  if (comparisonIsReference(id)) swapReference();
  host.select(id);
  const active = burstElement('grmCandidates').querySelector('.current');
  active?.scrollIntoView({block: 'nearest', inline: 'nearest'});
}

/** @param {number} delta */
export function stepBurstFrame(delta) {
  const items = comparisonItems().filter(photo => !comparisonIsReference(photo.id));
  const index = items.findIndex(photo => photo.id === host.selected());
  const next = items[index + delta];
  if (next) focusBurstFrame(next.id);
  else if (layout === 'pair' && items.length === 1 && reference && (delta < 0) === referenceOnLeft) {
    focusBurstFrame(reference);
  }
}

/** @param {BurstLayout} next @param {number|null} [pinId] */
export function showBurstLayout(next, pinId) {
  const items = comparisonItems();
  if (!items.length || (next === 'pair' && items.length < 2)) return;
  const active = items.find(p => p.id === host.selected()) || items[0];
  if (!active) return;
  if (next === 'pair' && layout !== 'pair') {
    const others = items.filter(p => p !== active);
    const pin = others.find(p => p.id === pinId) || others.find(p => host.isSelected(p.id))
      || others.find(p => host.picks().has(p.id)) || others[0];
    reference = pin?.id ?? null;
    referenceOnLeft = true;
  }
  layout = next;
  // Reduce the keyboard target to the active frame before hiding any selection.
  focusBurstFrame(active.id);
}

function toggleShortlist() {
  // Freeze membership while the photographer reconsiders each pick.
  shortlist = shortlist ? null : new Set(host.picks());
  showBurstLayout('grid');
}

/** @param {number} id @param {string} action */
export function stageFrameDecision(id, action) {
  if (host.busy()) return;
  if (comparisonIsReference(id)) swapReference();
  host.decide(id, action);
}

/** @param {BurstFrame[]} items */
function updateBurstFilm(items) {
  const film = burstElement('grmFilmstrip');
  film.hidden = layout === 'grid';
  if (film.hidden) return;
  const images = items.map(p => p.id).join(',');
  if (film.dataset.frames !== images || !film.childElementCount) {
    film.dataset.frames = images;
    film.innerHTML = items.map(p =>
      '<button type="button" data-frame="' + p.id + '" title="' + host.escape(p.filename || '') + '">' +
      '<img src="' + host.escape(host.thumbnail(p)) + '" loading="lazy" alt=""><span></span></button>'
    ).join('');
  }
  const numbers = new Map(host.all().map((p, index) => [p.id, index + 1]));
  const buttons = film.querySelectorAll('button');
  buttons.forEach(button => {
    const id = Number(button.dataset.frame);
    const active = id === host.selected();
    const flag = frameFlag(id);
    button.dataset.flag = flag;
    button.setAttribute('aria-pressed', String(active));
    button.classList.toggle('reference', comparisonIsReference(id));
    const label = button.querySelector('span');
    const text = String(numbers.get(id)) + (flag === 'keep' ? ' ✓' : flag ? ' ×' : '');
    if (label && label.textContent !== text) label.textContent = text;
  });
  film.querySelector('[aria-pressed="true"]')?.scrollIntoView({block: 'nearest', inline: 'nearest'});
}

function updateFrameSize() {
  const scroll = burstElement('grmScroll');
  if (layout === 'grid') {
    const changed = host.setSize(null);
    host.fitGrid(scroll, comparisonItems().length);
    return changed;
  }
  const count = layout === 'pair' ? 2 : 1;
  // Account for the grid's outer padding, gap, card border and decision row.
  const width = Math.max(80, Math.floor((scroll.clientWidth - 25 - (count - 1) * 10) / count) - 4);
  const height = Math.max(90, scroll.clientHeight - 80);
  return host.setSize({width, height});
}

/** @param {number} id */
function frameFlag(id) {
  return host.picks().has(id) ? 'keep' : host.rejects().has(id) ? 'reject' : '';
}

/** @param {HTMLElement} card @param {number} id */
function updateFrameCard(card, id) {
  const pinned = comparisonIsReference(id);
  const active = id === host.selected();
  card.hidden = (shortlist !== null && !shortlist.has(id)) || (layout !== 'grid' && !active && !pinned);
  card.classList.toggle('current', active);
  card.classList.toggle('selected', host.isSelected(id));
  card.style.order = layout === 'pair' && pinned === referenceOnLeft ? '-1' : '';
  const badge = card.querySelector('.grm-card-data');
  const number = (pinned ? 'Reference · ' : '') + card.dataset.number;
  if (badge && badge.textContent !== number) badge.textContent = number;
  const flag = frameFlag(id);
  if (card.dataset.flag === flag) return;
  card.dataset.flag = flag;
  card.querySelectorAll('button[data-vote]').forEach(button => {
    const vote = /** @type {HTMLElement} */ (button).dataset.vote;
    if (vote === 'clear') return;
    button.setAttribute('aria-pressed', String(vote === flag));
    const label = button.querySelector('span');
    if (label) label.textContent = vote === 'keep' ? (flag === vote ? 'Kept' : 'Keep')
      : (flag === vote ? 'Rejected' : 'Reject');
  });
}

export function syncBurstComparison() {
  const all = host.available();
  const kept = host.picks().size;
  const rejected = host.rejects().size;
  const counts = host.counts ? host.counts() : kept + ' picks, ' + rejected + ' rejects, ' +
    (all.length - kept - rejected) + ' unsorted';
  if (burstElement('grmCount').textContent !== counts) burstElement('grmCount').textContent = counts;
  let items = comparisonItems();
  const current = host.selected();
  if (shortlist && (!items.length || (current && !shortlist.has(current)))) {
    shortlist = null;
    items = all;
  }
  ranking?.sync(items.map(p => p.id), host.busy(), current);
  if (!host.selected() || (items.length < 2 && layout === 'pair')) layout = 'grid';
  if (layout === 'pair' && !items.some(p => p.id === reference && p.id !== host.selected())) {
    reference = items.find(p => p.id !== host.selected())?.id ?? null;
  }
  const overlay = burstElement('grmOverlay');
  overlay.dataset.layout = layout;
  overlay.querySelectorAll('button[data-layout]').forEach(el => {
    const button = /** @type {HTMLButtonElement} */ (el);
    button.setAttribute('aria-pressed', String(layout === button.dataset.layout));
    button.disabled = items.length < (button.dataset.layout === 'pair' ? 2 : 1);
  });
  const picks = /** @type {HTMLButtonElement} */ (burstElement('grmShortlist'));
  picks.textContent = shortlist ? 'All frames (' + all.length + ')' : 'Compare picks';
  picks.disabled = !shortlist && host.picks().size < 2;
  picks.title = shortlist ? 'Return to the whole burst. Apply includes changes to hidden frames.'
    : 'Compare two or more picks. Frames stay in view as you change your decisions.';
  burstElement('grmShortlistInfo').hidden = !shortlist;
  picks.setAttribute('aria-pressed', String(!!shortlist));
  const slider = overlay.querySelector('.grm-thumb-control');
  if (slider instanceof HTMLElement) slider.hidden = layout !== 'grid';
  overlay.querySelectorAll('.grm-card').forEach(el => {
    const card = /** @type {HTMLElement} */ (el);
    updateFrameCard(card, Number(card.dataset.photoId));
  });
  updateBurstFilm(items);
  if (updateFrameSize()) host.transform();
}

/** @param {boolean} visible */
export function showBurstInspector(visible) {
  const button = burstElement('grmExpand');
  burstElement('grmLoupe').hidden = !visible;
  button.textContent = visible ? 'Hide inspector' : 'Show inspector';
  button.setAttribute('aria-pressed', String(!visible));
  updateFrameSize();
  host.transform();
}

/** @param {BurstHost} adapter */
export function bindBurstComparison(adapter) {
  host = adapter;
  ranking = bindRanking(() => comparisonItems().map(p => p.id), id => {
    if (!host.busy() && comparisonItems().some(p => p.id === id)) focusBurstFrame(id);
  });
  burstElement('grmThumbSizeSlider').addEventListener('input', event => {
    if (event.target instanceof HTMLInputElement) host.tileSize(event.target.valueAsNumber);
  });
  const toolbar = burstElement('grmToolbar');
  toolbar.addEventListener('click', event => {
    const button = event.target instanceof Element && event.target.closest('button');
    if (!button) return;
    if (button.id === 'grmExpand') return showBurstInspector(!!burstElement('grmLoupe').hidden);
    if (host.busy()) return;
    const mode = button.dataset.layout;
    if (mode === 'pair' || mode === 'grid' || mode === 'single') showBurstLayout(mode);
    if (button.id === 'grmShortlist') toggleShortlist();
    if (button.id === 'grmEyeAlignBtn') host.eyes();
    if (button.id === 'grmFitFrames') host.fit();
    if (button.id === 'grmAutoSize') {
      host.autoSize();
      updateFrameSize();
    }
    if (button.dataset.zoom) host.zoom(button.dataset.zoom);
  });
  burstElement('grmFilmstrip').addEventListener('click', event => {
    const button = event.target instanceof Element && event.target.closest('button');
    if (button && !host.busy()) focusBurstFrame(Number(button.dataset.frame));
  });
  new ResizeObserver(() => {
    if (burstElement('grmScroll').clientWidth && updateFrameSize()) host.transform();
  }).observe(burstElement('grmScroll'));
}
