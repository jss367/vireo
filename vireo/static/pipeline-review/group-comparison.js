// Browse selections and Process Review share the same burst session. Layout
// and shortlist are only views of that session. Apply still sees every member.
import { grmMoveCandidate, grmMovePick, grmMoveReject } from './group-changes.js';
import { _grmVisibleItems, grmSelect } from './group-render.js';
import { grmState } from './group-session.js';
import {
  grmApplyCardTransforms, grmFitFrames, grmFitGrid, grmSetComparisonSize, grmUseAutoSize, grmZoomFrames,
} from './group-viewport.js';
import { escapeAttr, thumbnailUrl } from './shared.js';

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

export function resetBurstComparison() {
  layout = 'grid';
  shortlist = null;
  reference = null;
  referenceOnLeft = true;
  burstElement('grmScroll').scrollTop = 0;
  burstElement('grmFilmstrip').replaceChildren();
  burstElement('grmOverlay').dataset.layout = layout;
  grmSetComparisonSize(null);
}

export function comparisonItems() {
  return _grmVisibleItems().filter(photo => !shortlist || shortlist.has(photo.id));
}

export function inComparisonGrid() {
  return layout === 'grid';
}

/** @param {number} id */
function comparisonIsReference(id) {
  return layout === 'pair' && reference === id;
}

/** @param {number} id @param {boolean} [reveal] */
export function focusBurstFrame(id, reveal = true) {
  if (comparisonIsReference(id)) {
    reference = grmState.selected;
    referenceOnLeft = !referenceOnLeft;
  }
  grmSelect(id, 'focus');
  if (!reveal) return;
  const active = burstElement('grmCandidates').querySelector('.current');
  active?.scrollIntoView({block: 'nearest', inline: 'nearest'});
}

/** @param {number} delta */
export function stepBurstFrame(delta) {
  const items = comparisonItems().filter(photo => !comparisonIsReference(photo.id));
  const index = items.findIndex(photo => photo.id === grmState.selected);
  const next = items[index + delta];
  if (next) focusBurstFrame(next.id);
  else if (layout === 'pair' && items.length === 1 && reference && (delta < 0) === referenceOnLeft) {
    focusBurstFrame(reference);
  }
}

/** @param {BurstLayout} next */
export function showBurstLayout(next) {
  const items = comparisonItems();
  if (!items.length || (next === 'pair' && items.length < 2)) return;
  const active = items.find(p => p.id === grmState.selected) || items[0];
  if (!active) return;
  if (next === 'pair' && layout !== 'pair') {
    const others = items.filter(p => p !== active);
    const pin = others.find(p => grmState.selectedIds.has(p.id))
      || others.find(p => grmState.picks.has(p.id)) || others[0];
    reference = pin?.id ?? null;
    referenceOnLeft = true;
  }
  layout = next;
  // Reduce the keyboard target to the active frame before hiding any selection.
  focusBurstFrame(active.id);
}

function toggleShortlist() {
  // Freeze membership while the photographer reconsiders each pick.
  shortlist = shortlist ? null : new Set(grmState.picks);
  showBurstLayout('grid');
}

/** @param {number} id @param {string} action */
export function stageFrameDecision(id, action) {
  if (grmState.applying) return;
  focusBurstFrame(id, false);
  if (action === 'keep') grmMovePick([id]);
  else if (action === 'reject') grmMoveReject([id]);
  else if (action === 'clear') grmMoveCandidate([id]);
}

/** @param {ReviewPhoto[]} items */
function updateBurstFilm(items) {
  const film = burstElement('grmFilmstrip');
  film.hidden = layout === 'grid';
  if (film.hidden) return;
  const images = items.map(p => p.id).join(',');
  if (film.dataset.frames !== images || !film.childElementCount) {
    film.dataset.frames = images;
    film.innerHTML = items.map(p =>
      '<button type="button" data-frame="' + p.id + '" title="' + escapeAttr(p.filename || '') + '">' +
      '<img src="' + escapeAttr(thumbnailUrl(p)) + '" loading="lazy" alt=""><span></span></button>'
    ).join('');
  }
  const numbers = new Map(grmState.items.map((p, index) => [p.id, index + 1]));
  const buttons = film.querySelectorAll('button');
  buttons.forEach(button => {
    const id = Number(button.dataset.frame);
    const active = id === grmState.selected;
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
    const changed = grmSetComparisonSize(null);
    grmFitGrid(scroll, comparisonItems().length);
    return changed;
  }
  const count = layout === 'pair' ? 2 : 1;
  // Account for the grid's outer padding, gap, card border and decision row.
  const width = Math.max(80, Math.floor((scroll.clientWidth - 24 - (count - 1) * 10) / count) - 4);
  const height = Math.max(90, scroll.clientHeight - 80);
  return grmSetComparisonSize({width, height});
}

/** @param {number} id */
function frameFlag(id) {
  return grmState.picks.has(id) ? 'keep' : grmState.rejects.has(id) ? 'reject' : '';
}

/** @param {HTMLElement} card @param {number} id */
function updateFrameCard(card, id) {
  const pinned = comparisonIsReference(id);
  const active = id === grmState.selected;
  card.hidden = (shortlist !== null && !shortlist.has(id)) || (layout !== 'grid' && !active && !pinned);
  card.classList.toggle('current', active);
  card.classList.toggle('selected', grmState.selectedIds.has(id));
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
  const all = _grmVisibleItems();
  const kept = grmState.picks.size;
  const rejected = grmState.rejects.size;
  burstElement('grmCount').textContent = kept + ' picks, ' + rejected + ' rejects, ' +
    (all.length - kept - rejected) + ' unsorted';
  let items = comparisonItems();
  if (shortlist && (!items.length || (grmState.selected && !shortlist.has(grmState.selected)))) {
    shortlist = null;
    items = all;
  }
  if (!grmState.selected || (items.length < 2 && layout === 'pair')) layout = 'grid';
  if (layout === 'pair' && !items.some(p => p.id === reference && p.id !== grmState.selected)) {
    reference = items.find(p => p.id !== grmState.selected)?.id ?? null;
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
  picks.disabled = !shortlist && grmState.picks.size < 2;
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
  if (updateFrameSize()) grmApplyCardTransforms();
}

export function bindBurstComparison() {
  const toolbar = burstElement('grmToolbar');
  toolbar.addEventListener('click', event => {
    const button = event.target instanceof Element && event.target.closest('button');
    if (!button || grmState.applying) return;
    const mode = button.dataset.layout;
    if (mode === 'pair' || mode === 'grid' || mode === 'single') showBurstLayout(mode);
    if (button.id === 'grmShortlist') toggleShortlist();
    if (button.id === 'grmFitFrames') grmFitFrames();
    if (button.id === 'grmAutoSize') {
      grmUseAutoSize();
      updateFrameSize();
    }
    if (button.dataset.zoom) grmZoomFrames(button.dataset.zoom);
    if (button.id === 'grmExpand') {
      const inspector = burstElement('grmLoupe');
      inspector.hidden = !inspector.hidden;
      button.textContent = inspector.hidden ? 'Show inspector' : 'Hide inspector';
      button.setAttribute('aria-pressed', String(inspector.hidden));
      updateFrameSize();
      grmApplyCardTransforms();
    }
  });
  burstElement('grmFilmstrip').addEventListener('click', event => {
    const button = event.target instanceof Element && event.target.closest('button');
    if (button && !grmState.applying) focusBurstFrame(Number(button.dataset.frame));
  });
  new ResizeObserver(() => {
    if (burstElement('grmOverlay').classList.contains('open') && updateFrameSize()) grmApplyCardTransforms();
  }).observe(burstElement('grmScroll'));
}
