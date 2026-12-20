// The inspector stages exactly the same pins as the species overview. Applying
// them (and recording each keeper) remains an explicit action on that overview.
import { releaseCullDecision, setCullAction } from './actions.js';
import { cullOperationPending } from './analysis.js';
import { cullAllDisplayPhotos } from './keepers.js';
import {
  bindBurstPreviews, escapeAttr, focusBurstFrame, pairReference, renderBurstPreviews, resetPan, showBurstLayout,
  stageFrameDecision, stepBurstFrame, toggleEyes,
} from './shared.js';
import { state } from './state.js';

/** @type {CullSourcePhoto[]} */
let frames = [];
/** @type {number | null} */
let selected = null;
/** @type {number | null} */
let favorite = null;
/** @type {number | null} */
let inspectedReference = null;
/** @type {((id:number) => void) | null} */
let inspect = null;
const picks = new Set();
const rejects = new Set();

function updatePins() {
  const displayed = new Map(cullAllDisplayPhotos().map(photo => [photo.photo_id, photo]));
  picks.clear();
  rejects.clear();
  for (const photo of frames) {
    const action = displayed.get(photo.id)?.action;
    if (action === 'keep') picks.add(photo.id);
    if (action === 'reject') rejects.add(photo.id);
  }
  renderBurstPreviews();
  for (const card of document.querySelectorAll('#grmCandidates .grm-card')) {
    const row = displayed.get(Number(card.getAttribute('data-photo-id')));
    const badge = card.querySelector('.grm-card-scores');
    if (badge && row) badge.textContent = row.decision_source === 'auto' ? (row.action === 'review' ? '' : 'Suggested')
      : row.decision_source === 'manual' ? 'Pinned' : 'Saved';
  }
  const release = /** @type {HTMLButtonElement} */ (document.getElementById('cullReleasePin'));
  release.disabled = !selected || !state.cullManualDecisions[selected];
  const message = document.getElementById('cullPinStatus');
  const active = selected && displayed.get(selected);
  if (message) message.textContent = active ? active.filename + ' · ' + (active.decision_source === 'auto'
    ? (active.action === 'review' ? 'Unmarked' : 'Suggested') : active.decision_source === 'manual' ? 'Pinned' : 'Saved') + ' · ' + active.action : '';
}

/** @param {number} id */
function select(id) {
  const reference = pairReference();
  if (id !== selected || reference !== inspectedReference) inspect?.(id);
  inspectedReference = reference;
  selected = id;
  updatePins();
}

/** @param {number} id @param {string} vote */
function decide(id, vote) {
  if (cullOperationPending() || !frames.some(frame => frame.id === id)) return;
  const reference = pairReference() || favorite;
  if (vote === 'reject' && reference && reference !== id && picks.has(reference)) {
    state.cullRejectKeepers[id] = reference;
  }
  setCullAction(id, vote === 'keep' ? 'keep' : vote === 'reject' ? 'reject' : 'review');
  select(id);
}

/** @param {CullSourcePhoto[]} photos @param {number} id @param {number|null} reference
 * @param {(id:number) => void} display */
export function showCullBurst(photos, id, reference, display) {
  frames = photos;
  selected = id;
  favorite = inspectedReference = reference;
  inspect = display;
  updatePins();
  if (reference && frames.length > 1) showBurstLayout('pair', reference);
}

export function clearCullBurst() {
  frames = [];
  selected = favorite = null;
  inspect = null;
  updatePins();
}

export function bindCullBurst() {
  bindBurstPreviews({
    items: () => frames, selected: () => selected,
    picks: () => picks, rejects: () => rejects,
    busy: () => !!cullOperationPending() || !frames.length,
    select, decide, escape: escapeAttr,
    thumbnail: photo => '/thumbnails/' + photo.id + '.jpg',
    preview: id => '/photos/' + id + '/preview?size=1920&view=source',
    // The inspector requests the upright, uncropped source.
    hasGeometry: () => false,
  });
  document.getElementById('resetPan')?.addEventListener('click', resetPan);
  document.getElementById('cullReleasePin')?.addEventListener('click', () => {
    if (selected) releaseCullDecision(selected);
    // Once Release is disabled Chromium sends subsequent keys to the page.
    document.getElementById('cullInspectionClose')?.focus({preventScroll: true});
    updatePins();
  });
  document.getElementById('cullInspection')?.addEventListener('keydown', e => {
    if (e.altKey || e.metaKey || e.ctrlKey || e.target instanceof HTMLInputElement || !selected) return;
    const key = e.key.toLowerCase();
    if (key === 'g' || key === 'c' || key === 'v') showBurstLayout(key === 'g' ? 'grid' : key === 'c' ? 'pair' : 'single');
    else if (key === 'arrowleft' || key === 'arrowright') stepBurstFrame(key === 'arrowleft' ? -1 : 1);
    else if (key === 'e') toggleEyes();
    else if (key === 'p' || key === 'x' || key === 'u') stageFrameDecision(selected, key === 'p' ? 'keep' : key === 'x' ? 'reject' : 'clear');
    else return;
    e.preventDefault();
  });
}

/** @param {number} id */
export function chooseNeighbor(id) {
  focusBurstFrame(id);
}
