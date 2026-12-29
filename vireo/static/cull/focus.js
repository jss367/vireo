// The focused scene group: the list of group references, moving focus with
// the arrow keys, and scrolling it into view.

import { renderCulling } from './render.js';
import { state } from './state.js';

/** @param {CullSpeciesGroup | null | undefined} speciesGroup @returns {CullSceneGroup[]} */
export function cullGroupsForSpecies(speciesGroup) {
  return (speciesGroup && (speciesGroup.scene_groups || speciesGroup.pose_groups)) || [];
}

/** The comparison and the grid step through the same candidates.
 * @param {CullDisplayPhoto} photo */
export function cullCandidateVisible(photo) {
  if (photo.favorite || state.cullView === 'keep') return false;
  if (state.cullView === 'suggested') return photo.action === 'reject' && photo.decision_source === 'suggestion';
  return state.cullView === 'all' || photo.action === 'review';
}

function cullGroupRefs() {
  /** @type {CullGroupRef[]} */
  var refs = [];
  if (!state.cullData || !state.cullData.species_groups) return refs;
  state.cullData.species_groups.forEach(function(sg, si) {
    cullGroupsForSpecies(sg).forEach(function(group, gi) {
      if (state.cullView !== 'all' && !group.photos.some(cullCandidateVisible)) return;
      refs.push({ speciesIdx: si, groupIdx: gi });
    });
  });
  return refs;
}

/** @param {CullGroupRef} ref */
function cullGroupMatches(ref) {
  return state.focusedCullGroup.speciesIdx === ref.speciesIdx &&
    state.focusedCullGroup.groupIdx === ref.groupIdx;
}

/** @param {CullGroupRef} ref */
function cullGroupSelector(ref) {
  return '.pose-group[data-species-index="' + ref.speciesIdx + '"][data-group-index="' + ref.groupIdx + '"]';
}

/** @param {CullGroupRef[]=} refs @returns {CullGroupRef[]} */
export function normalizeFocusedCullGroup(refs) {
  refs = refs || cullGroupRefs();
  if (!refs.length) {
    state.focusedCullGroup = { speciesIdx: null, groupIdx: null };
    return refs;
  }
  var exists = refs.some(cullGroupMatches);
  if (!exists) {
    var first = /** @type {CullGroupRef} */ (refs[0]);
    state.focusedCullGroup = { speciesIdx: first.speciesIdx, groupIdx: first.groupIdx };
  }
  return refs;
}

function scrollFocusedCullGroup() {
  if (state.focusedCullGroup.speciesIdx == null || state.focusedCullGroup.groupIdx == null) return;
  var el = document.querySelector(cullGroupSelector(state.focusedCullGroup));
  if (el) el.scrollIntoView({ block: 'nearest', inline: 'nearest' });
}

/** @param {CullGroupRef | undefined} ref @param {boolean=} shouldScroll */
function focusCullGroup(ref, shouldScroll) {
  if (!ref) return false;
  state.focusedCullGroup = { speciesIdx: ref.speciesIdx, groupIdx: ref.groupIdx };
  if (ref.speciesIdx != null) state.expandedSpecies[ref.speciesIdx] = true;
  renderCulling();
  if (shouldScroll !== false) {
    window.requestAnimationFrame(scrollFocusedCullGroup);
  }
  return true;
}

/** @param {number} delta */
export function moveFocusedCullGroup(delta) {
  if (!state.groupByEncounter || state.cullView === 'keep') return false;
  var refs = normalizeFocusedCullGroup();
  if (!refs.length) return false;
  var current = refs.findIndex(cullGroupMatches);
  if (current < 0) current = 0;
  var next = Math.max(0, Math.min(refs.length - 1, current + delta));
  if (next === current) return false;
  return focusCullGroup(refs[next], true);
}

/** @param {EventTarget | null} target */
export function cullKeyTargetIsEditable(target) {
  if (!(target instanceof Element)) return false;
  if (target.closest('[data-cull-action="group"]')) return false;
  if (target.closest('input, textarea, select, button, summary')) return true;
  return target instanceof HTMLElement && target.isContentEditable;
}
