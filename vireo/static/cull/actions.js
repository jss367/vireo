// Changing decisions: expanding a species, cycling and setting a photo's
// action, releasing and clearing pins, and Apply.

import { cullOperationPending, rebuildCullDataFromPipeline, updateCullApplyButton } from './analysis.js';
import { cullCount, manualDecisionCount, unappliedPinCount } from './decisions.js';
import { syncCullSourceFlags } from './favorites.js';
import { cullAllDisplayPhotos, cullRejectionsPayload, cullSourcePhoto, loadCullOrphans } from './keepers.js';
import { confirmInPage, safeFetch } from './shared.js';
import { state } from './state.js';

/** @param {number} idx */
export function toggleSpecies(idx) {
  state.expandedSpecies[idx] = !state.expandedSpecies[idx];
  var body = /** @type {HTMLElement} */ (document.getElementById('speciesBody' + idx));
  body.style.display = body.style.display === 'none' ? '' : 'none';
}

/** @param {number} speciesIdx @param {number} poseIdx @param {number} photoId */
export function toggleCullAction(speciesIdx, poseIdx, photoId) {
  if (cullOperationPending() || !state.cullData) return;
  var sg = /** @type {CullSpeciesGroup} */ (state.cullData.species_groups[speciesIdx]);
  var groups = sg.scene_groups || sg.pose_groups || [];
  var pg = /** @type {CullSceneGroup} */ (groups[poseIdx]);
  var photo = pg.photos.find(function(p) { return p.photo_id === photoId; });
  if (!photo) return;

  /** @type {CullAction} */
  var next = photo.action === 'keep' ? 'review' : (photo.action === 'review' ? 'reject' : 'keep');
  setCullAction(photoId, next);
}

/** @param {number} photoId @param {CullAction} action */
export function setCullAction(photoId, action) {
  if (cullOperationPending()) return;
  state.cullManualDecisions[photoId] = action;
  if (action !== 'reject') delete state.cullRejectKeepers[photoId];
  state.cullDirty = unappliedPinCount() > 0;
  rebuildCullDataFromPipeline();
}

/** Stage the suggestions in this scope once, before rebuilding the shortlist. */
export function acceptCullSuggestions() {
  if (!state.cullData || cullOperationPending()) return;
  for (const photo of cullAllDisplayPhotos()) {
    if (photo.decision_source !== 'suggestion') continue;
    state.cullManualDecisions[photo.photo_id] = photo.action;
    delete state.cullRejectKeepers[photo.photo_id];
  }
  state.cullDirty = unappliedPinCount() > 0;
  rebuildCullDataFromPipeline();
}

/** @param {number} photoId */
export function releaseCullDecision(photoId) {
  if (cullOperationPending()) return;
  if (!state.cullManualDecisions[photoId]) return;
  delete state.cullManualDecisions[photoId];
  delete state.cullAppliedDecisions[photoId];
  delete state.cullRejectKeepers[photoId];
  state.cullDirty = unappliedPinCount() > 0;
  rebuildCullDataFromPipeline();
}

export function clearPinnedDecisions() {
  if (cullOperationPending()) return;
  if (!manualDecisionCount()) return;
  state.cullManualDecisions = {};
  state.cullAppliedDecisions = {};
  state.cullRejectKeepers = {};
  state.cullDirty = false;
  rebuildCullDataFromPipeline();
  var status = /** @type {HTMLElement} */ (document.getElementById('cullStatus'));
  if (status) {
    status.textContent = 'Pinned decisions cleared \u2014 showing the current suggestions.';
    status.style.color = 'var(--text-dim)';
  }
}

/** @param {CullData} data @returns {{keepers: number[], rejects: number[], unflag: number[], rejections: CullRejection[], appliedPins: Record<string, CullAction>}} */
function collectCullingApplyPayload(data) {
  /** @type {number[]} */
  var keepers = [];
  /** @type {number[]} */
  var rejects = [];
  /** @type {number[]} */
  var unflag = [];
  /** @type {Record<string, CullAction>} */
  var appliedPins = {};
  var seen = new Set();
  data.species_groups.forEach(function(sg) {
    var groups = sg.scene_groups || sg.pose_groups || [];
    groups.forEach(function(pg) {
      pg.photos.forEach(function(p) {
        // A photo showing two species is listed under each; send it once.
        if (p.decision_source === 'suggestion' || seen.has(p.photo_id)) return;
        seen.add(p.photo_id);
        if (p.decision_source === 'manual') appliedPins[p.photo_id] = p.action;
        if (p.action === 'keep') keepers.push(p.photo_id);
        else if (p.action === 'reject') rejects.push(p.photo_id);
        else if (p.decision_source === 'manual') {
          // Persist explicit Review even when the raw flag is already clear,
          // so a later ranking job cannot replace this photographer choice.
          unflag.push(p.photo_id);
        }
      });
    });
  });
  return {keepers: keepers, rejects: rejects, unflag: unflag, rejections: cullRejectionsPayload(data), appliedPins: appliedPins};
}

/**
 * Unflag carries two kinds of ids: photos whose existing flag will actually
 * clear, and photos already at 'none' being saved as explicit Review. The
 * backend's response reports the first set in `cleared`, and the second is
 * the remainder. Split locally so the confirm prompt is truthful before the
 * request runs.
 *
 * @param {number[]} unflag @returns {{clearing: number, reviewOnly: number}}
 */
function splitUnflagByCurrentState(unflag) {
  /** @type {Record<number, string>} */
  var currentFlag = {};
  (state.pipelineResults ? state.pipelineResults.photos : []).forEach(function(photo) {
    currentFlag[photo.id] = photo.flag || 'none';
  });
  var clearing = unflag.filter(function(pid) {
    return currentFlag[pid] && currentFlag[pid] !== 'none';
  }).length;
  return {clearing: clearing, reviewOnly: unflag.length - clearing};
}

/** @param {number[]} keepers @param {number[]} rejects @param {number[]} unflag @param {Record<string, CullAction>} appliedPins */
function updateCullStateAfterApply(keepers, rejects, unflag, appliedPins) {
  // Apply establishes the saved baseline. Review photos were not sent to
  // the server, so retain their existing flags instead of clearing them.
  var keeperIds = new Set(keepers);
  var rejectIds = new Set(rejects);
  var clearedIds = new Set(unflag);
  (state.pipelineResults ? state.pipelineResults.photos : []).forEach(function(photo) {
    if (keeperIds.has(photo.id)) photo.flag = 'flagged';
    else if (rejectIds.has(photo.id)) photo.flag = 'rejected';
    else if (clearedIds.has(photo.id)) photo.flag = 'none';
    if (keeperIds.has(photo.id) || rejectIds.has(photo.id) || clearedIds.has(photo.id)) {
      photo.flag_confirmation_status = 'confirmed';
      delete photo.flag_suggestion;
    }
  });
  // Pins the write covered are in the database now. Keep/reject ones are
  // saved flags from here on; review ones stay pinned (no flag can say
  // "undecided on purpose") but stop counting as unsaved. Pins on photos
  // outside this view were never sent, so they stay untouched.
  Object.keys(appliedPins).forEach(function(pid) {
    if (appliedPins[pid] === 'review') {
      state.cullAppliedDecisions[pid] = 'review';
    } else {
      delete state.cullManualDecisions[pid];
      delete state.cullAppliedDecisions[pid];
    }
  });
  syncCullSourceFlags(/** @type {CullSourceResults} */ (state.pipelineResults));
  state.cullDirty = unappliedPinCount() > 0;
  rebuildCullDataFromPipeline();
}

/**
 * Mirror the keepers Apply just saved onto the source photos, so a reject
 * card says what it lost to without a reload.
 *
 * @param {CullRejection[]} rejections
 */
function recordAppliedRejectKeepers(rejections) {
  /** @type {Record<number, CullRejection>} */
  var byId = Object.create(null);
  rejections.forEach(function(r) { byId[r.photo_id] = r; });
  (state.pipelineResults ? state.pipelineResults.photos : []).forEach(function(photo) {
    var rejection = byId[photo.id];
    if (!rejection) return;
    delete state.cullRejectKeepers[photo.id];
    if (rejection.keeper_photo_id == null) {
      delete photo.reject_keeper;
      return;
    }
    var keeper = cullSourcePhoto(rejection.keeper_photo_id);
    photo.reject_keeper = {photo_id: rejection.keeper_photo_id, filename: keeper ? keeper.filename : null,
      comparison: rejection.comparison};
  });
}

/**
 * How the rejects break down for the confirm prompt: decided now with a
 * keeper, decided now with nothing kept to compare against, and already
 * saved (sent as a flag alone; their saved record stays as it is).
 *
 * @param {number[]} rejects @param {CullRejection[]} rejections
 */
function describeRejections(rejects, rejections) {
  var withKeeper = rejections.filter(function(r) { return r.keeper_photo_id != null; }).length;
  var withoutKeeper = rejections.length - withKeeper;
  var unchanged = rejects.length - rejections.length;
  var parts = [];
  if (withKeeper) parts.push(withKeeper + ' recorded with the photo kept instead');
  if (withoutKeeper) parts.push(withoutKeeper + ' with nothing kept to compare');
  if (unchanged) parts.push(unchanged + ' already saved, unchanged');
  return parts.join('; ');
}

export async function applyCulling() {
  if (!state.cullData || state.cullData.pending_count === 0 || cullOperationPending()) return;

  const review = state.cullData;
  var payload = collectCullingApplyPayload(review);
  var keepers = payload.keepers;
  var rejects = payload.rejects;
  var unflag = payload.unflag;
  var rejections = payload.rejections;
  var appliedPins = payload.appliedPins;
  if (!keepers.length && !rejects.length && !unflag.length) return;
  var split = splitUnflagByCurrentState(unflag);

  var changes = [
    cullCount(keepers.length, 'photo') + ' marked to keep',
    cullCount(rejects.length, 'photo') + ' flagged as rejected' +
      (rejects.length ? ' (' + describeRejections(rejects, rejections) + ')' : ''),
  ];
  if (split.clearing) changes.push(cullCount(split.clearing, 'photo') + ' cleared back to no flag (moved to Review)');
  if (split.reviewOnly) changes.push(cullCount(split.reviewOnly, 'photo') + ' saved as Review');
  const skipped = (review.proposed_picks || 0) + (review.proposed_rejects || 0);
  if (skipped) changes.push(cullCount(skipped, 'unaccepted suggestion') + ' left unchanged');
  if (!(await confirmInPage({
    title: 'Apply culling decisions?',
    message: 'This sets the flag on each photo. Use Undo below to restore the previous flags.',
    details: changes,
    confirmLabel: 'Apply decisions',
  }))) return;
  if (state.cullData !== review || cullOperationPending()) return;

  state.cullBusy = true;
  /** @type {HTMLButtonElement} */ (document.getElementById('applyBtn')).disabled = true;
  try {
    var resp = /** @type {{ok?: boolean, keepers?: number, rejects?: number, cleared?: number} | null | undefined} */ (
      await safeFetch('/api/culling/apply', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({keepers: keepers, rejects: rejects, unflag: unflag, rejections: rejections}),
      }, { toast: false })
    );
    recordAppliedRejectKeepers(rejections);
    updateCullStateAfterApply(keepers, rejects, unflag, appliedPins);
    loadCullOrphans();
    var serverCleared = resp && typeof resp.cleared === 'number' ? resp.cleared : split.clearing;
    var serverReview = Math.max(0, unflag.length - serverCleared);
    var statusMsg = 'Applied! ' + keepers.length + ' keepers, ' + rejects.length + ' rejected';
    if (serverCleared) statusMsg += ', ' + serverCleared + ' cleared';
    if (serverReview) statusMsg += ', ' + serverReview + ' saved as Review';
    /** @type {HTMLElement} */ (document.getElementById('cullStatus')).textContent = statusMsg;
    /** @type {HTMLElement} */ (document.getElementById('cullStatus')).style.color = 'var(--accent)';
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('cullStatus')).textContent = 'Error: ' + (e instanceof Error ? e.message : String(e));
  } finally {
    state.cullBusy = false;
    updateCullApplyButton();
  }
}
