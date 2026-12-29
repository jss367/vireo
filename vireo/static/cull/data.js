// Turning the pipeline's photos and encounters into the cull view: one
// species group per species (a photo showing two species is listed under
// each), one scene group per encounter, each photo's resolved decision, and
// the totals the summary shows (counted once per photo).

import { actionForFlag, encounterLabel, manualDecisionCount, resolveCullDecision } from './decisions.js';
import {
  assignCullFavorites, cullBurstId, cullPhotoDay, cullPhotoMatches, cullPhotoSpecies,
  qualifyCullSpeciesNames, shareCullSuggestedFavorites,
} from './favorites.js';
import { state } from './state.js';

/**
 * An encounter's photos in burst order, then any outside a burst in
 * encounter order.
 *
 * @param {CullEncounter} enc @param {number[]} encIds
 */
function cullBurstOrder(enc, encIds) {
  /** @type {number[]} */
  var burstOrder = [];
  (enc.bursts || []).forEach(function(burst) {
    (/** @type {{photo_ids?: number[]}} */ (burst).photo_ids || /** @type {number[]} */ (burst) || []).forEach(function(pid) {
      if (encIds.indexOf(pid) >= 0 && burstOrder.indexOf(pid) < 0) burstOrder.push(pid);
    });
  });
  encIds.forEach(function(pid) {
    if (burstOrder.indexOf(pid) < 0) burstOrder.push(pid);
  });
  return burstOrder;
}

/**
 * One photo card of a scene group.
 *
 * @param {CullSourcePhoto} p @param {CullEncounter} enc @param {number} ei
 * @param {CullDecision} decision
 * @returns {CullDisplayPhoto}
 */
function cullGroupPhoto(p, enc, ei, decision) {
  return /** @type {CullDisplayPhoto} */ ({
    photo_id: p.id,
    quality: p.quality_composite || 0,
    quality_score: p.quality_composite != null ? p.quality_composite : null,
    comparable: p.comparable_quality ? p.comparable_quality.score : null,
    sharpness: p.subject_sharpness != null ? p.subject_sharpness : null,
    filename: p.filename || '',
    timestamp: p.timestamp || null,
    day: cullPhotoDay(p),
    burst_id: cullBurstId(enc, p.id, ei),
    action: decision.action,
    decision_source: decision.source,
    suggested_action: decision.suggested,
    suggestion_reason: decision.reason,
    ranked_candidate: p.ranking_selected === true && p.selection_eligible === true &&
      p.analysis_status === 'complete' && p.label === 'REVIEW' && Number.isFinite(p.quality_composite),
    pipeline_label: p.label || 'REVIEW',
  });
}

/**
 * Add one encounter's photos of one species as a scene group, updating the
 * species' counts.
 *
 * @param {CullSpeciesGroup} sg @param {CullEncounter} enc @param {number} ei
 * @param {CullDisplayPhoto[]} groupPhotos
 */
function addCullSceneGroup(sg, enc, ei, groupPhotos) {
  sg.photo_count += groupPhotos.length;
  sg.keepers += groupPhotos.filter(function(p) { return p.action === 'keep'; }).length;
  sg.reviews += groupPhotos.filter(function(p) { return p.action === 'review'; }).length;
  sg.rejects += groupPhotos.filter(function(p) { return p.action === 'reject'; }).length;
  sg.scene_groups.push({
    scene_id: ei,
    label: encounterLabel(enc, ei, groupPhotos.length),
    photos: groupPhotos,
  });
}

/**
 * Page-wide tallies, one per photo: a photo listed under two species counts
 * once here, though each species' own counts include it.
 *
 * @param {CullSpeciesGroup[]} speciesGroups
 */
function cullPhotoTallies(speciesGroups) {
  // Suggested favorites have already been shared across species, so each
  // listing now has the same action and source for a given photo.
  const seen = new Set();
  const multi = new Set();
  const tally = {keep: 0, review: 0, reject: 0, proposedPicks: 0, proposedRejects: 0, pending: 0};
  speciesGroups.forEach(function(sg) {
    sg.scene_groups.forEach(function(group) {
      group.photos.forEach(function(p) {
        if (seen.has(p.photo_id)) {
          multi.add(p.photo_id);
          return;
        }
        seen.add(p.photo_id);
        tally[p.action]++;
        if (p.decision_source === 'suggestion') {
          if (p.action === 'keep') tally.proposedPicks++;
          if (p.action === 'reject') tally.proposedRejects++;
        }
        if ((p.decision_source === 'manual' && state.cullAppliedDecisions[p.photo_id] !== p.action)
            || (p.decision_source === 'auto' && p.action === 'keep')) tally.pending++;
      });
    });
  });
  return {...tally, multi: multi.size};
}

/**
 * Group one encounter's photos by species. A photo showing two species is
 * listed under each (that the species filter lets through).
 *
 * @param {CullEncounter} enc @param {number[]} encIds @param {Record<number, CullSourcePhoto>} photoMap
 * @param {Record<number, string[]>} speciesById
 * @param {CullIdentityIndex} index @param {Map<string, string>} displayNames
 * @returns {Record<string, number[]>}
 */
function cullEncounterBySpecies(enc, encIds, photoMap, speciesById, index, displayNames) {
  /** @type {Record<string, number[]>} */
  var bySpecies = Object.create(null);
  encIds.forEach(function(pid) {
    var p = /** @type {CullSourcePhoto} */ (photoMap[pid]);
    var species = speciesById[pid] = cullPhotoSpecies(p, enc, photoMap, index, displayNames);
    species.forEach(function(name) {
      if (!cullPhotoMatches(p, [name])) return;
      (bySpecies[name] || (bySpecies[name] = [])).push(pid);
    });
  });
  return bySpecies;
}

/** @param {CullSpeciesGroup} group @param {Map<string, string>} names @param {Record<number, string[]>} speciesById */
function labelCullSpeciesGroup(group, names, speciesById) {
  group.species = names.get(group.species_key) || group.species_key;
  group.scene_groups.forEach(function(scene) {
    scene.photos.forEach(function(photo) {
      var others = (speciesById[photo.photo_id] || []).filter(function(key) { return key !== group.species_key; });
      if (others.length) photo.also_species = others.map(function(key) { return names.get(key) || key; });
    });
  });
}

/** @param {CullSourceResults | null} results @returns {CullData | null} */
export function pipelineToCullData(results) {
  if (!results || !results.photos || !results.encounters) return null;
  /** @type {Record<number, CullSourcePhoto>} */
  var photoMap = {};
  results.photos.forEach(function(p) { photoMap[p.id] = p; });

  /** @type {Record<string, CullSpeciesGroup>} */
  var speciesMap = Object.create(null);
  var counts = {total: 0, pinned: 0, confirmed: 0, saved: 0};
  var counted = new Set();
  /** @type {Record<number, string[]>} */
  var speciesById = {};
  var displayNames = new Map();

  results.encounters.forEach(function(enc, ei) {
    var encIds = (enc.photo_ids || []).filter(function(pid) {
      return !!photoMap[pid];
    });
    if (!encIds.length) return;

    var bySpecies = cullEncounterBySpecies(enc, encIds, photoMap, speciesById, results.species_identities || {}, displayNames);
    Object.keys(bySpecies).forEach(function(species) {
      var sg = speciesMap[species] || (speciesMap[species] = /** @type {CullSpeciesGroup} */ ({
        species_key: species, species: species,
        photo_count: 0,
        keepers: 0,
        reviews: 0,
        rejects: 0,
        scene_groups: [],
      }));
      var groupPhotos = cullBurstOrder(enc, bySpecies[species] || []).map(function(pid) {
        var p = /** @type {CullSourcePhoto} */ (photoMap[pid]);
        var decision = resolveCullDecision(p);
        if (!counted.has(pid)) {
          counted.add(pid);
          if (decision.source === 'manual') counts.pinned++;
          else if (decision.source === 'confirmed') counts.confirmed++;
          if (actionForFlag(p.flag)) counts.saved++;
          counts.total++;
        }
        return cullGroupPhoto(p, enc, ei, decision);
      });
      addCullSceneGroup(sg, enc, ei, groupPhotos);
    });
  });

  var speciesGroups = Object.keys(speciesMap).map(function(k) { return /** @type {CullSpeciesGroup} */ (speciesMap[k]); });
  qualifyCullSpeciesNames(displayNames);
  speciesGroups.forEach(function(group) { labelCullSpeciesGroup(group, displayNames, speciesById); });
  speciesGroups.forEach(assignCullFavorites);
  shareCullSuggestedFavorites(speciesGroups);
  var tally = cullPhotoTallies(speciesGroups);
  speciesGroups.sort(function(a, b) { return b.photo_count - a.photo_count || a.species.localeCompare(b.species); });
  return /** @type {CullData} */ ({
    species_groups: speciesGroups,
    total_photos: counts.total,
    suggested_keepers: tally.keep,
    suggested_reviews: tally.review,
    suggested_rejects: tally.reject,
    proposed_picks: tally.proposedPicks,
    proposed_rejects: tally.proposedRejects,
    pending_count: tally.pending,
    multi_species_photos: tally.multi,
    pinned_count: counts.pinned,
    confirmed_count: counts.confirmed,
    saved_flag_count: counts.saved,
    // Pins on photos outside the current scope stay in state.cullManualDecisions
    // but aren't on screen; count them separately so "Clear N pinned" can
    // say what it will actually drop.
    pinned_offscreen: Math.max(0, manualDecisionCount() - counts.pinned),
    pipeline_summary: results.summary || {},
  });
}
