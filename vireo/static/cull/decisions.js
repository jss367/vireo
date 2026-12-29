// Per-photo decisions: species names (every species a photo counts under),
// how a flag or label maps to an action, pinned counts, resolving a photo's
// decision (your pin, then the applied flag), and encounter labels.

import { captureTime } from './shared.js';
import { state } from './state.js';

/** @param {string} name @param {CullIdentityIndex} index @param {unknown} [sourceKey] @returns {CullSpecies} */
function cullSpeciesIdentity(name, index, sourceKey) {
  var known = Object.hasOwn(index, name) ? index[name] : undefined;
  var key = typeof sourceKey === 'string' && sourceKey || known?.key;
  // Legacy labels use the same whitespace and ASCII folding as keyword_match_key.
  return {
    key: key || 'name:' + name.trim().replace(/\s+/g, ' ').replace(/[A-Z]/g, function(ch) { return ch.toLowerCase(); }),
    name: known && known.key === key ? known.display_name : name,
  };
}

/** @param {Partial<CullSourcePhoto> | Partial<CullEncounter>} item @param {CullIdentityIndex} index */
function cullConfirmedSpecies(item, index) {
  var names = item.confirmed_species_list?.length ? item.confirmed_species_list : item.confirmed_species;
  var identities = 'confirmed_species_identities' in item ? item.confirmed_species_identities || [] : [];
  return (Array.isArray(names) ? names : names ? [names] : []).filter(Boolean).flatMap(function(name) {
    var matches = identities.filter(function(entry) { return entry.name === name; });
    return matches.length ? matches.map(function(entry) { return cullSpeciesIdentity(name, index, entry.key); })
      : [cullSpeciesIdentity(name, index)];
  });
}

/** @param {CullPrediction} prediction @param {CullIdentityIndex} index */
function cullPredictionSpecies(prediction, index) {
  return cullSpeciesIdentity(prediction[0], index, prediction[3]);
}

/** @param {CullSubject} subject */
function subjectTopPrediction(subject) {
  /** @type {CullPrediction | undefined} */
  var best;
  (subject.predictions || []).forEach(function(prediction) {
    if (prediction && prediction[0] && (!best || prediction[1] > best[1])) best = prediction;
  });
  return best;
}

/** @param {CullSourcePhoto} photo @param {CullIdentityIndex} index @returns {CullSpecies[]} */
export function speciesListForPhoto(photo, index = {}) {
  var confirmed = cullConfirmedSpecies(photo, index);
  if (confirmed.length) return confirmed;
  var subjects = (photo.subjects || []).flatMap(function(subject) {
    var best = subjectTopPrediction(subject);
    return best ? [cullPredictionSpecies(best, index)] : [];
  });
  var prediction = photo.species_top5?.[0];
  if (!prediction?.[0]) return subjects;
  var top = cullPredictionSpecies(prediction, index);
  return !subjects.length || subjects.some(function(entry) { return entry.key === top.key; })
    ? [top, ...subjects] : subjects;
}

/** @param {Partial<CullEncounter>} enc @param {Record<number, CullSourcePhoto>} photoMap @param {CullIdentityIndex} index */
export function speciesListForEncounter(enc, photoMap, index) {
  var confirmed = cullConfirmedSpecies(enc, index);
  if (confirmed.length) return confirmed;
  var vote = enc.species_predictions?.[0];
  var label = enc.species || vote?.species;
  var name = Array.isArray(label) ? label[0] : label;
  if (name) {
    var match = enc.species_predictions?.find(function(v) { return v.species === name; });
    return [cullSpeciesIdentity(name, index, match?.species_key)];
  }
  var first = enc.photo_ids?.find(function(id) { return !!photoMap[id]; });
  var prediction = first === undefined ? undefined : photoMap[first]?.species_top5?.[0];
  return [prediction ? cullPredictionSpecies(prediction, index) : cullSpeciesIdentity('Unclassified', index)];
}

/** @param {string | undefined} label @returns {CullAction} */
function actionForLabel(label) {
  if (label === 'KEEP') return 'keep';
  if (label === 'REJECT') return 'reject';
  return 'review';
}

/** @param {string | undefined} flag @returns {CullAction | null} */
export function actionForFlag(flag) {
  if (flag === 'flagged' || flag === 'picked') return 'keep';
  if (flag === 'rejected') return 'reject';
  return null;
}

export function manualDecisionCount() {
  return Object.keys(state.cullManualDecisions).length;
}

export function unappliedPinCount() {
  return Object.keys(state.cullManualDecisions).filter(function(pid) {
    return state.cullAppliedDecisions[pid] !== state.cullManualDecisions[pid];
  }).length;
}

/** @param {string} reason */
function cullQualityReason(reason) {
  return reason.replace(/^crop_incomplete\b/, 'Subject cut off')
    .replace(/^highlight_clipping\b/, 'Clipped highlights')
    .replace(/^weak_exposure_crop_and_size\b/, 'Low exposure, crop and size score');
}

// A suggestion is visible for comparison but needs an explicit choice before
// it can enter Apply, a keeper record or the deletion dialog.
/** @param {CullSourcePhoto} photo @returns {CullDecision} */
export function resolveCullDecision(photo) {
  // A cached KEEP can outlive the manual flag that produced it. Only the
  // server's current eligibility assessment can admit an automatic favorite.
  var suggested = photo.label === 'KEEP' && photo.automatic_keep_eligible !== true
    ? 'review' : actionForLabel(photo.label);
  var manual = state.cullManualDecisions[photo.id];
  if (manual) return {action: manual, source: 'manual', suggested: suggested};
  // A confirmed clear is an explicit Review; a bare none is still undecided.
  var confirmed = photo.flag_confirmation_status === 'confirmed'
    ? (photo.flag === 'none' ? 'review' : actionForFlag(photo.flag)) : null;
  if (confirmed) {
    return {action: confirmed, source: 'confirmed', suggested: suggested};
  }
  const note = photo.flag_suggestion;
  const action = actionForFlag(photo.flag);
  if (action && photo.flag_confirmation_status === 'unverified' && note && note.flag === photo.flag) {
    const origin = note.source || 'Catalog flag';
    return {action, source: 'suggestion', suggested: action,
      reason: note.reason ? origin + ' · ' + note.reason : origin};
  }
  if (suggested === 'reject' && photo.selection_eligible === true && photo.analysis_status === 'complete'
      && photo.reject_reasons?.length) {
    return {action: 'reject', source: 'suggestion', suggested,
      reason: photo.reject_reasons.map(cullQualityReason).join(' · ')};
  }
  return {action: 'review', source: 'auto', suggested: suggested};
}

/** @param {number} count @param {string} noun */
export function cullCount(count, noun) {
  return count + ' ' + noun + (count === 1 ? '' : 's');
}

/** @param {CullEncounter} enc @param {number} idx @param {number} count */
export function encounterLabel(enc, idx, count) {
  var label = 'Encounter ' + (idx + 1) + ' (' + cullCount(count, 'photo') + ')';
  if (enc.time_range && enc.time_range[0]) {
    var day = enc.time_range[0].substring(0, 10);
    var start = captureTime(enc.time_range[0]);
    var end = enc.time_range[1] ? captureTime(enc.time_range[1]) : '';
    label = day + ' · Encounter ' + (idx + 1) + ' - ' + start + (end ? ' to ' + end : '') + ' (' + cullCount(count, 'photo') + ')';
  }
  if (enc.burst_count) label += ' / ' + cullCount(enc.burst_count, 'burst');
  return label;
}
