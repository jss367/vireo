// Species identity comparison, conflict evidence, and warnings.
// ES module.

import { renderedAction } from './action-markup.js';
import { escapeAttr, escapeHtml } from './shared.js';
import { currentReviewResults, requireReviewValue, state } from './state.js';

// Species-conflict review aid. These thresholds are deliberately conservative:
// a warning needs both a credible alternative and a meaningful margin over the
// current encounter/burst suggestion. The values are classifier confidence,
// not measured identification accuracy.
var SPECIES_CONFLICT_THRESHOLDS = {
  strongAlternative: 0.80,
  strongExpectedMax: 0.20,
  strongMargin: 0.60,
  possibleAlternative: 0.55,
  possibleExpectedMax: 0.35,
  possibleMargin: 0.25,
};

/** @param {string | null} name */
function normalizedSpeciesName(name) {
  var identity = state.pipelineResults && currentReviewResults().species_identities && requireReviewValue(currentReviewResults().species_identities)[name || ''];
  if (identity) return identity.key;
  return String(name || '').trim().toLocaleLowerCase().replace(/\s+/g, ' ');
}

/** @param {string | null} name */
function speciesDisplayKey(name) {
  return String(name || '').trim().toLocaleLowerCase().replace(/\s+/g, ' ');
}

// A "name:" key is the resolver's way of saying it could not identify the
// species at all — the key is the display text itself, not evidence about a
// taxon. "taxon:"/"scientific:" keys are evidence.
/** @param {string | null} key */
function speciesKeyIsUnidentified(key) {
  return String(key || '').indexOf('name:') === 0;
}

/** @param {ReviewEncounter | null | undefined} enc @param {ReviewBurst | null | undefined} burst */
export function speciesCandidateForReviewUnit(enc, burst) {
  var override = burst && burst.species_override;
  if (override && override.species) return override.species;
  if (enc && enc.confirmed_species) return enc.confirmed_species;
  if (enc && enc.species && enc.species[0]) return enc.species[0];
  return null;
}

// Whether the user confirmed the species of this burst, or of an encounter
// whose bursts carry no species of their own. A confirmed species is the
// user's decision, so classifier output that disagrees with it is not
// reported as a conflict. The warning would ask a question they answered.
/** @param {ReviewEncounter | null | undefined} enc @param {ReviewBurst | null | undefined} burst */
export function reviewUnitSpeciesConfirmed(enc, burst) {
  var override = burst && burst.species_override;
  if (override) return !!override.confirmed;
  return !!(enc && enc.species_confirmed);
}

/** @param {ReviewPhoto} photo @param {string | null} expectedSpecies @param {((name: string | null) => string) | null} [normalizeSpecies] @param {string | null | undefined} [expectedIdentityKey] */
export function analyzePhotoSpeciesConflict(photo, expectedSpecies, normalizeSpecies, expectedIdentityKey) {
  normalizeSpecies = normalizeSpecies || normalizedSpeciesName;
  var expectedKey = expectedIdentityKey || normalizeSpecies(expectedSpecies);
  if (!expectedIdentityKey && photo) {
    var confirmed = (photo.confirmed_species_identities || []).filter(function(entry) { return entry.name === expectedSpecies; });
    if (confirmed.length === 1) expectedKey = requireReviewValue(confirmed[0]).key;
  }
  var expectedDisplayKey = speciesDisplayKey(expectedSpecies);
  var top5 = (photo && photo.species_top5) || [];
  if (!expectedKey || top5.length === 0) return null;

  // A model may contribute several detections/crops. Retain its strongest
  // confidence for each species so repeated detections do not inflate support.
  /** @type {Record<string,Record<string,number>>} */ var byModel = {};
  /** @type {Record<string,string>} */ var displayNames = {};
  top5.forEach(function(entry) {
    if (!entry || entry.length < 2) return;
    var display = String(entry[0] || '').trim();
    var species = entry[3] || normalizeSpecies(display);
    // A prediction the resolver could not identify is bare text: a catalog
    // whose taxonomy never recorded its common-name provenance leaves every
    // predicted name at "name:mallard" while the confirmed keyword holds
    // "taxon:6930". Under one name with no identity of its own, such a
    // prediction supports the current suggestion instead of arguing against
    // it. An *identified* prediction is never folded, even when the expected
    // side is the ambiguous fallback key: a same-name taxon the source can
    // tell apart is exactly the homonym review must keep visible.
    if (species !== expectedKey && speciesKeyIsUnidentified(species) &&
        speciesDisplayKey(display) === expectedDisplayKey) {
      species = expectedKey;
    }
    displayNames[species] = display;
    var confidence = Number(entry[1]);
    var model = String(entry[2] || 'unknown');
    if (!species || !isFinite(confidence) || confidence < 0 || confidence > 1) return;
    if (!byModel[model]) byModel[model] = {};
    var prior = requireReviewValue(byModel[model])[species];
    if (prior == null || confidence > prior) requireReviewValue(byModel[model])[species] = confidence;
  });
  var models = Object.keys(byModel);
  if (models.length === 0) return null;

  /** @type {Record<string,boolean>} */ var speciesNames = {};
  models.forEach(function(model) {
    Object.keys(byModel[model] || {}).forEach(function(species) {
      if (species !== expectedKey) speciesNames[species] = true;
    });
  });

  function averageSupport(/** @type {string} */ speciesKey) {
    var total = 0;
    models.forEach(function(model) {
      var best = 0;
      Object.keys(byModel[model] || {}).forEach(function(species) {
        if (species === speciesKey) {
          best = Math.max(best, requireReviewValue(byModel[model])[species] || 0);
        }
      });
      total += best;
    });
    return total / models.length;
  }

  var expectedSupport = averageSupport(expectedKey);
  var alternative = null;
  var alternativeSupport = 0;
  Object.keys(speciesNames).forEach(function(species) {
    var support = averageSupport(species);
    if (support > alternativeSupport) {
      alternative = species;
      alternativeSupport = support;
    }
  });
  if (!alternative) return {
    expectedSpecies: expectedSpecies,
    expectedSupport: expectedSupport,
    modelCount: models.length,
    severity: null,
  };

  var alternativeKey = alternative;
  var alternativeModelWins = 0;
  models.forEach(function(model) {
    var topSpecies = null;
    var topConfidence = -1;
    Object.keys(byModel[model] || {}).forEach(function(species) {
      var confidence = requireReviewValue(byModel[model])[species];
      if (requireReviewValue(confidence) > topConfidence) {
        topSpecies = species;
        topConfidence = confidence || 0;
      }
    });
    if (topSpecies === alternativeKey) alternativeModelWins++;
  });

  var margin = alternativeSupport - expectedSupport;
  var enoughModelAgreement = alternativeModelWins >= Math.ceil(models.length / 2);
  var t = SPECIES_CONFLICT_THRESHOLDS;
  var severity = null;
  if (enoughModelAgreement &&
      alternativeSupport >= t.strongAlternative &&
      expectedSupport <= t.strongExpectedMax &&
      margin >= t.strongMargin) {
    severity = 'strong';
  } else if (enoughModelAgreement &&
             alternativeSupport >= t.possibleAlternative &&
             expectedSupport <= t.possibleExpectedMax &&
             margin >= t.possibleMargin) {
    severity = 'possible';
  }

  return {
    expectedSpecies: expectedSpecies,
    expectedSupport: expectedSupport,
    alternativeSpecies: displayNames[alternative],
    alternativeKey: alternativeKey,
    alternativeSupport: alternativeSupport,
    alternativeModelWins: alternativeModelWins,
    modelCount: models.length,
    margin: margin,
    severity: severity,
  };
}

/** @param {ReviewEncounter | null | undefined} enc @param {ReviewBurst | null | undefined} burst @param {string | null} expected */
export function speciesCandidateKeyForReviewUnit(enc, burst, expected) {
  var override = burst && burst.species_override;
  if ((override && (override.confirmed || Array.isArray(override.species_list))) ||
      (!override && enc && enc.confirmed_species)) return null;
  var candidates = (burst && burst.species_predictions) || (enc && enc.species_predictions) || [];
  /** @type {ReviewSpeciesRow | null} */ var winner = null;
  candidates.forEach(function(candidate) {
    if (candidate.species !== expected || !candidate.species_key) return;
    if (!winner || Number(candidate.count) * Number(candidate.avg_confidence) > Number(winner.count) * Number(winner.avg_confidence)) winner = candidate;
  });
  return (/** @type {ReviewSpeciesRow | null} */ (winner))?.species_key || null;
}

/** @param {number[]} photoIds @param {Record<number,ReviewPhoto>} photoMap */
export function savedSpeciesConflict(photoIds, photoMap) {
  /** @type {Set<string> | undefined} */ var common;
  /** @type {Map<string,string>} */ var names = new Map();
  for (var pid of photoIds) {
    var identities = photoMap[pid]?.confirmed_species_identities || [];
    if (!identities.length) continue;
    var keys = new Set(identities.map(entry => entry.key));
    for (var entry of identities) names.set(entry.key, entry.name);
    if (!common) common = keys;
    else {
      for (var key of common) {
        if (!keys.has(key)) common.delete(key);
      }
    }
  }
  return common && !common.size ? 'Review conflicting saved species: ' + Array.from(names.values()).join(', ') : '';
}

/** @param {Record<number,ReviewPhoto>} [photoMap] @param {ReviewEncounter[]} [encounters] */
export function buildSpeciesConflictEvidence(photoMap, encounters = currentReviewResults().encounters || []) {
  /** @type {ReviewConflictEvidence} */ var evidence = {};
  // The same species names recur across predictions, models and photos.
  // Locale-aware normalization is expensive in WebKit; do it once per name
  // in this render, without caching decisions that could go stale after edits.
  /** @type {Map<string | null,string>} */ var normalizedNames = new Map();
  function normalizeSpecies(/** @type {string | null} */ name) {
    if (!normalizedNames.has(name)) normalizedNames.set(name, normalizedSpeciesName(name));
    return normalizedNames.get(name) || '';
  }
  encounters.forEach(function(enc) {
    if (enc.bursts && enc.bursts.length > 0) {
      enc.bursts.forEach(function(burst) {
        if (reviewUnitSpeciesConfirmed(enc, burst)) return;
        var expected = speciesCandidateForReviewUnit(enc, burst);
        (burst.photo_ids || burst || []).forEach(function(pid) {
          var photo = requireReviewValue(photoMap)[pid];
          if (photo) evidence[pid] = analyzePhotoSpeciesConflict(photo, expected, normalizeSpecies, speciesCandidateKeyForReviewUnit(enc, burst, expected));
        });
      });
    } else if (!reviewUnitSpeciesConfirmed(enc, null)) {
      var expected = speciesCandidateForReviewUnit(enc, null);
      (enc.photo_ids || []).forEach(function(pid) {
        var photo = requireReviewValue(photoMap)[pid];
        if (photo) evidence[pid] = analyzePhotoSpeciesConflict(photo, expected, normalizeSpecies, speciesCandidateKeyForReviewUnit(enc, null, expected));
      });
    }
  });
  return evidence;
}

/** @param {number | undefined} value */
export function formatSpeciesConfidence(value) {
  return Math.round((Number(value) || 0) * 100) + '%';
}

/** @param {ReviewConflict | null | undefined} issue */
export function speciesConflictTitle(issue) {
  if (!issue || !issue.severity) return '';
  var strength = issue.severity === 'strong' ? 'Strong' : 'Possible';
  var classifiers = issue.modelCount + ' classifier' + (issue.modelCount === 1 ? '' : 's');
  return strength + ' classification conflict: ' + classifiers +
    (issue.modelCount === 1 ? ' averages ' : ' average ') +
    issue.alternativeSpecies + ' at ' + formatSpeciesConfidence(issue.alternativeSupport) +
    ', while ' + issue.expectedSpecies + ' averages ' +
    formatSpeciesConfidence(issue.expectedSupport) + '. Click to inspect this photo and its review group.';
}

/** @param {number[]} photoIds @param {ReviewConflictEvidence} evidence */
function summarizeSpeciesConflicts(photoIds, evidence) {
  var classifiedCount = 0;
  /** @type {ReviewConflict[]} */ var issues = [];
  (photoIds || []).forEach(function(pid) {
    var item = evidence[pid];
    if (item) classifiedCount++;
    if (item && item.severity) issues.push(item);
  });
  if (issues.length === 0) return null;

  /** @type {Record<string,{species: string | null; count: number; strong: number}>} */ var groups = {};
  issues.forEach(function(issue) {
    var key = issue.alternativeKey || normalizedSpeciesName(issue.alternativeSpecies || null);
    if (!groups[key]) groups[key] = {species: issue.alternativeSpecies || null, count: 0, strong: 0};
    requireReviewValue(groups[key]).count++;
    if (issue.severity === 'strong') requireReviewValue(groups[key]).strong++;
  });
  /** @type {{species: string | null; count: number; strong: number} | null} */ var dominant = null;
  Object.keys(groups).forEach(function(key) {
    var group = groups[key];
    if (!dominant || requireReviewValue(group).count > dominant.count ||
        (requireReviewValue(group).count === dominant.count && requireReviewValue(group).strong > dominant.strong)) {
      dominant = group || null;
    }
  });
  return {
    issueCount: issues.length,
    classifiedCount: classifiedCount,
    dominantSpecies: requireReviewValue(/** @type {{species: string | null; count: number; strong: number} | null} */ (dominant)).species,
    dominantCount: requireReviewValue(/** @type {{species: string | null; count: number; strong: number} | null} */ (dominant)).count,
    severity: requireReviewValue(/** @type {{species: string | null; count: number; strong: number} | null} */ (dominant)).strong > 0 ? 'strong' : 'possible',
  };
}

/** @param {ReviewEncounter} enc @param {ReviewConflictEvidence} evidence @param {(photoId: number) => boolean} [inScope] */
export function renderEncounterSpeciesConflict(enc, evidence, inScope) {
  // Photos in a confirmed burst carry no evidence, so the tally covers only
  // the photos whose species is still a suggestion, with or without Hide
  // confirmed. Under a Folder/Collection scope filter, also skip out-of-scope
  // photos so the badge never summarizes hidden evidence; `inScope` defaults
  // to always-true so unscoped callers are unaffected.
  var ids = enc.photo_ids || [];
  if (typeof inScope === 'function') {
    ids = ids.filter(inScope);
  }
  var summary = summarizeSpeciesConflicts(ids, evidence);
  if (!summary) return '';
  var mostPhotosConflict = summary.classifiedCount > 0 &&
    summary.issueCount >= Math.ceil(summary.classifiedCount * 0.6) &&
    summary.dominantCount >= Math.ceil(summary.issueCount * 0.7);
  var title;
  if (mostPhotosConflict) {
    title = summary.issueCount + ' of ' + summary.classifiedCount +
      ' classified photos conflict with this encounter suggestion; most suggest ' +
      summary.dominantSpecies + '. The encounter species suggestion may be wrong.';
  } else {
    title = summary.issueCount + ' of ' + summary.classifiedCount +
      ' classified photos conflict with this encounter suggestion. They may belong in a different group.';
  }
  return '<span class="species-conflict-badge encounter-species-conflict ' + summary.severity +
    '" title="' + escapeAttr(title) + '">&#9888; ' + summary.issueCount +
    ' species conflict' + (summary.issueCount === 1 ? '' : 's') + '</span>';
}

/** @param {ReviewEncounter} enc @param {number} encIdx @param {ReviewBurst} burst @param {number | null | undefined} burstIdx @param {ReviewConflictEvidence} evidence @param {(photoId: number) => boolean} [inScope] */
export function renderBurstSpeciesConflict(enc, encIdx, burst, burstIdx, evidence, inScope) {
  // Under a Folder/Collection scope filter, hidden out-of-scope photos
  // could otherwise drive the dominant count and the Split burst action,
  // producing a badge and a split offer the user can't justify from the
  // visible cards. `inScope` defaults to always-true so unscoped callers
  // are unaffected. A burst that spans the scope boundary gets no Split
  // button: detachBurst() refuses it because the hidden photos would be
  // rewritten too.
  var burstIds = burst.photo_ids || burst || [];
  var ids = burstIds;
  if (typeof inScope === 'function') {
    ids = ids.filter(inScope);
  }
  var splitAllowed = ids.length === burstIds.length;
  var summary = summarizeSpeciesConflicts(ids, evidence);
  // A burst marker should mean the burst itself has a consistent conflict,
  // not merely that one unusual frame inside a long burst needs photo review.
  if (!summary || ids.length < 2 || summary.dominantCount < 2 ||
      summary.dominantCount < Math.ceil(summary.classifiedCount / 2)) return '';
  var title = summary.dominantCount + ' of ' + summary.classifiedCount +
    ' classified photos in this burst suggest ' + summary.dominantSpecies +
    ' instead of the current species suggestion.';
  var html = '<span class="burst-conflict-actions">';
  html += '<span class="species-conflict-badge burst-species-conflict ' + summary.severity +
    '" title="' + escapeAttr(title) + '">&#9888; ' + summary.dominantCount +
    ' suggest ' + escapeHtml(summary.dominantSpecies) + '</span>';
  if (splitAllowed && enc.bursts && enc.bursts.length > 1) {
    html += '<button class="burst-conflict-split"' +
      renderedAction('click', 'detachBurst', {enc: encIdx, burst: burstIdx, stop: true}) + ' title="Move this burst into its own encounter">Split burst</button>';
  }
  html += '</span>';
  return html;
}

/** @param {ReviewPhoto} photo @param {ReviewConflict | null | undefined} issue */
export function photoMatchesPipelineFilter(photo, issue) {
  if (state.activeFilter === 'all') return true;
  if (state.activeFilter === 'SPECIES_CONFLICT') return !!(issue && issue.severity);
  return photo.label === state.activeFilter;
}

/** @param {ReviewEncounter} enc */
export function encounterHasSpeciesSuggestion(enc) {
  return !!(enc && (enc.confirmed_species || (enc.species && enc.species[0])));
}
