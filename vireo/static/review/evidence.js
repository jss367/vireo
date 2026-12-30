// Subject evidence and saved uncertainty are independent of species tags and photo flags.
// ES module.

import { reviewCardMembers } from './cards.js';
import { renderAll } from './controls.js';
import { _predictionEpochStale, loadPredictions } from './loading.js';
import { reviewErrorMessage } from './photo-actions.js';
import { reviewQueue } from './queue-state.js';
import { escapeAttr, escapeHtml, openExternalLink, safeFetch, showToast } from './shared.js';
import { state } from './state.js';

/** The action that rejects the region itself (a subject verdict), not an evidence assessment. */
var REVIEW_REJECT_REGION = 'reject_region';
/** @type {Set<number>} */ var reviewEvidenceSaving = new Set();

/** @param {number|null|undefined} score */
export function reviewRelativeScore(score) {
  return typeof score === 'number' && Number.isFinite(score) ? (score * 100).toFixed(2) : 'unknown';
}

/**
 * What the score beside a name was measured on: a located region, or the full
 * picture, where the name can come from the scenery however high it scores.
 * @param {ReviewPrediction} pred
 */
export function reviewScoreBasis(pred) {
  return pred.detector_model === 'full-image' ? ' relative · whole-frame guess' : ' relative';
}

/** The sentence under a card's score bar. @param {ReviewPrediction} pred */
export function reviewCardScoreHtml(pred) {
  return reviewRelativeScore(pred.confidence) + '% relative score for ' + escapeHtml(pred.species) +
    (pred.detector_model === 'full-image' ? ' · whole-frame guess, no located animal' : '');
}

/** @param {ReviewPrediction} pred */
export function reviewEvidenceDeferred(pred) {
  return ['not_enough_evidence', 'invalid_subject'].includes(pred.evidence?.subject.decision || '');
}

/** @type {Map<number, ReviewPrediction>} */ var reviewPredictionIndex = new Map();
/** @type {ReviewPrediction[]|null} */ var reviewPredictionIndexRows = null;

/**
 * The loaded prediction with this id. The grid asks once per card, so the
 * lookup is an index built once per loaded list; scanning the list for every
 * card takes minutes on a whole-library queue.
 * @param {number} id
 */
function reviewPredictionById(id) {
  if (reviewPredictionIndexRows !== state.predictions) {
    reviewPredictionIndex = new Map(state.predictions.map(function(p) { return [p.id, p]; }));
    reviewPredictionIndexRows = state.predictions;
  }
  return reviewPredictionIndex.get(id);
}

/** @param {number} id */
export function reviewEvidenceBlocksAccept(id) {
  var pred = reviewPredictionById(id);
  if (!pred) return false;
  return reviewCardMembers(pred).some(function(sibling) {
    return reviewEvidenceDeferred(sibling) || reviewEvidenceSaving.has(sibling.detection_id || 0);
  });
}

/**
 * What "nearby" means beside a model's species, shown whenever one is. The
 * radius is the server's (location_cells.RADIUS_KM).
 */
var REVIEW_NEARBY_NOTE = 'Nearby means research-grade iNaturalist observations within 50 km of this photo’s ' +
  'location rounded to a half-degree grid. A species missing from that list is not ruled out.';

/**
 * The models' species for one region, in the server's order. Each carries
 * what the stored iNaturalist list says of it (nothing when there is no
 * result), and the server's sentence follows when the lists hold one species
 * and not another. No row is moved, hidden or preselected here. The sentence
 * ends by saying what a location pick did with the comparison: nothing, that
 * Highlights names the listed species, or that the score floor withheld it.
 * @param {ReviewPrediction} pred
 */
export function reviewModelEvidenceHtml(pred) {
  var evidence = pred.evidence;
  if (!evidence || evidence.model_candidates.length < 2) return '';
  var listed = false;
  var rows = evidence.model_candidates.map(function(candidate) {
    var nearby = candidate.geography?.summary || '';
    if (nearby) listed = true;
    return '<li>' + escapeHtml(candidate.model) + ': ' + escapeHtml(candidate.species) +
      ' · ' + reviewRelativeScore(candidate.relative_score) + '% relative score' +
      (nearby ? ' · <span class="candidate-nearby">' + escapeHtml(nearby) + '</span>' : '') + '</li>';
  }).join('');
  return '<div class="species-evidence"><strong>' +
    (evidence.disagreement ? 'Models disagree on this region' : 'Models propose the same species on this region') +
    '</strong>' +
    (evidence.consensus ? '<p class="combined-evidence">' + escapeHtml(evidence.consensus.explanation) + '</p>' : '') +
    '<ul>' + rows + '</ul>' +
    (evidence.location_comparison ? '<p class="location-comparison">' +
      escapeHtml(evidence.location_comparison.sentence) + '</p>'
      // A pick with no comparison to end (the candidates listed above differ
      // from the ones it was decided on) still says what Highlights shows.
      : evidence.location_pick ? '<p class="location-comparison">' +
        escapeHtml(evidence.location_pick.explanation) + '</p>' : '') +
    (listed ? '<small>' + REVIEW_NEARBY_NOTE + '</small>' : '') + '</div>';
}

/** @param {ReviewPrediction} pred */
export function reviewEvidenceHtml(pred) {
  var e = pred.evidence;
  if (!e) return '';
  var subject = e.subject;
  var raw = e.score.raw_value == null ? 'Raw match score unavailable.' :
    'Raw match: ' + e.score.raw_value.toFixed(4) + ' (' + escapeHtml(e.score.raw_kind || 'scale unknown') + ').';
  var geography = escapeHtml(e.geography.explanation);
  if (e.geography.latitude != null && e.geography.longitude != null) {
    geography = escapeHtml(e.geography.source || '') + ': ' + e.geography.latitude.toFixed(4) + ', ' +
      e.geography.longitude.toFixed(4) + '. ' + geography;
    if (e.geography.observations_url) geography += ' <a target="_blank" rel="noopener noreferrer" href="' +
      escapeAttr(e.geography.observations_url) + '">Nearby observations (50 km)</a>';
    // The request Vireo made, on iNaturalist's own page: the rounded position
    // and the research-grade filter, so the count above can be checked.
    if (e.geography.checked_url) geography += ' · <a target="_blank" rel="noopener noreferrer" href="' +
      escapeAttr(e.geography.checked_url) + '">What Vireo checked</a>';
  }
  var decisions = [
    ['not_enough_evidence', 'Not enough evidence'], [REVIEW_REJECT_REGION, 'Not an animal: reject region'],
    ['subject_valid', 'Animal visible'], ['unreviewed', 'Clear assessment / revisit'],
  ];
  return '<div class="species-evidence">' +
    (e.reasons.length ? '<ul class="evidence-reasons">' + e.reasons.map(function(reason) {
      return '<li>' + escapeHtml(reason) + '</li>';
    }).join('') + '</ul>' : '') +
    '<details><summary>Score, subject and location evidence</summary>' +
    '<p>' + escapeHtml(e.score.model) + ' · ' +
    (e.score.label_count == null ? 'Candidate count unavailable.' : 'Candidates: ' + e.score.label_count + '.') +
    ' ' + raw + '</p><p>' + escapeHtml(e.match.explanation) + '</p>' +
    (e.background ? '<p>Background: ' + escapeHtml(e.background.explanation) + '</p>' : '') +
    '<p>Subject: ' + escapeHtml(subject.detector_model || 'detector unknown') +
    ' · detector score ' + (subject.detector_score == null ? 'unavailable' : subject.detector_score.toFixed(4)) +
    ' · category ' + escapeHtml(subject.category || 'unknown') + '. ' + escapeHtml(subject.explanation) + '</p>' +
    '<p>' + geography + '</p></details>' +
    '<p role="status">' + (reviewEvidenceSaving.has(pred.detection_id || 0) ? 'Saving subject assessment…' :
      'Saved subject assessment: <strong>' + escapeHtml(subject.decision.replaceAll('_', ' ')) + '</strong>.') + '</p>' +
    '<div class="evidence-actions">' + decisions.map(function(pair) {
      return '<button type="button" data-evidence-prediction="' + pred.id + '" data-evidence-decision="' + pair[0] + '"' +
        (subject.decision === pair[0] || reviewEvidenceSaving.has(pred.detection_id || 0) ? ' disabled' : '') + '>' + pair[1] + '</button>';
    }).join('') + '</div><small>Assessments are saved in this library and do not tag species or change keep/reject flags; deferred regions cannot be accepted until you clear the assessment to revisit. Rejecting the region drops it from this library’s review, evidence and grouping (one Undo step; the lightbox’s Subjects panel can restore it).</small></div>';
}

/** Reject the region behind a prediction as background: it is no longer a subject anywhere.
 * @param {number} predictionId */
async function rejectReviewRegion(predictionId) {
  if (state.predictionsReloading) return;
  var pred = state.predictions.find(function(p) { return p.id === predictionId; });
  if (!pred?.evidence || !pred.detection_id || reviewEvidenceSaving.has(pred.detection_id)) return;
  var epoch = state.loadPredictionsEpoch;
  var detectionId = pred.detection_id;
  reviewEvidenceSaving.add(detectionId);
  renderAll();
  try {
    /** @type {{ok?:boolean;changed?:boolean;warning?:string;notice?:string}} */ var saved = await safeFetch('/api/detections/' + detectionId + '/subject-verdict', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({verdict: 'not_animal'}),
    });
    if (!saved || saved.ok !== true) throw new Error('The server did not confirm the rejection.');
    showToast(saved.warning || 'Region rejected as not an animal. Undo restores it.', saved.warning ? 'warning' : 'success');
    // A withdrawn keep deleted the region's unreviewed species predictions.
    if (saved.notice) showToast(saved.notice, 'info');
    if (_predictionEpochStale(epoch)) return;
    await loadPredictions();
  } catch (error) {
    showToast('Region was not rejected: ' + reviewErrorMessage(error, 'Reload before retrying.'), 'error');
  } finally {
    reviewEvidenceSaving.delete(detectionId);
    renderAll();
  }
}

/** @param {number} predictionId @param {string} decision */
async function saveReviewEvidence(predictionId, decision) {
  if (state.predictionsReloading) return;
  var pred = state.predictions.find(function(p) { return p.id === predictionId; });
  if (!pred?.evidence || !pred.detection_id || reviewEvidenceSaving.has(pred.detection_id)) return;
  var epoch = state.loadPredictionsEpoch;
  var detectionId = pred.detection_id;
  reviewEvidenceSaving.add(detectionId);
  renderAll();
  try {
    /** @type {{ok?:boolean;decision:string;revision:number}} */ var saved = await safeFetch('/api/detections/' + detectionId + '/evidence-review', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({decision: decision, observed_revision: pred.evidence.subject.revision,
        observed_workspace_id: reviewQueue.workspace}),
    });
    if (!saved || saved.ok !== true) throw new Error('The server did not confirm the subject assessment.');
    if (_predictionEpochStale(epoch)) return;
    await loadPredictions();
  } catch (error) {
    showToast('Subject assessment was not confirmed: ' + reviewErrorMessage(error, 'Reload before retrying.'), 'error');
  } finally {
    reviewEvidenceSaving.delete(detectionId);
    // The reload above advances the epoch. Render the current scope after
    // releasing the save guard so its freshly loaded cards stop saying Saving.
    renderAll();
  }
}

export function bindReviewEvidence() {
  document.getElementById('reviewEvidenceFilter')?.addEventListener('change', function(event) {
    state.reviewEvidenceFilter = /** @type {HTMLSelectElement} */ (event.target).value;
    renderAll();
  });
  document.getElementById('grid')?.addEventListener('click', function(event) {
    if (!(event.target instanceof Element)) return;
    // The iNaturalist links of the location evidence open in the system browser.
    var link = event.target.closest(/** @type {'a'} */ ('.species-evidence a[target="_blank"]'));
    if (link) { openExternalLink(event, link.href); return; }
    var button = event.target.closest(/** @type {'button'} */ ('button[data-evidence-prediction]'));
    if (!button) return;
    if (button.dataset.evidenceDecision === REVIEW_REJECT_REGION) rejectReviewRegion(Number(button.dataset.evidencePrediction));
    else saveReviewEvidence(Number(button.dataset.evidencePrediction), button.dataset.evidenceDecision || '');
  });
}
