import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness() {
  const ctx = vm.createContext({window: {}, Set, Map, Number, JSON, console,
    state: {predictions: [], allPredictions: [], currentModel: 'all', currentTab: 'all',
      currentSort: 'filename', minConfidence: 0, currentLabelsFingerprint: null,
      reviewEvidenceFilter: 'all', predictionsReloading: false, loadPredictionsEpoch: 1},
    _predictionEpochStale: epoch => epoch !== ctx.state.loadPredictionsEpoch,
    renderAll() {}, reviewQueue: {workspace: 2},
    reviewErrorMessage: (error, fallback) => error?.message || fallback,
    showToast() {},
  });
  for (const file of ['cards', 'evidence', 'grid', 'decisions']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/review/${file}.js`, 'utf8')), ctx);
  }
  return ctx;
}

function prediction(id, detection, decision = 'unreviewed', group_id = null) {
  return {id, detection_id: detection, photo_id: 1, status: 'pending', filename: 'DSC_2542.NEF',
    confidence: .9994, group_id, evidence: {subject: {decision, revision: 0}, reasons: ['Models propose different species for this region']}};
}

test('relative score preserves the reported plover value instead of displaying 100% confidence', () => {
  const ctx = harness();
  assert.equal(ctx.reviewRelativeScore(.9994), '99.94');
  assert.equal(ctx.reviewRelativeScore(null), 'unknown');
  assert.equal(ctx.reviewRelativeScore(NaN), 'unknown');
});

test('a score measured on the full picture is labeled as a whole-frame guess', () => {
  const ctx = harness();
  ctx.escapeHtml = String;
  assert.equal(ctx.reviewScoreBasis({detector_model: 'full-image'}), ' relative · whole-frame guess');
  assert.equal(ctx.reviewScoreBasis({detector_model: 'megadetector-v6'}), ' relative');
  assert.equal(ctx.reviewScoreBasis({}), ' relative');
  const wren = {species: 'Canyon Wren', confidence: .9774};
  assert.equal(ctx.reviewCardScoreHtml(wren), '97.74% relative score for Canyon Wren');
  assert.equal(ctx.reviewCardScoreHtml({...wren, detector_model: 'full-image'}),
    '97.74% relative score for Canyon Wren · whole-frame guess, no located animal');
});

test('questionable queue keeps separate animals, merges models on one region, and retains burst members', () => {
  const ctx = harness();
  ctx.state.predictions = [prediction(1, 10), prediction(2, 10), prediction(3, 11)];
  ctx.state.reviewEvidenceFilter = 'questionable';
  assert.deepEqual(Array.from(ctx.getVisibleItems(), p => p.id), [1, 3]);
  assert.deepEqual(Array.from(ctx.getVisibleItems(true), p => p.id), [1, 2, 3]);
  ctx.state.predictions[0].evidence.reasons = [];
  assert.deepEqual(Array.from(ctx.getVisibleItems(), p => p.id), [2, 3]);
});

test('deferred subjects and every affected burst are excluded from Accept All and direct accepts', async () => {
  const ctx = harness();
  ctx.state.predictions = [prediction(1, 10, 'not_enough_evidence', 'burst'),
    prediction(2, 11, 'unreviewed', 'burst'), prediction(3, 12), prediction(4, 13, 'invalid_subject')];
  assert.deepEqual(Array.from(ctx.visiblePendingCards(), p => p.id), [3]);
  let sent = 0;
  ctx.safeFetch = async () => {sent++;};
  await ctx.acceptPrediction(1);
  await ctx.acceptPrediction(2);
  await ctx.acceptAlternative(15, 1);
  assert.equal(sent, 0);
  ctx.state.reviewEvidenceFilter = 'deferred';
  assert.deepEqual(Array.from(ctx.getVisibleItems(), p => p.id), [1, 4]);
});

test('saving uncertainty carries observed workspace and revision, double clicks send once', async () => {
  const ctx = harness();
  ctx.state.predictions = [prediction(1, 10)];
  let done, sent, reloaded = 0, lastRenderedSaving = false;
  ctx.renderAll = () => {lastRenderedSaving = ctx.reviewEvidenceSaving.has(10);};
  ctx.safeFetch = async (url, options) => {sent = {url, body: JSON.parse(options.body)};return new Promise(resolve => {done = resolve;});};
  ctx.loadPredictions = async () => {reloaded++;ctx.state.loadPredictionsEpoch++;};
  const pending = ctx.saveReviewEvidence(1, 'not_enough_evidence');
  assert.deepEqual(Array.from(ctx.visiblePendingCards(), p => p.id), []);
  await ctx.saveReviewEvidence(1, 'invalid_subject');
  assert.deepEqual(sent, {url:'/api/detections/10/evidence-review', body:{decision:'not_enough_evidence',observed_revision:0,observed_workspace_id:2}});
  done({ok:true,decision:'not_enough_evidence',revision:1});
  await pending;
  assert.equal(reloaded, 1);
  assert.equal(ctx.reviewEvidenceSaving.size, 0);
  assert.equal(lastRenderedSaving, false, 'render after releasing the save guard, even after a reload advances the epoch');
});

test('a stale save response cannot overwrite the newly loaded scope', async () => {
  const ctx = harness();
  ctx.state.predictions = [prediction(1, 10)];
  let done, reloaded = 0;
  ctx.safeFetch = async () => new Promise(resolve => {done = resolve;});
  ctx.loadPredictions = async () => {reloaded++;};
  const pending = ctx.saveReviewEvidence(1, 'not_enough_evidence');
  ctx.state.loadPredictionsEpoch++;
  done({ok:true,decision:'not_enough_evidence',revision:1});
  await pending;
  assert.equal(reloaded, 0);
});

test('rejecting a region posts the verdict, reloads the queue once, and blocks a double click', async () => {
  const ctx = harness();
  ctx.state.predictions = [prediction(1, 10)];
  let done, sent = [], reloaded = 0, toasts = [];
  ctx.safeFetch = async (url, options) => {sent.push({url, body: JSON.parse(options.body)});return new Promise(resolve => {done = resolve;});};
  ctx.loadPredictions = async () => {reloaded++;ctx.state.loadPredictionsEpoch++;};
  ctx.showToast = (message, kind) => {toasts.push([message, kind]);};
  const pending = ctx.rejectReviewRegion(1);
  assert.equal(ctx.reviewEvidenceSaving.has(10), true);
  await ctx.rejectReviewRegion(1);
  assert.deepEqual(sent, [{url: '/api/detections/10/subject-verdict', body: {verdict: 'not_animal'}}]);
  done({ok: true, changed: true, verdict: 'not_animal'});
  await pending;
  assert.equal(reloaded, 1);
  assert.equal(ctx.reviewEvidenceSaving.size, 0);
  assert.deepEqual(toasts, [['Region rejected as not an animal. Undo restores it.', 'success']]);
  // The evidence buttons route the region action to the verdict, not to evidence-review.
  const full = prediction(1, 10);
  Object.assign(full.evidence, {
    score: {model: 'bioclip', explanation: 'relative', raw_value: null, raw_kind: null, label_count: 3},
    match: {explanation: 'listed'}, geography: {explanation: 'unknown'},
    subject: {decision: 'unreviewed', revision: 0, detector_model: 'megadetector-v6', detector_score: .9, category: 'animal', explanation: 'box'},
  });
  ctx.escapeHtml = text => String(text);
  ctx.escapeAttr = text => String(text);
  const html = ctx.reviewEvidenceHtml(full);
  assert.match(html, /data-evidence-decision="reject_region"[^>]*>Not an animal: reject region/);
  assert.doesNotMatch(html, /data-evidence-decision="invalid_subject"/);
});

test('a rejection the server did not confirm is reported and keeps the queue', async () => {
  const ctx = harness();
  ctx.state.predictions = [prediction(1, 10)];
  let reloaded = 0, toasts = [];
  ctx.safeFetch = async () => ({ok: false});
  ctx.loadPredictions = async () => {reloaded++;};
  ctx.showToast = (message, kind) => {toasts.push([message, kind]);};
  await ctx.rejectReviewRegion(1);
  assert.equal(reloaded, 0);
  assert.equal(toasts.length, 1);
  assert.equal(toasts[0][1], 'error');
  assert.match(toasts[0][0], /^Region was not rejected: /);
});

test('nearby-species evidence shows the server sentence as written, with both links', () => {
  const ctx = harness();
  ctx.escapeHtml = text => String(text).replaceAll('<', '&lt;');
  ctx.escapeAttr = text => String(text).replaceAll('"', '&quot;');
  const explanation = 'Common Loon (Gavia immer) is not among the 555 bird species iNaturalist lists ' +
    'with research-grade observations within 50 km of this photo\'s location rounded to a half-degree ' +
    'grid (32.75, -117.25) (checked 2026-12-18). That does not rule it out: nearby observations are ' +
    'not a complete range, and iNaturalist may list it under another name. Check the location, the ' +
    'season and vagrants.';
  const card = geography => {
    const full = prediction(1, 10);
    Object.assign(full.evidence, {
      score: {model: 'bioclip', explanation: 'relative', raw_value: null, raw_kind: null, label_count: 3},
      match: {explanation: 'listed'}, geography,
      subject: {decision: 'unreviewed', revision: 0, detector_model: 'megadetector-v6', detector_score: .9, category: 'animal', explanation: 'box'},
    });
    return ctx.reviewEvidenceHtml(full);
  };
  const checked = card({state: 'not_recorded_nearby', explanation, latitude: 32.7157, longitude: -117.1611,
    source: 'Catalog GPS', observations_url: 'https://www.inaturalist.org/observations?lat=32.7157',
    checked_url: 'https://www.inaturalist.org/observations?lat=32.75&lng=-117.25&radius=50'});
  assert.ok(checked.includes('Catalog GPS: 32.7157, -117.1611. ' + explanation));
  assert.match(checked, /href="https:\/\/www\.inaturalist\.org\/observations\?lat=32\.7157">Nearby observations \(50 km\)<\/a>/);
  assert.match(checked, /href="https:\/\/www\.inaturalist\.org\/observations\?lat=32\.75&lng=-117\.25&radius=50">What Vireo checked<\/a>/);
  // The state changes no control on the card: the same card without it differs only in that paragraph.
  // (A review reason for a pending not-recorded prediction is the server's, in evidence.reasons.)
  const unchecked = card({state: 'unknown', reason: 'not_checked', explanation: 'Not asked yet.',
    latitude: 32.7157, longitude: -117.1611, source: 'Catalog GPS',
    observations_url: 'https://www.inaturalist.org/observations?lat=32.7157'});
  assert.doesNotMatch(unchecked, /What Vireo checked/);
  const paragraph = /<p>Catalog GPS: .*?<\/p><\/details>/s;
  assert.equal(checked.replace(paragraph, ''), unchecked.replace(paragraph, ''));
  // A photo with no position shows the reason alone, and no link.
  const unlocated = card({state: 'unknown', reason: 'no_location', explanation: 'Vireo has no usable location for this photo.'});
  assert.ok(unlocated.includes('<p>Vireo has no usable location for this photo.</p></details>'));
  assert.doesNotMatch(unlocated, /inaturalist\.org/);
});

test('the comparison box shows each model\'s nearby result beside its species and the server sentence, in the server\'s order', () => {
  const ctx = harness();
  ctx.escapeHtml = text => String(text).replaceAll('<', '&lt;');
  const sentence = 'Nearby observations tell these candidates apart. Sick\'s Swift (BioCLIP-2.5) has 212 ' +
    'research-grade observations on iNaturalist near this photo\'s location. Vaux\'s Swift (iNat21) is not on ' +
    'iNaturalist\'s list for that location.';
  const box = (candidates, comparison) => {
    const pred = prediction(1, 10);
    Object.assign(pred.evidence, {disagreement: true, model_candidates: candidates});
    if (comparison) pred.evidence.location_comparison = comparison;
    return ctx.reviewModelEvidenceHtml(pred);
  };
  // The lower-scored candidate is the recorded one and stays second.
  const vaux = {model: 'iNat21', species: 'Vaux\'s Swift', relative_score: .91,
    geography: {state: 'not_recorded_nearby', summary: 'not on iNaturalist\'s nearby list'}};
  const sicks = {model: 'BioCLIP-2.5', species: 'Sick\'s Swift', relative_score: .4,
    geography: {state: 'recorded_nearby', observation_count: 212, summary: '212 research-grade observations nearby'}};
  const html = box([vaux, sicks], {sentence, recorded: [], not_recorded: [], unknown: []});
  assert.ok(html.includes('<ul><li>iNat21: Vaux\'s Swift · 91.00% relative score · ' +
    '<span class="candidate-nearby">not on iNaturalist\'s nearby list</span></li>' +
    '<li>BioCLIP-2.5: Sick\'s Swift · 40.00% relative score · ' +
    '<span class="candidate-nearby">212 research-grade observations nearby</span></li></ul>' +
    '<p class="location-comparison">' + sentence + '</p>'));
  assert.match(html, /Nearby means research-grade iNaturalist observations within 50 km of this photo’s location rounded to a half-degree grid\. A species missing from that list is not ruled out\.<\/small>/);
  // The box is evidence only: it holds no control that accepts, tags or picks a candidate.
  assert.doesNotMatch(html, /<button|<a |<input|data-evidence|btn-accept/);

  // A candidate with no result shows nothing beside its species, and no sentence is invented.
  const unknown = {model: 'Third', species: 'Swift sp.', relative_score: .2, geography: {state: 'unknown', reason: 'not_checked'}};
  const mixed = box([sicks, unknown]);
  assert.ok(mixed.includes('<li>Third: Swift sp. · 20.00% relative score</li>'));
  assert.doesNotMatch(mixed, /location-comparison/);
  assert.match(mixed, /Nearby means/);
  // Without a nearby result the box ends after the scores.
  const off = {state: 'unknown', reason: 'checks_off'};
  const plain = box([{...vaux, geography: off}, {...sicks, geography: off}]);
  assert.equal(plain, '<div class="species-evidence"><strong>Models disagree on this region</strong><ul>' +
    '<li>iNat21: Vaux\'s Swift · 91.00% relative score</li><li>BioCLIP-2.5: Sick\'s Swift · 40.00% relative score</li></ul></div>');
  assert.equal(box([{...vaux, geography: undefined}, {...sicks, geography: undefined}]), plain);
  assert.equal(box([sicks]), '');
  // The sentence is the server's text, escaped like any other.
  assert.ok(box([vaux, sicks], {sentence: 'a <b> c'}).includes('<p class="location-comparison">a &lt;b> c</p>'));
});

test('the species of the same genus on the list are a sentence of the explanation, never an action', () => {
  const ctx = harness();
  ctx.escapeHtml = text => String(text).replaceAll('<', '&lt;');
  ctx.escapeAttr = text => String(text).replaceAll('"', '&quot;');
  const absent = 'Eurasian Coot (Fulica atra) is not among the 555 bird species iNaturalist lists with ' +
    'research-grade observations within 50 km of this photo\'s location rounded to a half-degree grid ' +
    '(19.75, -155.75) (checked 2026-12-18).';
  const relatives = ' The only Fulica species on that list is Hawaiian Coot (Fulica alai), with 1,204 research-grade observations.';
  const caveat = ' That does not rule it out: nearby observations are not a complete range, and iNaturalist ' +
    'may list it under another name. Check the location, the season and vagrants.';
  const card = geography => {
    const full = prediction(1, 10);
    Object.assign(full.evidence, {
      score: {model: 'bioclip', explanation: 'relative', raw_value: null, raw_kind: null, label_count: 3},
      match: {explanation: 'listed'}, geography: {state: 'not_recorded_nearby', ...geography},
      reasons: ['Not on iNaturalist\'s list of species recorded near this photo\'s location'],
      subject: {decision: 'unreviewed', revision: 0, detector_model: 'megadetector-v6', detector_score: .9, category: 'animal', explanation: 'box'},
    });
    return ctx.reviewEvidenceHtml(full);
  };
  const withRelatives = card({explanation: absent + relatives + caveat, nearby_relatives: [
    {taxon_id: 473, scientific_name: 'Fulica alai', common_name: 'Hawaiian Coot', observation_count: 1204}]});
  const without = card({explanation: absent + caveat});
  assert.ok(withRelatives.includes('<p>' + absent + relatives + caveat + '</p></details>'));
  // The reason the server gave the pending prediction is listed on the card.
  assert.ok(withRelatives.includes('<ul class="evidence-reasons"><li>Not on iNaturalist\'s list of species recorded near this photo\'s location</li></ul>'));
  // The relative adds one sentence and nothing to press: the cards differ only by it.
  assert.equal(withRelatives.replace(relatives, ''), without);
  assert.equal(withRelatives.match(/<button/g).length, 4);
  assert.doesNotMatch(withRelatives, /Hawaiian Coot<\/(a|button)>|data-relative|473/);
});
