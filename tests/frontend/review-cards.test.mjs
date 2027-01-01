import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness() {
  // The page's `state` object (state.js) and the names the modules import
  // from shared.js and from the page files these tests leave out.
  const ctx = vm.createContext({window: {}, Set, Map, JSON, Number,
    state: {predictions: [], allPredictions: [], currentModel: 'all', currentTab: 'pending',
      currentSort: 'confidence_desc', minConfidence: 0, currentLabelsFingerprint: null,
      reviewEvidenceFilter: 'all', predictionsReloading: false, loadPredictionsEpoch: 1},
    _predictionEpochStale: epoch => epoch !== ctx.state.loadPredictionsEpoch,
    renderAll() {}, reviewQueue: {workspace: 1},
    escapeHtml: value => String(value).replaceAll('<', '&lt;'),
    escapeAttr: value => String(value),
    decidedPredictionIds: applied => applied.prediction_ids || [],
  });
  for (const file of ['cards', 'evidence', 'grid', 'decisions']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/review/${file}.js`, 'utf8')), ctx);
  }
  ctx.state.predictions = [
    row(1, 10, 'bio', 'bio', .95), row(2, 11, 'bio', 'bio', .6),
    row(3, 11, 'inat', 'inat', .9), row(4, 12, 'inat', 'inat', .85),
    row(5, 12, 'third', null, .8),
  ];
  ctx.state.allPredictions = ctx.state.predictions;
  return ctx;
}

function row(id, photo, model, group, confidence) {
  return {id, photo_id: photo, detection_id: photo, model, group_id: group, confidence,
    filename: `${photo}.jpg`, status: 'pending', species: 'Blue Tit',
    consensus_species: 'Blue Tit', consensus_species_key: 'taxon:1',
    labels_fingerprint: model, card_id: 'merged-blue', vote_count: 2, total_votes: 2};
}

const ids = rows => Array.from(rows, p => p.id).sort();

test('photo pages preserve burst links and separate two subjects in the same frame', () => {
  const ctx = harness();
  ctx.state.predictions.forEach(p => { p.card_id = 'local:' + p.photo_id; });
  ctx.joinPagedReviewCards(ctx.state.predictions);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[0])), [1, 2, 3, 4, 5]);
  ctx.state.predictions.push({...ctx.state.predictions[0], id: 6, detection_id: 100});
  ctx.joinPagedReviewCards(ctx.state.predictions);
  ctx.invalidateReviewCardIndex();
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[0])), [1]);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[1])), [2, 3]);
});

test('one merged card exposes every model and counts distinct photos and cards', () => {
  const ctx = harness();
  assert.equal(ctx.getVisibleItems().length, 1);
  const pred = ctx.state.predictions[0];
  assert.deepEqual(ids(ctx.reviewCardMembers(pred)), [1, 2, 3, 4, 5]);
  assert.equal(ctx.reviewCardPhotoCount(pred), 3);
  assert.equal(ctx.reviewCardCounts().pending, 1);
  const html = ctx.reviewCardModelsHtml(pred);
  for (const name of ['bio', 'inat', 'third']) assert.ok(html.includes(name));
  assert.ok(html.includes('2/2 votes'));
  assert.ok(html.includes('95.00% best relative score'));
  assert.match(ctx.reviewPredictionActions(pred, 'Blue Tit'), /Tag 3 photos/);
  assert.match(ctx.groupMembersHtml(pred), /data-group-id="bio"/);
  assert.match(ctx.groupMembersHtml(pred), /data-group-id="inat"/);
});

test('model and fingerprint filters retain per-model cards and exact request scope', () => {
  const ctx = harness();
  ctx.state.currentModel = 'inat';
  assert.deepEqual(ids(ctx.getVisibleItems()), [3]);
  assert.deepEqual(JSON.parse(ctx.reviewCardRequest(ctx.state.predictions[2]).body), {
    review_prediction_ids: [3, 4], observed_workspace_id: 1,
  });
  ctx.state.currentModel = 'all';
  ctx.state.currentLabelsFingerprint = 'third';
  assert.deepEqual(ids(ctx.getVisibleItems()), [5]);
  assert.deepEqual(JSON.parse(ctx.reviewCardRequest(ctx.state.predictions[4]).body).review_prediction_ids, [5]);
});

test('model chips use evidence for the consensus species and never borrow a minority score', () => {
  const ctx = harness();
  Object.assign(ctx.state.predictions[0], {species: 'Other bird', species_key: 'taxon:other', confidence: .99});
  ctx.state.predictions[1].species_key = 'taxon:1';
  let html = ctx.reviewCardModelsHtml(ctx.state.predictions[0]);
  assert.ok(html.includes('bio · 60.00% best relative score'));
  assert.equal(html.includes('99.00%'), false);
  ctx.state.predictions[1].species_key = 'taxon:other';
  html = ctx.reviewCardModelsHtml(ctx.state.predictions[0]);
  assert.ok(html.includes('bio · Relative score unavailable for this species'));
});

test('hiding a connecting frame splits cards instead of submitting a disconnected selection', () => {
  const ctx = harness();
  // Remove both models on the connecting photo through the confidence filter.
  ctx.state.predictions[2].confidence = .6;
  ctx.state.minConfidence = .75;
  assert.deepEqual(ids(ctx.getVisibleItems()), [1, 4]);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[0])), [1]);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[3])), [4, 5]);
});

test('two detections in one photo stay on separate cards and decide independently', async () => {
  const ctx = harness();
  // One photo with two detections (left + right), both classified by two
  // models. Each row has its own detection_id but shares photo_id.
  ctx.state.predictions = [
    {...row(10, 20, 'bio', null, .9), detection_id: 100, card_id: 'left'},
    {...row(11, 20, 'inat', null, .9), detection_id: 100, card_id: 'left'},
    {...row(12, 20, 'bio', null, .9), detection_id: 200, card_id: 'right'},
    {...row(13, 20, 'inat', null, .9), detection_id: 200, card_id: 'right'},
  ];
  ctx.state.allPredictions = ctx.state.predictions;
  assert.equal(ctx.getVisibleItems().length, 2);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[0])), [10, 11]);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[2])), [12, 13]);
  // Accepting the left card submits only its two members and leaves the right
  // card's rows pending, so the other subject stays independently reviewable.
  let sent;
  ctx.safeFetch = async (url, options) => {
    sent = {url, body: JSON.parse(options.body)};
    return {prediction_ids: [10, 11]};
  };
  await ctx.acceptPrediction(10);
  assert.deepEqual(sent.body.review_prediction_ids.sort(), [10, 11]);
  assert.equal(ctx.state.predictions[0].status, 'accepted');
  assert.equal(ctx.state.predictions[1].status, 'accepted');
  assert.equal(ctx.state.predictions[2].status, 'pending');
  assert.equal(ctx.state.predictions[3].status, 'pending');
});

test('a hidden connecting frame does not merge separate detections in one photo', () => {
  const ctx = harness();
  // Two detections in photo 20 keep their own cards even after a confidence
  // filter removes one row from each: the reconnection keys on detection_id,
  // not photo_id, so the shared frame cannot stitch the subjects together.
  ctx.state.predictions = [
    {...row(20, 20, 'bio', 'gL', .95), detection_id: 100, card_id: 'left'},
    {...row(21, 20, 'inat', 'iL', .5), detection_id: 100, card_id: 'left'},
    {...row(22, 20, 'bio', 'gR', .5), detection_id: 200, card_id: 'right'},
    {...row(23, 20, 'inat', 'iR', .95), detection_id: 200, card_id: 'right'},
  ];
  ctx.state.allPredictions = ctx.state.predictions;
  ctx.state.minConfidence = .75;
  assert.deepEqual(ids(ctx.getVisibleItems()), [20, 23]);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[0])), [20]);
  assert.deepEqual(ids(ctx.reviewCardMembers(ctx.state.predictions[3])), [23]);
});

test('model and fingerprint filters preserve subject splits inside one legacy burst', () => {
  const ctx = harness();
  ctx.state.predictions = [
    {...row(10, 20, 'bio', 'shared', .95), detection_id: 100, card_id: 'left'},
    {...row(11, 20, 'inat', 'shared', .9), detection_id: 100, card_id: 'left'},
    {...row(12, 20, 'bio', 'shared', .9), detection_id: 200, card_id: 'right'},
    {...row(13, 20, 'inat', 'shared', .95), detection_id: 200, card_id: 'right'},
  ];
  ctx.state.allPredictions = ctx.state.predictions;
  assert.equal(ctx.getVisibleItems().length, 2);
  ctx.state.currentModel = 'bio';
  assert.equal(ctx.getVisibleItems().length, 2);
  assert.deepEqual(JSON.parse(ctx.reviewCardRequest(ctx.state.predictions[0]).body).review_prediction_ids, [10]);
  assert.deepEqual(JSON.parse(ctx.reviewCardRequest(ctx.state.predictions[2]).body).review_prediction_ids, [12]);
  ctx.state.currentModel = 'all';
  ctx.state.currentLabelsFingerprint = 'inat';
  assert.equal(ctx.getVisibleItems().length, 2);
  assert.deepEqual(JSON.parse(ctx.reviewCardRequest(ctx.state.predictions[1]).body).review_prediction_ids, [11]);
  assert.deepEqual(JSON.parse(ctx.reviewCardRequest(ctx.state.predictions[3]).body).review_prediction_ids, [13]);
});

test('different species, disjoint cards and previous decisions stay separate', () => {
  const ctx = harness();
  const other = {...row(6, 11, 'other', null, .7), card_id: 'other-species', species: 'Other', consensus_species_key: 'taxon:2'};
  const disjoint = {...row(7, 13, 'bio', 'far', .7), card_id: 'disjoint-blue'};
  const decided = {...row(8, 10, 'old', null, .7), card_id: 'accepted-blue', status: 'accepted'};
  ctx.state.predictions.push(other, disjoint, decided);
  assert.equal(ctx.getVisibleItems().length, 3);
  assert.equal(ctx.reviewCardCounts().accepted, 1);
  assert.equal(ctx.reviewCardCounts().pending, 3);
  ctx.state.currentTab = 'all';
  assert.equal(ctx.getVisibleItems().length, 4);
});

test('a deferred member in another model blocks the entire merged card', () => {
  const ctx = harness();
  ctx.state.predictions[4].evidence = {subject: {decision: 'not_enough_evidence'}};
  assert.equal(ctx.reviewEvidenceBlocksAccept(1), true);
  assert.equal(ctx.visiblePendingCards().length, 0);
  ctx.state.currentModel = 'bio';
  assert.equal(ctx.reviewEvidenceBlocksAccept(1), false, 'a filtered action does not reach the deferred model');
});

test('accept and reject submit all members and consume the confirmed IDs', async () => {
  for (const decision of ['accept', 'reject']) {
    const ctx = harness();
    let sent;
    ctx.safeFetch = async (url, options) => {
      sent = {url, body: JSON.parse(options.body)};
      return {[decision === 'accept' ? 'prediction_ids' : 'rejected_prediction_ids']: [1, 2, 3, 4, 5]};
    };
    await ctx[decision === 'accept' ? 'acceptPrediction' : 'rejectPrediction'](1);
    assert.equal(sent.url, `/api/predictions/1/${decision}`);
    assert.deepEqual(sent.body.review_prediction_ids.sort(), [1, 2, 3, 4, 5]);
    assert.equal(ctx.state.predictions.every(p => p.status === (decision === 'accept' ? 'accepted' : 'rejected')), true);
  }
});

test('Accept All visits a merged card once and continues to unrelated cards', async () => {
  const ctx = harness();
  ctx.state.predictions.push({...row(6, 13, 'bio', null, .7), card_id: 'other-blue'});
  ctx.groupedDecisionTracker = () => {
    const done = new Set();
    return {alreadyDecided: id => done.has(id), record: applied => {
      applied.prediction_ids.forEach(id => done.add(id));
      return applied.prediction_ids;
    }};
  };
  const sent = [];
  ctx.safeFetch = async (url, options) => {
    const ids = JSON.parse(options.body).review_prediction_ids;
    sent.push(ids);
    return {prediction_ids: ids};
  };
  await ctx.acceptAllPending();
  assert.equal(sent.length, 2);
  assert.deepEqual(sent.flat().sort(), [1, 2, 3, 4, 5, 6]);
});

test('Accept All stops when a local model filter changes during a request', async () => {
  const ctx = harness();
  ctx.state.predictions.push({...row(6, 13, 'bio', null, .7), card_id: 'other-blue'});
  ctx.groupedDecisionTracker = () => ({
    alreadyDecided: () => false, record: applied => applied.prediction_ids,
  });
  let calls = 0;
  ctx.safeFetch = async () => {
    calls++;
    ctx.state.currentModel = 'bio';
    return {prediction_ids: [1, 2, 3, 4, 5]};
  };
  await ctx.acceptAllPending();
  assert.equal(calls, 1);
  assert.equal(ctx.state.predictions[5].status, 'pending');
});

test('skipping a prediction moves it behind the other pending cards without recording a decision', () => {
  const ctx = harness();
  ctx.state.predictions.forEach(p => { p.card_id = String(p.id); });
  let keydown;
  ctx.Element = class {};
  ctx.HTMLElement = ctx.Element;
  ctx.document = {querySelector: selector => selector.startsWith('#grid .keyboard-target') ? {} : null, addEventListener: (_, handler) => { keydown = handler; }};
  ctx.state.mode = 'review';
  ctx.renderGrid = () => {};
  ctx.matchesShortcut = (event, key) => event.key === key;
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/review/keyboard.js', 'utf8')), ctx);
  ctx.setReviewShortcuts({accept: 'a', reject: 'x', skip_pending: 's'});
  ctx.bindReviewKeyboard();
  const before = Array.from(ctx.visiblePendingCards(), p => p.id);
  assert.ok(before.length > 1);
  keydown({key: 's', preventDefault() {}});
  assert.deepEqual(Array.from(ctx.visiblePendingCards(), p => p.id), [...before.slice(1), before[0]]);
  assert.ok(ctx.state.predictions.every(p => p.status === 'pending'));
});

test('combined suggestion is escaped and preserves both model guesses', () => {
  const ctx = harness();
  const html = ctx.reviewModelEvidenceHtml({evidence: {
    disagreement: true, consensus: {explanation: 'Inspect <Robin> first.'},
    model_candidates: [{model: 'A', species: 'Robin', relative_score: .9},
      {model: 'B', species: 'Thrush', relative_score: .8}],
  }});
  assert.match(html, /Inspect &lt;Robin> first/);
  assert.match(html, /A: Robin/);
  assert.match(html, /B: Thrush/);
  assert.doesNotMatch(html, /<Robin>/);
});
