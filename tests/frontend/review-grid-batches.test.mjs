import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

// The Review grid builds its cards in batches, and one render shares the
// filtered rows. These run the page's own modules against a minimal DOM.

function element() {
  return {innerHTML: '', textContent: '', hidden: false, style: {setProperty() {}},
    insertAdjacentHTML(_where, html) { this.innerHTML += html; },
    addEventListener() {}};
}

function harness(count) {
  const elements = {};
  const ctx = vm.createContext({window: {}, Set, Map, JSON, Number, Math, Object, Array,
    document: {querySelector: () => ({classList: {add() {}}}), getElementById: id => elements[id] || (elements[id] = element())},
    state: {predictions: [], allPredictions: [], currentModel: 'all', currentTab: 'all',
      currentCollection: 'all', currentPhotoIdFilter: null, thumbSize: 400,
      currentSort: 'filename', minConfidence: 0, currentLabelsFingerprint: null,
      reviewEvidenceFilter: 'all', predictionsReloading: false, loadPredictionsEpoch: 1},
    _predictionEpochStale: epoch => epoch !== ctx.state.loadPredictionsEpoch,
    renderAll() {}, reviewQueue: {workspace: 1}, reviewDetectionBoxesVisible: true,
    escapeHtml: value => String(value).replaceAll('<', '&lt;'),
    escapeAttr: value => String(value),
    // shared.js's forwarders to the navbar and lightbox.
    decidedPredictionIds: applied => applied.prediction_ids || [],
    thumbnailUrl: pred => '/thumbnails/' + pred.photo_id + '.jpg',
    photoHasOrientationEdit: () => false,
    rememberPhotoEditRecipe() {},
  });
  for (const file of ['cards', 'evidence', 'grid', 'decisions']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/review/${file}.js`, 'utf8')), ctx);
  }
  ctx.state.predictions = Array.from({length: count}, (_, i) => row(i + 1));
  ctx.state.allPredictions = ctx.state.predictions;
  return {ctx, elements};
}

function row(id) {
  const name = String(id).padStart(4, '0');
  return {id, photo_id: 1000 + id, detection_id: 2000 + id, model: 'bio', group_id: null,
    confidence: .9, filename: `${name}.jpg`, status: 'pending', species: 'Blue Tit',
    consensus_species: 'Blue Tit', consensus_species_key: 'taxon:1',
    labels_fingerprint: 'bio', card_id: `card-${id}`};
}

const built = el => (el.innerHTML.match(/data-pred-id="/g) || []).length;

test('the grid builds one batch, says how many cards it shows, and adds a batch on request', () => {
  const {ctx, elements} = harness(150);
  ctx.renderGrid();
  assert.equal(built(elements.grid), 60);
  assert.equal(elements.gridMore.hidden, false);
  assert.equal(elements.gridMoreStatus.textContent, 'Showing 60 of 150 cards. More appear as you scroll.');
  assert.equal(elements.gridMoreBtn.textContent, 'Show 60 more');
  ctx.showMoreReviewCards();
  assert.equal(built(elements.grid), 120);
  assert.equal(elements.gridMoreBtn.textContent, 'Show 30 more');
  ctx.showMoreReviewCards();
  assert.equal(built(elements.grid), 150);
  assert.equal(elements.gridMore.hidden, true);
  ctx.showMoreReviewCards();
  assert.equal(built(elements.grid), 150, 'nothing is left to add');
});

test('a short queue is built whole and offers nothing more', () => {
  const {ctx, elements} = harness(12);
  ctx.renderGrid();
  assert.equal(built(elements.grid), 12);
  assert.equal(elements.gridMore.hidden, true);
});

test('re-rendering the same view keeps the cards already built; another view starts over', () => {
  const {ctx, elements} = harness(150);
  ctx.renderGrid();
  ctx.showMoreReviewCards();
  ctx.state.predictions[0].status = 'accepted';
  ctx.renderGrid();
  assert.equal(built(elements.grid), 120, 'a decision does not send the reader back to the first batch');
  ctx.state.currentSort = 'confidence_desc';
  ctx.renderGrid();
  assert.equal(built(elements.grid), 60);
  ctx.showMoreReviewCards();
  ctx.state.currentTab = 'pending';
  ctx.renderGrid();
  assert.equal(built(elements.grid), 60);
  assert.equal(elements.gridMoreStatus.textContent, 'Showing 60 of 149 cards. More appear as you scroll.');
});

test('the lightbox list covers every photo of the view, not only the cards built so far', () => {
  const {ctx, elements} = harness(150);
  ctx.state.predictions.push({...row(151), photo_id: 1001, card_id: 'second-subject'});
  ctx.renderGrid();
  assert.equal(built(elements.grid), 60);
  const photos = ctx.reviewGridPhotoList();
  assert.equal(photos.length, 150, 'two cards of one photo list it once');
  assert.deepEqual(JSON.parse(JSON.stringify(photos[0])), {id: 1001, filename: '0001.jpg'});
  assert.equal(photos[149].id, 1150);
});

test('the lightbox list carries the edit recipe and render key of every listed photo', () => {
  // Cards beyond the first batch never pass through renderPredictionCard(),
  // which is what seeds the lightbox's edit-recipe and render-key caches.
  // Preserving them on the navigation entry is what keeps the lightbox from
  // loading an unedited rendition on arrow-key navigation to an unbuilt card.
  const {ctx} = harness(150);
  ctx.state.predictions[0].edit_recipe = {rotation: 90};
  ctx.state.predictions[0].render_key = 'r-edited';
  ctx.state.predictions[149].edit_recipe = null;
  ctx.state.predictions[149].render_key = 'r-unedited';
  ctx.renderGrid();
  const photos = ctx.reviewGridPhotoList();
  assert.deepEqual(photos[0].edit_recipe, {rotation: 90});
  assert.equal(photos[0].render_key, 'r-edited');
  // An unbuilt card (index 149 is well past the first batch of 60) still
  // carries its render_key, so the lightbox will not fall back to a stale
  // cache entry.
  assert.equal(photos[149].edit_recipe, null);
  assert.equal(photos[149].render_key, 'r-unedited');
});

test('a reload resets batching even when every scope-key component is unchanged', () => {
  // The universal filter bar edits the request parameters but not any of the
  // scope-key components (model / tab / sort / collection). Without the
  // reload epoch in the view key, a replaced ``predictions`` array would
  // carry the old ``reviewGridRendered`` count — potentially rebuilding
  // thousands of cards eagerly for an unrelated result set.
  const {ctx, elements} = harness(300);
  ctx.renderGrid();
  ctx.showMoreReviewCards();
  ctx.showMoreReviewCards();
  assert.equal(built(elements.grid), 180, 'three batches built');
  ctx.state.loadPredictionsEpoch += 1;
  ctx.state.predictions = Array.from({length: 300}, (_, i) => row(500 + i));
  ctx.renderGrid();
  assert.equal(built(elements.grid), 60, 'a reload starts at one batch');
});

test('an accept between reloads does not reset batching', () => {
  const {ctx, elements} = harness(200);
  ctx.renderGrid();
  ctx.showMoreReviewCards();
  assert.equal(built(elements.grid), 120);
  // Accept and reject mutate ``predictions`` in place and call renderAll()
  // without bumping the epoch, so batching is preserved.
  ctx.state.predictions[0].status = 'accepted';
  ctx.renderGrid();
  assert.equal(built(elements.grid), 120, 'a local decision keeps the built cards');
});

test('an empty view clears the grid and the count line', () => {
  const {ctx, elements} = harness(150);
  ctx.renderGrid();
  ctx.state.currentTab = 'rejected';
  ctx.renderGrid();
  assert.equal(elements.grid.innerHTML, '');
  assert.equal(elements.gridMore.hidden, true);
  assert.equal(ctx.reviewGridPhotoList().length, 0);
});

test('the accept check finds a prediction by id after the list is replaced', () => {
  const {ctx} = harness(3);
  ctx.state.predictions[2].evidence = {subject: {decision: 'not_enough_evidence'}};
  assert.equal(ctx.reviewEvidenceBlocksAccept(3), true);
  assert.equal(ctx.reviewEvidenceBlocksAccept(99), false, 'an unknown id blocks nothing');
  ctx.state.predictions = [row(7), {...row(8), evidence: {subject: {decision: 'invalid_subject'}}}];
  assert.equal(ctx.reviewEvidenceBlocksAccept(3), false, 'the replaced list no longer holds it');
  assert.equal(ctx.reviewEvidenceBlocksAccept(8), true);
  assert.equal(ctx.reviewEvidenceBlocksAccept(7), false);
});

test('one render shares the filtered rows and each status view keeps its own card index', () => {
  const {ctx} = harness(4);
  // Rows 1 and 2 are one burst, so one card while both are pending.
  ctx.state.predictions[1].card_id = 'card-1';
  ctx.state.predictions[0].group_id = ctx.state.predictions[1].group_id = 'burst';
  ctx.state.predictions[3].status = 'accepted';
  ctx.state.currentTab = 'pending';
  ctx.openReviewVisibleRowsCache();
  const all = ctx.getVisibleItems(true, true);
  assert.equal(ctx.getVisibleItems(true, true), all, 'the second request reuses the rows');
  const pending = ctx.getVisibleItems(true);
  assert.equal(pending.length, 3);
  assert.equal(ctx.reviewCardCounts().pending, 2);
  assert.equal(ctx.reviewCardCounts().accepted, 1);
  assert.equal(ctx.getVisibleItems().length, 2);
  assert.equal(ctx.reviewCardMembers(ctx.state.predictions[0]).length, 2);
  ctx.closeReviewVisibleRowsCache();
  // Outside a render every request reads the rows again.
  ctx.state.predictions[1].status = 'accepted';
  assert.equal(ctx.getVisibleItems(true).length, 2);
  assert.equal(ctx.reviewCardCounts().pending, 2);
  assert.equal(ctx.reviewCardMembers(ctx.state.predictions[0]).length, 1);
});

test('empty Review distinguishes missing analysis, filters, and finished decisions', () => {
  const {ctx, elements} = harness(0);
  ctx.VireoFilter = {hasFilters: () => false, getVisual: () => null};
  ctx.renderGrid();
  assert.match(elements.empty.innerHTML, /href="\/import"/);
  assert.match(elements.empty.innerHTML, /href="\/pipeline\?dashboard_stage=classify"/);
  ctx.state.currentCollection = '123';
  ctx.renderGrid();
  assert.match(elements.empty.textContent, /another collection/);
  ctx.state.predictions = [{...row(1), status: 'accepted'}];
  ctx.state.currentTab = 'pending';
  ctx.renderGrid();
  assert.match(elements.empty.textContent, /No pending species predictions/);
});
