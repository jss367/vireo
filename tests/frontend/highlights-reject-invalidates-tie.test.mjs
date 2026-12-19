import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

// rejects.js walks the rows through ordering.js's otherSections.
const source = ['ordering.js', 'rejects.js'].map(file => moduleAsScript(
  readFileSync(new URL('../../vireo/static/highlights/' + file, import.meta.url), 'utf8'),
)).join('\n');

function run(state) {
  const context = vm.createContext({state, document: {getElementById: () => ({value: 'all'})}});
  vm.runInContext(source, context);
  return context;
}

test('rejecting a tied contender clears the bucket\'s stale tie decision', () => {
  const state = {
    currentData: {
      buckets: [{
        species: 'Red-tailed Hawk',
        photos: [{id: 1}, {id: 2}],
        photo_count: 2,
        best_decision: {
          kind: 'tie',
          photo_id: 1,
          contender_ids: [1, 2],
          tied_photo_ids: [1, 2],
        },
      }],
      unidentified: null,
    },
  };
  const ctx = run(state);
  assert.equal(ctx.removeRejectedPhotoFromModel(2), true);
  assert.equal(state.currentData.buckets[0].best_decision, null);
  assert.deepEqual(state.currentData.buckets[0].photos, [{id: 1}]);
});

test('rejecting a photo that isn\'t a tied contender keeps the decision', () => {
  const state = {
    currentData: {
      buckets: [{
        species: 'Red-tailed Hawk',
        photos: [{id: 1}, {id: 7}, {id: 2}],
        photo_count: 3,
        best_decision: {
          kind: 'tie',
          photo_id: 1,
          contender_ids: [1, 2],
          tied_photo_ids: [1, 2],
        },
      }],
      unidentified: null,
    },
  };
  const ctx = run(state);
  assert.equal(ctx.removeRejectedPhotoFromModel(7), true);
  assert.equal(state.currentData.buckets[0].best_decision.kind, 'tie');
  assert.deepEqual(state.currentData.buckets[0].best_decision.tied_photo_ids, [1, 2]);
});

test('non-tie decisions aren\'t cleared by a prune, so unaffected rows keep their line', () => {
  const state = {
    currentData: {
      buckets: [{
        species: 'Red-tailed Hawk',
        photos: [{id: 1}, {id: 2}],
        photo_count: 2,
        best_decision: {
          kind: 'highlight',
          photo_id: 1,
          contender_ids: [1],
          tied_photo_ids: [],
        },
      }],
      unidentified: null,
    },
  };
  const ctx = run(state);
  assert.equal(ctx.removeRejectedPhotoFromModel(2), true);
  assert.equal(state.currentData.buckets[0].best_decision.kind, 'highlight');
});

test('rejecting a photo takes it out of an undecided row\'s header numbers', () => {
  const state = {
    currentData: {
      buckets: [],
      undecided: [
        // Two of four photos are loaded; the numbers describe all four.
        {key: '__pair__:Hawk|Owl', kind: 'pair', options: ['Hawk', 'Owl'], photo_count: 4, avg_confidence: 0.8,
          photos: [{id: 1, pair_confidences: [0.6, 0.3]}, {id: 2, pair_confidences: [0.5, 0.2]}]},
        {key: '__low_confidence__', kind: 'low_confidence', options: [], photo_count: 2, single_guess_count: 1,
          photos: [{id: 3, runner_up_species: null}, {id: 4, runner_up_species: 'Owl'}]},
      ],
      unidentified: null,
    },
  };
  const ctx = run(state);
  assert.equal(ctx.removeRejectedPhotoFromModel(1), true);
  const pair = state.currentData.undecided[0];
  assert.equal(pair.photo_count, 3);
  assert.ok(Math.abs(pair.avg_confidence - (0.8 * 4 - 0.9) / 3) < 1e-12);
  assert.equal(ctx.removeRejectedPhotoFromModel(3), true);
  assert.equal(state.currentData.undecided[1].single_guess_count, 0);
  assert.equal(ctx.removeRejectedPhotoFromModel(4), true);
  assert.deepEqual(state.currentData.undecided.map(row => row.key), ['__pair__:Hawk|Owl']);
});
