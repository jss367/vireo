import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

const cards = vm.createContext({});
const url = new URL('../../vireo/static/highlights/cards.js', import.meta.url);
vm.runInContext(moduleAsScript(readFileSync(url, 'utf8')), cards);

test('compare a mask with a different species candidate in the same photo', () => {
  const html = cards.scoreRegionChip({id: 10, score_region: {status: 'different', measured: 23, candidate: 25}});
  assert.match(html, /Score from another region/);
  assert.ok(html.includes('/photos/10/crop?detection_id=23'));
  assert.ok(html.includes('/photos/10/crop?detection_id=25'));
});

test('unknown association never invents a link or implies a match', () => {
  assert.equal(cards.scoreRegionChip({id: 10}), '');
  const html = cards.scoreRegionChip({id: 10, score_region: {status: 'unknown'}});
  assert.match(html, /uncertain/);
  assert.doesNotMatch(html, /href/);
});
