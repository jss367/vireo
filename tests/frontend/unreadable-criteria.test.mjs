// Saved conditions that cannot be read must stop a bulk action. Read as "no
// conditions", they would match every photo.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

/** @param {string[]} files @param {Record<string, unknown>} globals */
function load(files, globals) {
  const context = vm.createContext({...globals});
  for (const file of files) {
    vm.runInContext(moduleAsScript(readFileSync('vireo/static/' + file, 'utf8')), context);
  }
  return context;
}

function movePage(criteria) {
  const requests = [];
  const toasts = [];
  const page = load(['move/criteria.js', 'move/rules.js'], {
    state: {rulesList: [{id: 3, name: 'Archive hawks', destination: '/archive', criteria}]},
    safeFetch: async (url, init) => { requests.push([url, init.body]); return {photo_ids: []}; },
    showToast: (message, kind) => toasts.push([message, kind]),
  });
  return {page, requests, toasts};
}

test('a move rule whose criteria cannot be read does not run', async () => {
  for (const criteria of ['{"rating_min":', 'null', '[]']) {
    const {page, requests, toasts} = movePage(criteria);
    await page.runRule(3);
    assert.deepEqual(requests, [], criteria);
    assert.equal(toasts.length, 1);
    assert.match(toasts[0][0], /"Archive hawks" could not be read, so the rule was not run/);
  }
});

test('a move rule runs with the criteria it has', async () => {
  for (const [criteria, sent] of [['{"rating_min":4}', {rating_min: 4}], [undefined, {}]]) {
    const {page, requests} = movePage(criteria);
    await page.runRule(3);
    assert.deepEqual(requests, [['/api/move-rules/preview', JSON.stringify({criteria: sent})]]);
  }
});

async function missesScope(collection) {
  const loaded = [];
  const state = {legacyScopeError: null};
  const page = load(['misses/scope.js'], {
    URL,
    window: {location: {href: 'http://x/misses?collection_id=7', search: '?collection_id=7'}},
    setMissTuningDisabled: () => {},
    document: {getElementById: () => null, querySelectorAll: () => []},
    fetch: async () => ({ok: true, json: async () => [{id: 7, name: 'Terns', ...collection}]}),
    showToast: () => {},
    state,
    VireoFilter: {loadExpression: (root, visual) => loaded.push({root, visual})},
  });
  await page.applyLegacyMissScopes();
  return {state, loaded};
}

test('a Misses link to a collection whose rules cannot be read shows no misses', async () => {
  for (const collection of [{rules: '[{'}, {rules: '[]', visual_json: '{"prompt":'}]) {
    const {state} = await missesScope(collection);
    assert.match(String(state.legacyScopeError), /rules of collection "Terns" could not be read/);
  }
});

test('a Misses link to a collection uses its rules', async () => {
  const rule = {field: 'rating', op: '>=', value: 3};
  const {state, loaded} = await missesScope({rules: JSON.stringify([rule]), visual_json: '{"prompt":"tern"}'});
  assert.equal(state.legacyScopeError, null);
  assert.equal(JSON.stringify(loaded), JSON.stringify([{root: {mode: 'all', rules: [rule]}, visual: {prompt: 'tern'}}]));
});
