import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function picker() {
  const boxes = [
    {value: 'inat', defaultChecked: true, checked: true},
    {value: 'bio', defaultChecked: false, checked: false},
  ];
  const inputs = {modelPicker: {
    dataset: {loaded: '1'},
    querySelectorAll: selector => selector === '.model-checkbox' ? boxes : [],
  }};
  const requests = [];
  const ctx = vm.createContext({
    document: {
      getElementById: id => inputs[id] || (id.startsWith('enable') ? {checked: true} : null),
      querySelectorAll: () => boxes.filter(box => box.checked),
    },
    async fetch(_url, options) {
      const fields = JSON.parse(options.body);
      requests.push(fields);
      return {ok: true, json: () => ({id: 1, name: 'Full', ...fields})};
    },
  });
  const script = file => moduleAsScript(readFileSync(`vireo/static/process-settings/${file}.js`, 'utf8'));
  // Each module owns its own connect() and module state. Give the shared
  // process editor its actual model picker as an imported namespace.
  ctx.models = vm.runInContext(`(() => {
    ${script('models')}
    return {applySavedModels, selectedModelIds, getSelectedLabelFiles};
  })()`, ctx);
  vm.runInContext(script('fields'), ctx);
  return {ctx, requests, boxes};
}

test('switching processes restores a pin, the pair, or the active classifier', () => {
  const {ctx} = picker();
  for (const [ids, selected] of [[['bio'], ['bio']], [['bio', 'inat'], ['inat', 'bio']], [null, ['inat']]]) {
    ctx.models.applySavedModels(ids);
    assert.deepEqual([...ctx.models.selectedModelIds()], selected);
  }
});

test('editing stages preserves automatic selection until the user changes classifiers', async () => {
  const {ctx, boxes, requests} = picker();
  ctx._selectedProcessId = 1;
  ctx._processesById['1'] = {id: 1, name: 'Full', auto_models: true, model_ids: ['bio', 'inat']};
  ctx.models.applySavedModels(['bio', 'inat']);
  await ctx.saveProcess();
  assert.equal(Object.hasOwn(requests[0], 'model_ids'), false);
  boxes[0].checked = false;
  await ctx.saveProcess();
  assert.deepEqual(requests[1].model_ids, ['bio']);
});
