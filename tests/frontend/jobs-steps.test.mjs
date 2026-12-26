import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness() {
  class Element {
    addEventListener(type, handler) { this[type] = handler; }
    querySelector() { return null; }
  }
  const pane = new Element();
  const context = vm.createContext({
    Element, HTMLElement: Element, document: {getElementById: () => pane},
    escapeHtml: String, escapeAttr: String,
    groupOperations: rows => rows.map(root => ({root, followUps: []})),
    filteredActiveJobs: () => state.activeJobs,
    filteredHistory: () => state.historyJobs,
    renderJobCard: job => context.renderRichStep(job.steps[0], job),
  });
  for (const name of ['state', 'format', 'steps', 'detail', 'actions']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/jobs/${name}.js`, 'utf8')), context);
  }
  const state = vm.runInContext('state', context);
  state.jobsPollState.active.loaded = state.jobsPollState.history.loaded = true;
  context.bindDetailPaneActions();
  function click(index = 0) {
    const header = pane.innerHTML.match(/<div class="tree-step-header"[^>]*>/g)[index];
    const target = new Element();
    target.closest = selector => selector === '[data-toggle-step]' ? target : null;
    target.getAttribute = name => header.match(new RegExp(name + '="([^"]*)"'))?.[1] ?? null;
    pane.click({target});
  }
  return {state, context, pane, click};
}

function job(id, step) {
  return {id, type: 'scan', status: 'running', steps: [{id: 'scan', label: 'Scan', status: 'running', ...step}]};
}

test('a failed step shows its error without offering an unsupported retry', () => {
  const {context, pane} = harness();
  context.renderDetail(job('one', {status: 'failed', error: 'Drive disconnected'}));
  assert.match(pane.innerHTML, /Drive disconnected/);
  assert.doesNotMatch(pane.innerHTML, /data-step-retry|>Retry</);
});

test('the first click expands a completed step and the next click closes it', () => {
  const {context, pane, state, click} = harness();
  const row = job('one', {status: 'completed', label_source: 'Regional list'});
  row.status = 'completed';
  state.selectedJobId = row.id;
  state.historyJobs = [row];
  context.renderHistoryDetail(row);
  assert.doesNotMatch(pane.innerHTML, /Regional list/);
  click();
  assert.match(pane.innerHTML, /Regional list/);
  click();
  assert.doesNotMatch(pane.innerHTML, /Regional list/);
});

test('overview toggles immediately redraw only the chosen step as collapsed', () => {
  const {context, pane, state, click} = harness();
  state.activeJobs = [job('one', {current_file: 'first.jpg'}), job('two', {current_file: 'second.jpg'})];
  context.renderActiveOverview();
  assert.equal(pane.innerHTML.match(/tree-leaf current/g).length, 2);
  click();
  assert.doesNotMatch(pane.innerHTML, /first.jpg/);
  assert.match(pane.innerHTML, /second.jpg/);
  context.renderActiveOverview();
  assert.doesNotMatch(pane.innerHTML, /first.jpg/);
  click();
  assert.match(pane.innerHTML, /first.jpg/);
});

test('recent files are isolated across jobs, source changes and expired rows', () => {
  const {context, state} = harness();
  const row = (id, file, source = 0) => ({...job(id, {current_file: file, source_index: source}), type: 'import-in-place'});
  context.renderJobCard(row('one', 'first.jpg'));
  assert.doesNotMatch(context.renderJobCard(row('two', 'second.jpg')), /first.jpg/);
  assert.match(context.renderJobCard(row('one', 'third.jpg')), /first.jpg/);
  assert.doesNotMatch(context.renderJobCard(row('one', 'fourth.jpg', 1)), /first.jpg|third.jpg/);
  state.activeJobs = [row('two', 'next.jpg')];
  context.pruneStepViews();
  assert.match(context.renderJobCard(state.activeJobs[0]), /second.jpg/);
  assert.doesNotMatch(context.renderJobCard(row('one', 'new.jpg', 1)), /fourth.jpg/);
});

test('classification distinguishes processed regions from projected work and legacy steps', () => {
  const {context, pane} = harness();
  const progress = {current: 32, total: 40, eta_kind: 'classification', eta_state: 'ready',
    eta_rate_per_min: 120, eta_seconds: 80};
  const row = job('one', {id: 'classify:model', started_at: new Date().toISOString(), progress});
  row.type = 'pipeline';
  context.renderDetail(row);
  assert.doesNotMatch(pane.innerHTML, /regions processed/);
  progress.inference_regions = 32;
  progress.estimated_remaining_regions = 160;
  context.renderDetail(row);
  assert.match(pane.innerHTML, /32 regions processed/);
  assert.match(pane.innerHTML, /~160 regions left/);
  assert.match(pane.innerHTML, /ETA 1m 20s/);
});

test('a completed step with a summary no longer repeats its progress bar', () => {
  const {context, pane, state} = harness();
  const step = {status: 'completed', progress: {current: 12, total: 12}};
  const finished = {...job('one', step), status: 'completed'};
  state.historyJobs = [{...job('one', {...step, summary: '12 photos indexed'}), status: 'completed'}];
  context.renderDetail(finished);
  assert.match(pane.innerHTML, /12 photos indexed/);
  assert.doesNotMatch(pane.innerHTML, /tree-step-bar|100%/);
  context.renderDetail(job('one', {progress: {current: 3, total: 12}}));
  assert.match(pane.innerHTML, /tree-step-bar/);
});
