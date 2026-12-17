import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

// The Jobs page's generic rate line divides a step's count by the time the
// step has spent working. steps.js is an ES module; its imports are stubbed
// as context globals and format.js's formatElapsed is the real one.
function stepRateLine(job, step) {
  const context = vm.createContext({
    jobsElement() {}, LEAF_MAX: 10, state: {}, escapeHtml: s => s,
  });
  for (const name of ['format', 'steps']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/jobs/${name}.js`, 'utf8')), context);
  }
  return vm.runInContext('stepRateLine', context)(job, step);
}

const secondsAgo = s => new Date(Date.now() - s * 1000).toISOString();

test('a step without pauses divides its count by its wall-clock time', () => {
  assert.equal(
    stepRateLine({status: 'running'},
      {started_at: secondsAgo(600), progress: {current: 100, total: 200}}),
    '~10/min &middot; ETA 10m 0s');
});

test('time the job spent paused during the step is left out of its rate', () => {
  // 100 files in 10 minutes of work, after a one-hour pause.
  assert.equal(
    stepRateLine({status: 'running', paused_seconds: 3700},
      {started_at: secondsAgo(4200), progress: {current: 100, total: 200},
        paused_seconds_at_start: 100}),
    '~10/min &middot; ETA 10m 0s');
});

test('a paused job shows Paused instead of a rate that keeps falling', () => {
  for (const status of ['paused', 'pausing']) {
    assert.equal(
      stepRateLine({status},
        {started_at: secondsAgo(600), progress: {current: 100, total: 200}}),
      'Paused');
  }
});

test('a scan never divides indexed files by time spent extracting metadata', () => {
  const job = {type: 'scan', status: 'running', progress: {rate: 0}};
  const step = {started_at: secondsAgo(3600), progress: {current: 10, total: 200}};
  assert.equal(stepRateLine(job, step), '');
  job.progress.rate = 2.5;
  assert.equal(stepRateLine(job, step), '~150/min');
  job.status = 'paused';
  assert.equal(stepRateLine(job, step), 'Paused');
});
