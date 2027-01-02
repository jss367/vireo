import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const source = readFileSync('vireo/static/navbar-update-resume.js', 'utf8')
  .replace(/^import .*;\n/m, '').replaceAll('export ', '');

/** Load the module against a fake server that gives `reports` in order. */
async function load(reports, claimed = true) {
  const calls = [];
  const toasts = [];
  const context = vm.createContext({
    console, toasts,
    setTimeout: done => done(),
    showToast: (text, type, options) => toasts.push({text, type, jobId: options.jobId}),
    safeFetch: async url => {
      calls.push(url);
      return url.endsWith('/acknowledge') ? {claimed} : reports.shift();
    },
  });
  vm.runInContext(source, context);
  await new Promise(resolve => { setImmediate(resolve); });
  return {calls, toasts};
}

const started = {id: 'a', name: 'Process run', resume: 'resume', outcome: 'started', job_id: 'a2'};

test('waits for the jobs to start, then names each outcome', async () => {
  const jobs = [
    started,
    {id: 'b', name: 'Duplicate scan', resume: 'restart', outcome: 'started', job_id: 'b2'},
    {id: 'c', name: 'Previews', resume: 'resume', outcome: 'failed', error: 'The original collection is unavailable.'},
    {id: 'd', name: 'Scan', resume: 'resume', outcome: 'finished'},
  ];
  const {toasts} = await load([{pending: true, jobs: []}, {pending: false, jobs}]);
  assert.deepEqual(toasts.map(toast => [toast.type, toast.jobId]), [['info', 'a2'], ['info', 'b2'], ['warning', 'c']]);
  assert.match(toasts[0].text, /resumed Process run/);
  assert.match(toasts[1].text, /started Duplicate scan over/);
  assert.match(toasts[2].text, /couldn't resume Previews.*collection is unavailable/);
});

test('says nothing when another window showed the report', async () => {
  const {toasts} = await load([{pending: false, jobs: [started]}], false);
  assert.equal(toasts.length, 0);
});

test('asks once when no restart is being reported', async () => {
  const {calls, toasts} = await load([{pending: false, jobs: []}]);
  assert.deepEqual(calls, ['/api/update-resume']);
  assert.equal(toasts.length, 0);
});
