import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness() {
  const requests = [];
  const timers = new Map();
  const elements = Object.fromEntries(['jobsPollWarning', 'jobsPollMessage', 'retryJobsPolling', 'keepingAwakeNote']
    .map(id => [id, {hidden: true, textContent: '', style: {}}]));
  const renders = [];
  const context = vm.createContext({
    AbortController,
    document: {getElementById: id => elements[id]},
    setTimeout: callback => { const id = Symbol(); timers.set(id, callback); return id; },
    clearTimeout: id => timers.delete(id),
    // Deliberately allow retired requests to finish: ownership cannot depend
    // on abort being honored by every transport/body decoder.
    fetch: (url, options) => new Promise((resolve, reject) => requests.push({url, options, resolve, reject})),
    updateList() {}, updateRunningBadge() {}, populateTypeFilter() {},
    includeRoutineHistory: () => false,
    selectedOriginFilter: () => '',
    renderDetail: job => renders.push(['active', job.id]),
    renderHistoryDetail: job => renders.push(['history', job.id]),
    renderActiveOverview: () => renders.push(['active-overview']),
    renderQueueOverview: () => renders.push(['queue-overview']),
    renderHistoryOverview: () => renders.push(['history-overview']),
    canRetryImportDirectToNas: () => false,
  });
  // The page files are ES modules; their imports are the context's names
  // above, and state.js's `state` is the page state the tests read and set.
  for (const name of ['state', 'format', 'polling']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/jobs/${name}.js`, 'utf8')), context);
  }
  const state = vm.runInContext('state', context);
  function respond(index, data, ok = true) {
    requests[index].resolve({ok, json: async () => data});
  }
  return {context, state, requests, timers, elements, renders, respond};
}

const row = (id, extra = {}) => ({id, type: 'scan', status: 'running', ...extra});
const payload = rows => ({active: rows, active_workspace_id: 0, workspace_names: {}, keeping_awake: false});

test('queue shares the active poll and isolates unreadable external plans', async () => {
  const h = harness();
  h.state.currentView = 'queue';
  const plan = {type: 'publish-site', title: 'Export', source: 'Workflow', after: 'After processing'};
  const first = h.context.fetchJobs();
  h.respond(0, {...payload([]), planned: [plan]});
  await first;
  assert.equal(h.state.plannedJobs[0], plan);
  assert.deepEqual(h.renders.at(-1), ['queue-overview']);
  const broken = h.context.fetchJobs();
  h.respond(1, {...payload([row('live')]), planned: [null]});
  await broken;
  assert.equal(h.state.plansUnavailable, true);
  assert.equal(h.state.plannedJobs.length, 0);
  assert.equal(h.state.activeJobs[0].id, 'live');
  assert.equal(h.state.jobsPollState.active.error, false);
  const clean = h.context.fetchJobs();
  h.respond(2, payload([]));
  await clean;
  assert.equal(h.state.plansUnavailable, false);
});

for (const lane of ['active', 'history']) {
  const method = lane === 'active' ? 'fetchJobs' : 'fetchHistory';
  const pack = rows => lane === 'active' ? payload(rows) : rows;
  const key = lane === 'active' ? 'activeJobs' : 'historyJobs';

  test(`${lane}: latest refresh owns data, metadata, errors and pending state`, async () => {
    const h = harness();
    const old = h.context[method]();
    const current = h.context[method]();
    assert.equal(h.requests[0].options.signal.aborted, true);
    h.respond(1, pack([row('new')]));
    await current;
    h.respond(0, pack([row('old')]));
    await old;
    assert.equal(h.state[key][0].id, 'new');
    assert.equal(h.state.jobsPollState[lane].error, false);
    assert.equal(h.elements.jobsPollWarning.hidden, true);
    if (lane === 'active') assert.equal(h.state.activeWsId, 0);

    const stale = h.context[method]();
    const pending = h.context[method]();
    h.requests[2].reject(new Error('old offline response'));
    await stale;
    assert.equal(h.state.jobsPollState[lane].pending, true);
    assert.equal(h.elements.jobsPollWarning.hidden, true);
    h.respond(3, pack([row('latest')]));
    await pending;
    assert.equal(h.state[key][0].id, 'latest');
    assert.equal(h.timers.size, 0);
  });

  for (const failure of ['network', 'http', 'json', 'shape', 'row']) {
    test(`${lane}: ${failure} failure preserves the last list and recovers`, async () => {
      const h = harness();
      const first = h.context[method]();
      h.respond(0, pack([row('kept')]));
      await first;
      const failed = h.context[method]();
      if (failure === 'network') h.requests[1].reject(new Error('offline'));
      if (failure === 'http') h.respond(1, pack([]), false);
      if (failure === 'json') h.requests[1].resolve({ok: true, json: async () => { throw new Error('bad JSON'); }});
      if (failure === 'shape') h.respond(1, {});
      if (failure === 'row') h.respond(1, pack([null]));
      assert.equal(await failed, false);
      assert.equal(h.state[key][0].id, 'kept');
      assert.equal(h.elements.jobsPollWarning.hidden, false);
      assert.match(h.elements.jobsPollMessage.textContent, /Showing the last successful list/);
      h.context.retryJobsPolling();
      h.context.retryJobsPolling();
      assert.equal(h.requests.length, 3);
      assert.equal(h.elements.retryJobsPolling.disabled, true);
      h.respond(2, pack([]));
      // retryJobsPolling is a click handler; drain its fetch/body/finally work.
      await new Promise(resolve => setImmediate(resolve));
      assert.equal(h.state[key].length, 0);
      assert.equal(h.elements.jobsPollWarning.hidden, true);
      assert.equal(h.timers.size, 0);
    });
  }

  test(`${lane}: scheduled polls wait for a slow request; timeout permits recovery`, async () => {
    const h = harness();
    const pending = h.context[method]();
    const skipped = lane === 'active' ? h.context.fetchJobs(true) : h.context.fetchHistory(false, true);
    assert.equal(await skipped, false);
    assert.equal(h.requests.length, 1);
    h.requests[0].options.signal.addEventListener('abort', () => h.requests[0].reject(new Error('timeout')));
    [...h.timers.values()][0]();
    await pending;
    assert.equal(h.state.jobsPollState[lane].pending, false);
    assert.match(h.elements.jobsPollMessage.textContent, /could not be loaded/);
    const retry = h.context[method]();
    h.respond(1, pack([]));
    await retry;
    assert.equal(h.elements.jobsPollWarning.hidden, true);
  });
}

test('successful active polls cannot hide a history error (and vice versa)', async () => {
  const h = harness();
  const active = h.context.fetchJobs();
  const history = h.context.fetchHistory();
  h.requests[0].reject(new Error('offline'));
  h.requests[1].reject(new Error('offline'));
  await Promise.all([active, history]);
  assert.match(h.elements.jobsPollMessage.textContent, /Active jobs could not be loaded/);
  assert.match(h.elements.jobsPollMessage.textContent, /Job history could not be loaded/);
  const retry = h.context.fetchJobs();
  h.respond(2, payload([]));
  await retry;
  assert.equal(h.elements.jobsPollWarning.hidden, false);
  assert.doesNotMatch(h.elements.jobsPollMessage.textContent, /Active jobs/);
  assert.match(h.elements.jobsPollMessage.textContent, /Job history/);
});

test('a superseded success cannot erase the latest failure', async () => {
  const h = harness();
  const old = h.context.fetchJobs();
  const latest = h.context.fetchJobs();
  h.requests[1].reject(new Error('offline'));
  await latest;
  h.respond(0, payload([row('stale')]));
  await old;
  assert.equal(h.state.activeJobs.length, 0);
  assert.equal(h.elements.jobsPollWarning.hidden, false);
});

for (const action of ['retry', 'changed-selection', 'active-again', 'missing']) {
  test(`history handoff survives replacement/failure without stealing selection: ${action}`, async () => {
    const h = harness();
    h.state.selectedJobId = 'finished';
    h.state.selectedSource = 'active';
    h.state.currentView = 'finished';
    const old = h.context.fetchHistory(true);
    const failed = h.context.fetchHistory();
    h.requests[1].reject(new Error('offline'));
    await failed;
    h.respond(0, []);
    await old;
    const retry = h.context.fetchHistory();
    if (action === 'changed-selection') h.state.selectedJobId = 'other';
    if (action === 'active-again') h.state.activeJobs = [row('finished')];
    h.respond(2, action === 'missing' ? [] : [row('finished', {status: 'completed', tree: '[]', result: '{"ok":true}'})]);
    await retry;
    if (action === 'retry') {
      assert.equal(h.state.selectedSource, 'history');
      assert.equal(h.state.historyJobs[0].result.ok, true);
      assert.deepEqual(h.renders, [['history', 'finished']]);
    } else if (action === 'missing') {
      assert.equal(h.state.selectedJobId, null);
      assert.deepEqual(h.renders, [['active-overview']]);
    } else {
      assert.equal(h.state.selectedSource, 'active');
      assert.equal(h.renders.length, 0);
    }
  });
}

test('a disappearing active job gets a fresh history snapshot without repeated cancellation', async () => {
  const h = harness();
  h.state.selectedJobId = 'finished';
  h.state.selectedSource = 'active';
  const staleHistory = h.context.fetchHistory();
  const active = h.context.fetchJobs();
  h.respond(1, payload([]));
  await active;
  assert.equal(h.requests.length, 3);
  assert.equal(h.requests[0].options.signal.aborted, true);
  const nextActive = h.context.fetchJobs();
  h.respond(3, payload([]));
  await nextActive;
  assert.equal(h.requests.length, 4);
  assert.equal(h.requests[2].options.signal.aborted, false);
  h.respond(0, []);
  await staleHistory;
  assert.equal(h.state.selectedJobId, 'finished');
  h.respond(2, [row('finished', {status: 'completed'})]);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(h.state.selectedSource, 'history');
  assert.deepEqual(h.renders, [['history', 'finished']]);
});

test('timeout during body decoding cannot apply a late success', async () => {
  const h = harness();
  const pending = h.context.fetchJobs();
  let finishBody;
  h.requests[0].resolve({ok: true, json: () => new Promise(resolve => { finishBody = resolve; })});
  await new Promise(resolve => setImmediate(resolve));
  [...h.timers.values()][0]();
  finishBody(payload([row('late')]));
  await pending;
  assert.equal(h.state.activeJobs.length, 0);
  assert.equal(h.state.jobsPollState.active.error, true);
});

test('an unreadable history says so in the server\'s words, not "no jobs"', async () => {
  const h = harness();
  const reason = 'Vireo could not read the job history from its catalog (database is locked).';
  const failed = h.context.fetchHistory();
  h.respond(0, {error: reason, code: 'job_history_unavailable'}, false);
  assert.equal(await failed, false);
  assert.equal(h.state.jobsPollState.history.loaded, false);
  assert.equal(h.state.jobsPollState.history.errorDetail, reason);
  assert.equal(h.elements.jobsPollMessage.textContent,
    'Job history could not be loaded. ' + reason + ' Retrying automatically.');
  const recovered = h.context.fetchHistory();
  h.respond(1, []);
  await recovered;
  assert.equal(h.state.jobsPollState.history.errorDetail, '');
  assert.equal(h.elements.jobsPollWarning.hidden, true);
});

test('history hints coalesce changes during a fetch and ignore unreadable history', async () => {
  const h = harness();
  async function poll(extra) {
    const request = h.context.fetchJobs();
    h.respond(h.requests.length - 1, {...payload([]), ...extra});
    await request;
  }
  const history = [row('scan', {repeat_count: 2})];
  await poll({history});
  await poll({history: [], history_error: 'locked'});
  assert.equal(h.requests.length, 2);
  assert.match(h.elements.jobsPollMessage.textContent, /locked/);
  await poll({history});
  assert.match(h.requests[3].url, /history/);
  h.respond(3, []);
  await new Promise(resolve => setImmediate(resolve));
  await poll({history});
  assert.equal(h.requests.length, 5);
  await poll({history: [row('scan', {repeat_count: 3})]});
  assert.match(h.requests[6].url, /history/);
  await poll({history: [row('other')]});
  assert.equal(h.requests.length, 8);
  h.respond(6, []);
  await new Promise(resolve => setImmediate(resolve));
  assert.match(h.requests[8].url, /history/);
  h.respond(8, []);
});

test('workspace switch discards old history and ignores its late response', async () => {
  const h = harness();
  h.state.activeWsId = 1;
  h.state.historyJobs = [row('old')];
  const late = h.context.fetchHistory();
  const active = h.context.fetchJobs();
  h.respond(1, {...payload([]), active_workspace_id: 2});
  await active;
  h.respond(0, [row('obsolete')]);
  await late;
  assert.equal(h.state.historyJobs.length, 0);
  assert.match(h.requests[2].url, /history/);
  h.respond(2, []);
});

test('Jobs startup leaves hidden tabs idle and slows polling after live jobs finish', () => {
  const polls = [];
  const calls = [];
  let now = 0;
  let onVisibility;
  const document = {hidden: true, addEventListener(name, fn) {
    if (name === 'keydown') return;
    assert.equal(name, 'visibilitychange');
    onVisibility = fn;
  }};
  const state = {activeJobs: []};
  const window = {location: {search: ''}, Vireo: {pollWhileVisible(fn, interval) { polls.push({fn, interval}); }}};
  const context = vm.createContext({
    state, document, window, Date: {now: () => now}, URLSearchParams, applyJobSearch() {},
    HTMLElement: class {}, HTMLButtonElement: class {}, HTMLSelectElement: class {}, HTMLInputElement: class {},
    registerPageHooks() {}, jobsElement: () => ({addEventListener() {}}), bindJobListClicks() {}, bindSourceCleanupConfirm() {},
    bindDetailPaneActions() {}, bindRunNext() {}, bindFollowUps() {}, bindPartsRecovery() {}, bindRecovery() {}, bindTroubleshooting() {}, retryJobsPolling() {}, applyFilters() {}, applyOriginFilter() {},
    fetchJobs: () => calls.push('active'), fetchHistory: () => calls.push('history'),
    resolvePendingLinkedJob() {}, isLiveStatus: status => status === 'running',
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/jobs/boot.js', 'utf8')), context);
  assert.deepEqual(calls, []);
  document.hidden = false;
  onVisibility();
  assert.deepEqual(calls, ['active', 'history']);
  assert.deepEqual(polls.map(p => p.interval), [2000, 120000]);
  now = 2000;
  polls[0].fn();
  assert.equal(calls.length, 2);
  now = 10000;
  polls[0].fn();
  state.activeJobs = [row('a')];
  now += 2000;
  polls[0].fn();
  assert.deepEqual(calls, ['active', 'history', 'active', 'active']);
});

test('a selected job is redrawn with the full result when history follows completion', async () => {
  const h = harness();
  const finished = row('prepared', {status: 'completed', type: 'prepare-inat'});
  Object.assign(h.state, {currentView: finished.id, selectedJobId: finished.id, selectedSource: 'active'});
  const active = h.context.fetchJobs();
  h.respond(0, payload([finished]));
  assert.equal(await active, true);
  const history = h.context.fetchHistory();
  h.respond(1, [{...finished, result: {photo_id: 17}}]);
  assert.equal(await history, true);
  assert.deepEqual(h.renders, [['active', finished.id], ['active', finished.id]]);
  assert.equal(h.state.historyJobs[0].result.photo_id, 17);
});

test('a selected observation in history is refreshed when the retained jobs arrive last', async () => {
  const h = harness();
  const finished = row('prepared', {status: 'completed', type: 'prepare-inat'});
  const history = h.context.fetchHistory();
  h.respond(0, [{...finished, result: {photo_id: 17}}]);
  assert.equal(await history, true);
  Object.assign(h.state, {currentView: finished.id, selectedJobId: finished.id, selectedSource: 'history'});
  const active = h.context.fetchJobs();
  h.respond(1, payload([finished]));
  assert.equal(await active, true);
  assert.deepEqual(h.renders, [['history', finished.id]]);
  const unchanged = h.context.fetchJobs();
  h.respond(2, payload([finished]));
  assert.equal(await unchanged, true);
  assert.equal(h.renders.length, 1);
  const expired = h.context.fetchJobs();
  h.respond(3, payload([]));
  assert.equal(await expired, true);
  assert.deepEqual(h.renders, [['history', finished.id], ['history', finished.id]]);
});

test('the completion stream replaces live progress with the final outcome before the next poll', () => {
  const h = harness();
  h.context.EventSource = class {
    addEventListener(event, listener) { this[event] = listener; }
    close() {}
  };
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/jobs/selection.js', 'utf8')), h.context);
  h.state.activeJobs = [row('one')];
  h.context.selectJob('one', 'active');
  const done = {status: 'completed', summary: '4 of 5 photos indexed', result_details: ['1 file unreadable'],
    coverage_incomplete: true, steps: [{id: 'scan', status: 'completed'}]};
  h.state.sseSource.complete({data: JSON.stringify(done)});
  assert.deepEqual(JSON.parse(JSON.stringify(h.state.activeJobs[0])), row('one', done));
  assert.deepEqual(h.renders, [['active', 'one'], ['active', 'one']]);
  assert.equal(h.state.sseSource, null);
});

test('restarting twice submits once and leaves a newer selection alone', async () => {
  const h = harness();
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/jobs/recovery.js', 'utf8')), h.context);
  const selections = [];
  h.context.selectJob = id => selections.push(id);
  h.context.showToast = () => {};
  h.context.fetchJobs = h.context.fetchHistory = async () => true;
  h.state.currentView = 'old';
  const button = {};
  const pending = h.context.restartJob(button, 'old');
  await h.context.restartJob({}, 'old');
  assert.equal(button.disabled, true);
  assert.equal(h.requests.length, 1);
  assert.equal(h.requests[0].url, '/api/jobs/old/restart');
  h.state.currentView = 'other';
  h.respond(0, {job_id: 'child'});
  await pending;
  assert.equal(button.disabled, false);
  assert.equal(h.state.restarting.size, 0);
  assert.deepEqual(selections, []);
});

test('bulk resume posts only eligible jobs in the filtered list', async () => {
  const h = harness();
  for (const name of ['list', 'recovery']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/jobs/${name}.js`, 'utf8')), h.context);
  }
  h.context.filteredActiveJobs = () => [
    row('shown', {status: 'paused', pausable: true}),
    row('protected', {status: 'paused', pausable: true, progress: {pause_reason: 'Disk full'}}),
  ];
  h.context.showToast = h.context.updateList = () => {};
  h.context.fetchJobs = async () => true;
  const pending = h.context.controlVisible('resume');
  assert.equal(h.requests[0].url, '/api/jobs/control');
  assert.deepEqual(JSON.parse(h.requests[0].options.body), {action: 'resume', job_ids: ['shown']});
  h.respond(0, {changed: ['shown']});
  await pending;
  assert.equal(h.state.controlling, false);
});
