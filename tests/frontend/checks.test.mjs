import assert from 'node:assert/strict';
import {globSync, readFileSync} from 'node:fs';
import {test} from 'node:test';
import {ESLint} from 'eslint';
import browserGlobals from 'globals';
import vm from 'node:vm';
import {parse, tokenizer} from 'acorn';
import {moduleAsScript} from './module-source.mjs';

const eslint = new ESLint();

async function lint(code, filePath) {
  return (await eslint.lintText(code, {filePath}))[0].messages;
}

// Every first-party script is checked for undefined names and unused
// variables: classic scripts by the base rules, modules by their own blocks.
// `a-new-shared-script.js` stands for a classic script added later.
for (const file of ['browse/panel-requests.js', 'browse/panel-loaders.js', 'vireo-panel-loader.js',
  'import-recovery.js', 'pipeline-messages.js', 'vireo-export-job.js',
  'vireo-visible-poll.js', 'vireo-thumbnail-queue.js', 'vireo-predictions.js',
  'vireo-filter.js', 'vireo-utils.js', 'vireo-work-locally.js', 'tauri-bridge.js',
  'sync-panel/state.js', 'sync-panel/status.js', 'a-new-shared-script.js']) {
  test(file + ': undefined names and unused variables are rejected', async () => {
    const messages = await lint(
      '(function() { const unused = 1; misspelledPanelAction(); })();',
      'vireo/static/' + file,
    );
    assert.deepEqual(messages.map(message => message.ruleId).sort(), ['no-undef', 'no-unused-vars']);
  });
}

/** @param {string} code @param {string} file */
async function ruleIds(code, file) {
  return (await lint(code, 'vireo/static/' + file)).map(message => message.ruleId);
}

test('a classic script reads only the globals declared for it', async () => {
  // run.js is given checkPendingSync (status.js) and safeFetch
  // (vireo-api.js), but not renderSyncPreview or a misspelling.
  assert.deepEqual(await ruleIds('checkPendingSync(); safeFetch("/api/sync/status");', 'sync-panel/run.js'), []);
  assert.deepEqual(await ruleIds('renderSyncPreview();', 'sync-panel/run.js'), ['no-undef']);
  assert.deepEqual(await ruleIds('checkPendingSynk();', 'sync-panel/run.js'), ['no-undef']);
  // A script with no declared globals gets none of another script's.
  assert.deepEqual(await ruleIds('safeFetch("/api/x"); showToast("x");', 'a-new-shared-script.js'),
    ['no-undef', 'no-undef']);
  assert.deepEqual(await ruleIds('switch (status) { case 1: break; case 1: break; }', 'sync-panel/status.js'),
    ['no-duplicate-case']);
});

test('a sync panel script assigns only the state it is declared to write', async () => {
  assert.deepEqual(await ruleIds('_syncStatusTimer = null;', 'sync-panel/status.js'), []);
  // run.js reads the running job; status.js is the script that replaces it.
  assert.deepEqual(await ruleIds('_syncActiveJob = null;', 'sync-panel/run.js'), ['no-global-assign']);
});

test('a classic script names the globals it defines for other code as exported', async () => {
  assert.deepEqual(await ruleIds('function onlyOtherFilesCallThis() {}', 'vireo-utils.js'), ['no-unused-vars']);
  assert.deepEqual(
    await ruleIds('/* exported onlyOtherFilesCallThis */ function onlyOtherFilesCallThis() {}', 'vireo-utils.js'), []);
  assert.deepEqual(await ruleIds('try { window.focus(); } catch (e) {}', 'vireo-utils.js'), []);
});

// A declared global the file no longer uses would let a misspelling of a
// neighbor's name pass, so a classic script's declarations are held to the
// names it uses.
test('every global declared for a classic script is one the script uses', async () => {
  const browser = new Set(Object.keys(browserGlobals.browser));
  const scripts = globSync('vireo/static/**/*.js', {exclude: name => name === 'vendor' || name.endsWith('.min.js')});
  let checked = 0;
  for (const file of scripts) {
    const {sourceType, globals} = (await eslint.calculateConfigForFile(file)).languageOptions;
    const declared = Object.keys(globals).filter(name => !browser.has(name));
    if (sourceType !== 'script' || !declared.length) continue;
    checked += 1;
    const used = new Set();
    for (const token of tokenizer(readFileSync(file, 'utf8'), {ecmaVersion: 'latest'})) {
      if (token.type.label === 'name') used.add(token.value);
    }
    assert.deepEqual(declared.filter(name => !used.has(name)), [], file + ' is declared globals it does not use');
  }
  assert.ok(checked > 20, 'the classic scripts with declared globals were found');
});

test('classic scripts recognize browser globals', async () => {
  assert.deepEqual(await lint(
    'window.addEventListener("click", function() {});',
    'vireo/static/vireo-panel-loader.js',
  ), []);
  const messages = await lint('acceptSelectionPrediction(0, true);', 'vireo/static/vireo-panel-loader.js');
  assert.deepEqual(messages.map(message => message.ruleId), ['no-undef']);
});

test('third-party scripts are excluded from application lint', async () => {
  assert.equal(await eslint.isPathIgnored('vireo/static/vendor/fuse.min.js'), true);
  assert.equal(await eslint.isPathIgnored('vireo/static/review/grid.js'), false);
});

// The shared navbar and lightbox are ES modules too: explicit imports, the
// classic shared scripts' globals declared, no window writes outside the
// classic bridge, and no inline handler markup.
for (const file of ['navbar-tabs.js', 'lightbox/navigation.js']) {
  test(`${file}: navbar modules reject undeclared names, window writes and inline handlers`, async () => {
    const messages = await lint(
      'import { a } from "./a.js"; export const b = a + Keymap.getScope(); misspelledHelper();'
        + ' window.x = 1; globalThis.y = 2; export const c = \'<div onclick="go()">\';'
        + ' document.body.setAttribute("onclick", "x");',
      `vireo/static/${file}`,
    );
    assert.deepEqual(messages.map(message => message.ruleId),
      ['no-undef', 'no-restricted-syntax', 'no-restricted-syntax', 'no-restricted-syntax', 'no-restricted-syntax']);
  });
}

test('navbar-globals.js is the one navbar module that may write window', async () => {
  const messages = await lint(
    'import { a } from "./a.js"; window.a = a; Object.assign(window, {a}); export const c = \'<b onclick="x">\';',
    'vireo/static/navbar-globals.js',
  );
  assert.deepEqual(messages.map(message => message.ruleId), ['no-restricted-syntax']);
});

// Module pages (frontend-module-pages.json): ES modules that share nothing
// through globals. Every listed page gets these rules from eslint.config.mjs.
const modulePages = JSON.parse(readFileSync(new URL('../../frontend-module-pages.json', import.meta.url), 'utf8'));

for (const [page, contract] of Object.entries(modulePages)) {
  const pageFile = `vireo/static/${page}/render.js`;
  const shim = `vireo/static/${page}/shared.js`;

  test(`${page}: module page files parse as modules and reject undeclared globals`, async () => {
    const messages = await lint('import { a } from "./a.js"; export const b = a; escapeHtml(b);', pageFile);
    assert.deepEqual(messages.map(message => message.ruleId), ['no-undef']);
  });

  test(`${page}: module page files may not assign globals`, async () => {
    const messages = await lint(
      'window.x = 1; window["y"] = 2; globalThis.z = 3; Object.assign(window, {});'
        + ' window.location.href = "/"; document.title = "t";',
      pageFile,
    );
    assert.deepEqual(messages.map(message => message.ruleId), Array(4).fill('no-restricted-syntax'));
  });

  test(`${page}: module page files may not use inline event handlers`, async () => {
    const messages = await lint(
      'export const a = \'<div onclick="go()">\'; export const b = `<b ondblclick="x">`;'
        + ' document.body.onclick = null; document.body.setAttribute("onclick", "x");'
        + ' export const c = "<button type=button>";',
      pageFile,
    );
    assert.deepEqual(messages.map(message => message.ruleId), Array(4).fill('no-restricted-syntax'));
  });

  test(`${page}: shared.js writes only the listed shared latches, never its page hooks`, async () => {
    const allowed = contract.sharedWrites.map(name => `window.${name} = null;`).join(' ');
    assert.deepEqual(await lint(allowed, shim), []);
    const hook = contract.pageHooks[0] || 'afterHistoryChange';
    const messages = await lint(
      `window.notAHook = 1; window["${hook}"] = 2; window.${hook} = 3;`
        + ' window.Vireo.registerPageHooks({});',
      shim,
    );
    assert.deepEqual(messages.map(message => message.ruleId), Array(3).fill('no-restricted-syntax'));
  });
}


for (const page of Object.keys(modulePages)) {
  for (const file of ['render.js', 'shared.js']) {
    test(`${page}/${file}: global mutation forms are rejected`, async () => {
      const messages = await lint(
        'window.x++; --globalThis.y; delete self.z; Reflect.set(window, "x", 1);'
          + ' Reflect.defineProperty(self, "y", {}); Reflect.deleteProperty(globalThis, "z");',
        `vireo/static/${page}/${file}`,
      );
      assert.deepEqual(messages.map(message => message.ruleId), Array(6).fill('no-restricted-syntax'));
    });
    test(`${page}/${file}: mixed-case inline handler forms are rejected`, async () => {
      const messages = await lint(
        'export const a = \'<div ONCLICK="go()">\'; export const b = `<b OnDblClick="x">`;'
          + ' document.body.OnClick = null; document.body["ONCLICK"] = null;'
          + ' document.body.setAttribute("OnClick", "x");',
        `vireo/static/${page}/${file}`,
      );
      assert.deepEqual(messages.map(message => message.ruleId), Array(5).fill('no-restricted-syntax'));
    });
  }
}

// Subject audit checks use controlled responses to exercise their concurrent callers.
function requestQueue() {
  const requests = [];
  return {requests, fetch: () => new Promise((resolve, reject) => requests.push({resolve, reject}))};
}

function subjectHarness() {
  const queue = requestQueue();
  const elements = {subjectBadge: {}, btnSubjects: {disabled: false}, subjectStatus: {style: {}},
    subjectContent: {replaceChildren() {}, append() {}}, btnRunAll: {}, auditActivity: {}};
  const phases = [];
  const context = vm.createContext({
    byId: id => elements[id], scan: queue.fetch,
    auditJob: async key => { phases.push(key); return queue.fetch(); },
    location:{hash:''}, registerReports() {}, showReport: (key,id) => phases.push([key,id]),
    loadSummary: async () => phases.push('summary'),
    showCheckError: (status, error) => { status.textContent = String(error); status.style.color = 'var(--danger)'; },
    document: {createElement: () => ({addEventListener() {}, append() {}})},
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/audit/subjects.js', 'utf8')), context);
  const summary = readFileSync('vireo/static/audit/summary.js', 'utf8');
  const tree = parse(summary, {ecmaVersion: 'latest', sourceType: 'module'});
  const runAll = tree.body.find(n => n.declaration?.id?.name === 'runAllChecks').declaration;
  for (const name of ['runDriftCheck', 'runOrphanCheck', 'runUntrackedCheck', 'runSidecarCheck',
    'runClockCheck', 'runGpsCheck', 'runHashVerify']) context[name] = async () => phases.push(name);
  vm.runInContext(summary.slice(runAll.start, runAll.end), context);
  return {context, elements, phases, requests: queue.requests};
}

const emptyReport = {findings: [], review: [], references: []};

test('Run All launches one server plan and opens a report without resubmitting checks', async () => {
  const h = subjectHarness();
  const all = h.context.runAllChecks();
  assert.deepEqual(h.phases,['all']);
  assert.equal(h.elements.btnRunAll.disabled,true);
  h.requests[0].resolve({id:'audit-1',result:{counts:{subjects:0}}});
  await all;
  assert.deepEqual(h.phases,['all',['subjects','audit-1'],'summary']);
  assert.equal(h.elements.btnRunAll.disabled,false);
});

test('overlapping subject checks share the request and a later click starts a fresh check', async () => {
  const h = subjectHarness();
  const manual = h.context.runSubjectCheck();
  const second = h.context.runSubjectCheck();
  assert.equal(h.requests.length,1);
  h.requests[0].resolve(emptyReport);
  await Promise.all([manual,second]);
  assert.equal(h.elements.btnSubjects.disabled,false);
  const next = h.context.runSubjectCheck();
  assert.equal(h.requests.length,2);
  h.requests[1].resolve(emptyReport);
  await next;
});

test('retry clears the earlier error color both during loading and after success', async () => {
  const h = subjectHarness();
  const first = h.context.runSubjectCheck();
  h.requests[0].reject(new Error('synthetic failure'));
  await first;
  assert.equal(h.elements.subjectStatus.style.color, 'var(--danger)');
  const retry = h.context.runSubjectCheck();
  assert.equal(h.elements.subjectStatus.style.color, '');
  h.requests[1].resolve(emptyReport);
  await retry;
  assert.equal(h.elements.subjectStatus.style.color, '');
});

function countsHarness() {
  const queue = requestQueue();
  class Details { open = false; addEventListener(_type, callback) { this.toggle = callback; } }
  const details = new Details();
  const result = {};
  // The module runs as a script: its import of safeFetch from shared.js is
  // dropped, so the name is the context global supplied here.
  const context = {safeFetch: queue.fetch, HTMLDetailsElement: Details,
    document: {getElementById: id => id === 'subjectCounts' ? details : result}};
  vm.runInNewContext(
    moduleAsScript(readFileSync('vireo/static/pipeline/subject-counts.js', 'utf8')) + '\nbindSubjectCounts();', context);
  return {requests: queue.requests, result, toggle(open) { details.open = open; return details.toggle({target: details}); }};
}

for (const lateFailure of [false, true]) {
  test(`an older counts ${lateFailure ? 'failure' : 'success'} cannot replace newer evidence`, async () => {
    const h = countsHarness();
    const old = h.toggle(true);
    await h.toggle(false);
    const latest = h.toggle(true);
    h.requests[1].resolve({unnamed: 7, stale_mask: 8, stale_score: 9});
    await latest;
    const text = h.result.textContent;
    if (lateFailure) h.requests[0].reject(new Error('old failure'));
    else h.requests[0].resolve({unnamed: 1, stale_mask: 2, stale_score: 3});
    await old;
    assert.equal(h.result.textContent, text);
    assert.match(text, /^7 unclassified/);
  });
}

test('subject counts show boxes to confirm when reported', async () => {
  const h = countsHarness();
  const request = h.toggle(true);
  h.requests[0].resolve({unverified_box: 3, unnamed: 7, stale_mask: 8, stale_score: 9});
  await request;
  assert.match(h.result.textContent, /^3 reviewer boxes to confirm · 7 unclassified/);
});

function operationHarness(fetch) {
  const events = {};
  const window = {
    fetch, location:new URL('http://vireo.local/audit?library_review=birds'),
    addEventListener(name, callback) { (events[name] ||= []).push(callback); },
  };
  const context = vm.createContext({window, URL, URLSearchParams, AbortController, Request, Headers,
    setTimeout:fn => queueMicrotask(fn), clearTimeout});
  vm.runInContext(readFileSync('vireo/static/vireo-api.js', 'utf8'), context);
  return {window, events, ...window.vireoOperations};
}

test('a transient polling error retries only the read and keeps the Library review', async () => {
  const calls = [];
  const h = operationHarness(async (url, init) => {
    calls.push([url, init.method || 'GET']);
    assert.equal(init.headers.get('X-Vireo-Review'), 'birds');
    if (calls.length === 1) {
      assert.equal(init.headers.get('Prefer'), 'respond-async');
      return Response.json({job_id:'assign-locations-1-1'}, {status:202});
    }
    if (calls.length === 2) throw new Error('connection reset');
    if (calls.length === 3) return Response.json({status:'completed',result:{response_status:200}});
    return Response.json({completed:3});
  });
  const result = await h.postOperation('/api/jobs/assign-locations', {photo_ids:[1,2,3]});
  assert.equal(result.completed,3);
  assert.deepEqual(calls, [
    ['/api/jobs/assign-locations','POST'], ['/api/jobs/assign-locations-1-1','GET'],
    ['/api/jobs/assign-locations-1-1','GET'], ['/api/jobs/assign-locations-1-1/reports/response','GET'],
  ]);
});

test('leaving stops the latest preview without cancelling any background job', async () => {
  const calls = [];
  let finish;
  const h = operationHarness((url, init) => {
    calls.push({url,init});
    return new Promise(resolve => { if (url === '/api/storage') finish = resolve; else resolve(Response.json({})); });
  });
  const options = h.previewRequest('storage');
  const first = options({});
  const latest = options({});
  assert.equal(first.signal.aborted, true);
  const read = h.window.fetch('/api/storage', latest);
  for (const listener of h.events.pagehide) listener({persisted:false});
  assert.equal(latest.signal.aborted, true);
  assert.equal(calls[1].url, '/api/search/cancel');
  assert.equal(calls[1].init.keepalive, true);
  assert.equal(calls[1].init.headers.get('X-Vireo-Search-Lane'), latest.headers.get('X-Vireo-Search-Lane'));
  assert.equal(calls[1].init.headers.get('X-Vireo-Search-Seq'), '3');
  finish(Response.json({}));
  await read;
});

test('reopening a scoped audit restores counts and reads only the requested report', async () => {
  const badge = {};
  const urls = [];
  const context = vm.createContext({
    URL, URLSearchParams, CSS:{escape:s => s},
    location:new URL('http://vireo.local/audit?library_review=birds&job=audit-1-1'),
    history:{replaceState() {}},
    document:{createElement:() => ({}),querySelector:selector => selector.includes('gps') ? badge : null},
    byId:() => ({replaceChildren() {}}),
    reportUrl:(id,key) => '/api/jobs/' + id + '/reports/' + key,
    safeFetch:async url => {urls.push(url); return [];},
    followOperation:async (id,update) => {
      const job = {id,type:'audit',status:'completed',config:{review:'birds'},
        result:{counts:{gps:2,drift:7},summary:'Finished'}};
      update(job);
      return job;
    },
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/audit/jobs.js','utf8')), context);
  const job = await context.auditJob('all','audit-1-1');
  context.registerReports(job);
  assert.equal(badge.textContent,'2');
  assert.deepEqual(urls,[]);
  await vm.runInContext("scan('gps', reports.get('gps'))",context);
  assert.deepEqual(urls,['/api/jobs/audit-1-1/reports/gps']);
  assert.equal(vm.runInContext("reports.has('gps') || !reports.has('drift')",context),false);
  context.location = new URL('http://vireo.local/audit?library_review=other&job=audit-1-1');
  await assert.rejects(context.auditJob('all','audit-1-1'), /correct set of photos/);
});
