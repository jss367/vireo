import assert from 'node:assert/strict';
import {globSync, readFileSync} from 'node:fs';
import {test} from 'node:test';
import {ESLint} from 'eslint';
import browserGlobals from 'globals';
import vm from 'node:vm';
import {tokenizer} from 'acorn';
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

// Controlled responses exercise ordering across long-running checks.
function requestQueue() {
  const requests = [];
  return {requests, fetch: () => new Promise((resolve, reject) => requests.push({resolve, reject}))};
}

function auditHarness(query = '') {
  const queue = requestQueue();
  const elements = {};
  const byId = id => elements[id] ??= {style:{}};
  const requests = [];
  const context = vm.createContext({
    byId, URLSearchParams, location:{search:query, hash:''}, CHECK_LABELS:{},
    document: {querySelectorAll: () => [], querySelector: () => null},
    bindTabs() {}, switchTab() {}, loadSummary() {}, estimateSuffix: () => '',
    safeFetch(url, init) { requests.push({url, init}); return queue.fetch(); },
    showCheckError: (line, error) => { line.textContent = String(error); line.style.color = 'red'; },
    errorMessage: e => e.message, setTimeout: callback => setImmediate(callback),
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/audit/jobs.js', 'utf8')), context);
  const reports = [];
  const render = data => reports.push(data);
  return {context, elements, requests, responses:queue.requests, reports, render};
}

const tick = () => new Promise(resolve => setImmediate(resolve));

test('one job owns photo checks, stays busy through the last check and loads the selected report', async () => {
  const h = auditHarness('?library_review=birds');
  const init = h.context.bindAudit({drift:h.render, subjects:h.render});
  h.responses[0].resolve({review:'birds', reports:{}, name:'Birds'});
  await init;
  assert.equal(h.elements.folderChecks.hidden, true);
  const run = h.context.startAudit('photos');
  await h.context.startAudit('subjects');
  assert.equal(h.requests.length, 2);
  assert.equal(h.requests[1].url, '/api/jobs/audit');
  assert.deepEqual(JSON.parse(h.requests[1].init.body), {check:'photos', review:'birds'});
  h.responses[1].resolve({job_id:'audit-1'});
  await tick();
  assert.equal(h.requests[2].url, '/api/jobs/audit-1');
  h.responses[2].resolve({type:'audit', config:{review:'birds'}, status:'completed', result:{summary:'done'}});
  await tick();
  h.responses[3].resolve({review:'birds', reports:{
    drift:{job_id:'audit-1',problem_count:0}, subjects:{job_id:'audit-1',problem_count:1},
  }});
  await tick();
  assert.equal(h.requests[4].url, '/api/audit/reports/audit-1/drift');
  h.responses[4].resolve({rows:[]});
  await run;
  assert.equal(h.elements.auditStatus.textContent, 'done');
  assert.equal(h.elements.auditJob.href, '/jobs?job=audit-1');
  assert.deepEqual(h.reports, [{rows:[]}]);
  const show = h.context.select('subjects');
  assert.equal(h.requests[5].url, '/api/audit/reports/audit-1/subjects');
  h.responses[5].resolve({findings:[1]});
  await show;
  assert.deepEqual(h.reports[1], {findings:[1]});
});

test('verification opens its report even when it also updates missing originals', async () => {
  const h = auditHarness();
  const init = h.context.bindAudit({drift:h.render, integrity:h.render});
  h.responses[0].resolve({review:null, reports:{}});
  await init;
  const run = h.context.startAudit('integrity');
  assert.deepEqual(JSON.parse(h.requests[1].init.body), {check:'integrity', review:null});
  h.responses[1].resolve({job_id:'verify'});
  await tick();
  h.responses[2].resolve({type:'audit', config:{}, status:'completed', result:{summary:'done'}});
  await tick();
  h.responses[3].resolve({review:null, reports:{
    orphans:{job_id:'verify', problem_count:0}, integrity:{job_id:'verify', problem_count:1},
  }});
  await tick();
  assert.equal(h.requests[4].url, '/api/audit/reports/verify/integrity');
  h.responses[4].resolve({modified:1});
  await run;
  assert.deepEqual(h.reports, [{modified:1}]);
});

test('audit actions show independent timing, scope and completion dates', () => {
  const elements = {};
  const context = vm.createContext({
    byId: id => elements[id] ??= {}, estimatedDuration: n => n + 's', formatBytes: n => n + ' B',
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/audit/summary.js', 'utf8')), context);
  const summary = {actions:{photos:{}, integrity:{}}, integrity:{total:2, file_bytes:1000}};
  context.renderActions(summary);
  assert.equal(elements.photosTime.textContent, 'Typically minutes');
  assert.equal(elements.integrityTime.textContent, 'May take hours');
  assert.equal(elements.originalSize.textContent, '2 originals (1000 B)');
  summary.actions.photos = {seconds:15, ran_at:'2026-01-02T12:00:00'};
  summary.actions.integrity = {seconds:7200};
  context.renderActions(summary);
  assert.match(elements.photosTime.textContent, /15s/);
  assert.match(elements.integrityTime.textContent, /7200s/);
  assert.match(elements.photosLast.textContent, /Last completed/);
  assert.match(elements.integrityLast.textContent, /No completed run/);
});

test('a reopened page joins a live audit, shows its progress and can retry after failure', async () => {
  const h = auditHarness();
  const init = h.context.bindAudit({drift:h.render});
  h.responses[0].resolve({review:null, active:'live', reports:{}});
  await tick();
  assert.equal(h.requests[1].url, '/api/jobs/live');
  h.responses[1].resolve({type:'audit', config:{}, status:'running', steps:[],
    progress:{current:3, total:10, phase:'Comparing keywords', current_file:'bird.jpg'}});
  await tick();
  assert.match(h.elements.auditStatus.textContent, /3 of 10.*bird.jpg/);
  await tick();
  h.responses[2].resolve({type:'audit', config:{}, status:'failed', errors:['failed to read']});
  await tick();
  h.responses[3].resolve({review:null, reports:{}});
  await init;
  assert.equal(h.elements.auditStatus.style.color, 'red');
  assert.match(h.elements.auditStatus.textContent, /failed to read/);
  const retry = h.context.startAudit('subjects');
  assert.equal(h.elements.auditStatus.style.color, '');
  assert.equal(h.requests[4].url, '/api/jobs/audit');
  h.responses[4].reject(new Error('unavailable'));
  await retry;
  assert.match(h.elements.auditStatus.textContent, /unavailable/);
});

test('switching tabs cannot render a late result over a newer selection', async () => {
  const h = auditHarness();
  const init = h.context.bindAudit({drift:h.render, gps:h.render});
  h.responses[0].resolve({review:null, reports:{
    drift:{job_id:'old', problem_count:1}, gps:{job_id:'new', problem_count:2},
  }});
  await tick();
  const show = h.context.select('gps');
  h.responses[2].resolve('new');
  await show;
  h.responses[1].resolve('old');
  await init;
  assert.deepEqual(h.reports, ['new']);
});

function countsHarness() {
  const queue = requestQueue();
  class Details { open = false; addEventListener(_type, callback) { this.toggle = callback; } }
  const details = new Details();
  const result = {};
  // The module runs as a script: its import of safeFetch from shared.js is
  // dropped, so the name is the context global supplied here.
  const selection = {addEventListener(type, callback) { this[type] = callback; }};
  const context = {safeFetch: queue.fetch, HTMLDetailsElement: Details,
    sessionStorage: {setItem: (key, value) => { selection[key] = JSON.parse(value); }},
    location: {assign: url => { selection.next = url; }},
    document: {getElementById: id => id === 'subjectCounts' ? details : id === 'subjectSelection' ? selection : result}};
  vm.runInNewContext(
    moduleAsScript(readFileSync('vireo/static/pipeline/subject-counts.js', 'utf8')) + '\nbindSubjectCounts();', context);
  return {requests: queue.requests, selection, result, toggle(open) { details.open = open; return details.toggle({target: details}); }};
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

test('iNaturalist distinguishes updated comparisons from first preparations and explains each update', () => {
  function element() {
    return {
      children: [], addEventListener() {}, setAttribute() {}, querySelector: element,
      replaceChildren(...children) { this.children = children; },
      append(...children) { this.children.push(...children); },
    };
  }
  const document = {getElementById: () => null, querySelector: element, createElement: element, addEventListener() {}};
  const context = vm.createContext({document, button: element});
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/inat-comparison/queue.js', 'utf8')), context);
  const reason = 'A saved crop needs to be checked.';
  const entry = {photo_count: 1, preparation: {state: 'changed', reason}};
  context.entry = entry;
  const counts = vm.runInContext(`
    shown = [entry, {preparation:{state:'ready'}}, {preparation:{state:'new', count:2}}, {}];
    updateBatch();
    counts`, context);
  assert.equal(counts.children.join(''), '1 of 4 species ready · 2 to update · 1 to prepare');
  const row = context.prepareBest(entry, 'birder', {}, () => {});
  assert.equal(row.hidden, false);
  assert.deepEqual(row.children.map(el => el.textContent), ['Update comparison', reason]);
  context.showRecommendation(entry, {state:'ready', primary:1, inat:1});
  assert.ok(row.children.every(el => el.textContent !== reason));
});

test('Audit opens through the Library picker and preserves direct links to specific jobs', () => {
  const source = readFileSync('vireo/static/vireo-library-links.js', 'utf8');
  for (const search of ['', '?job=specific', '?collection_id=5&library_review=set', '?library_scope=all']) {
    const destinations = [];
    const context = vm.createContext({
      URLSearchParams, document:{documentElement:{dataset:{}}},
      location:{pathname:'/audit', search, hash:'', replace: url => destinations.push(url)},
      sessionStorage:{getItem: () => '1'},
    });
    vm.runInContext(source, context);
    assert.equal(context.libraryToolForPath('/audit'), 'audit');
    assert.deepEqual(destinations, search ? [] : ['/library?tool=audit']);
  }
});

test('subject mismatches open only the counted photos and expire on refresh', async () => {
  const h = countsHarness();
  const opening = h.toggle(true);
  h.requests[0].resolve({unnamed:0, stale_score:2, stale_mask:1, selection:[7,9], catalog:'birds'});
  await opening;
  assert.equal(h.selection.hidden, false);
  assert.match(h.selection.textContent, /2 photos/);
  h.selection.click();
  assert.deepEqual(h.selection['vireo.library.transfer'],
    {catalog:'birds', base:{rules:[{field:'photo_ids', value:[7,9]}]}});
  assert.equal(h.selection.next, '/library?source=filters');
  await h.toggle(false);
  h.selection.next = null;
  h.selection.click();
  assert.equal(h.selection.next, null);
  const refresh = h.toggle(true);
  h.requests[1].resolve({unnamed:0, stale_score:0, stale_mask:0, selection:[], catalog:'birds'});
  await refresh;
  assert.equal(h.selection.hidden, true);
});

test('Camera Clocks explains tag-based changes and keeps daylight-only findings read-only', () => {
  const context = vm.createContext({escapeHtml: s => String(s).replaceAll('<', '&lt;')});
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/audit/clocks.js', 'utf8')), context);
  const finding = {
    folder_path:'/day', camera:'Camera', photo_count:5, summary:'Review the time',
    evidence:['Bright exposures at night'], fixes:[],
  };
  const warning = context.findingHtml(finding, 0);
  assert.match(warning, /Review only/);
  assert.doesNotMatch(warning, /data-action="apply"/);
  const fix = {
    first:'DSC_0001.NEF', last:'DSC_0003.NEF', count:3, label:'Keep moment of capture',
    recorded_offset:'-08:00', target_offset:'-03:00', group:'a', recommended:true,
    explanation:'GPS at <Park>', example:'02:30 -08:00 → 07:30 -03:00',
  };
  const html = context.findingHtml({...finding, fixes:[fix]}, 0);
  assert.match(html, /GPS at &lt;Park>/);
  assert.match(html, /02:30 -08:00 → 07:30 -03:00/);
  assert.match(html, /Suggested/);
  assert.match(html, /data-action="preview"/);
  assert.match(html, /data-action="apply"/);
  const saved = context.findingHtml({...finding, fixes:[{...fix, example:undefined}]}, 0);
  assert.doesNotMatch(saved, /undefined|clock-example/);
});
