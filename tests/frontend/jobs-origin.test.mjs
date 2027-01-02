import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {parse} from 'acorn';
import {moduleAsScript} from './module-source.mjs';

function functionSource(file, name) {
  const source = readFileSync(file, 'utf8');
  const node = parse(source, {ecmaVersion: 'latest', sourceType: 'module'}).body
    .map(node => node.declaration || node)
    .find(node => node.type === 'FunctionDeclaration' && node.id.name === name);
  assert.ok(node, name);
  return source.slice(node.start, node.end);
}

function harness() {
  const context = vm.createContext({
    formatJobType: type => type, formatDateTime: () => 'Jan 1', formatTime: () => '10 AM',
    renderMoveRoute: () => '', renderSourceCleanup: () => '', importFailedBeforeStart: () => false,
    renderRichStep: step => step.label, thumbnail: photo => '/thumb/' + photo.id,
  });
  for (const name of ['escapeHtml', 'escapeAttr']) {
    vm.runInContext(functionSource('vireo/static/vireo-utils.js', name), context);
  }
  context.bpEscape = context.escapeHtml;
  // The estimate formatters jobs/eta.js re-exports from shared.js (vireo-eta.js).
  context.window = context;
  vm.runInContext(readFileSync('vireo/static/vireo-eta.js', 'utf8'), context);
  Object.assign(context, context.VireoEta);
  for (const name of ['state', 'format', 'lineage', 'import-retry', 'import-parts', 'outcome', 'turns', 'job-card', 'list']) {
    vm.runInContext(moduleAsScript(readFileSync(`vireo/static/jobs/${name}.js`, 'utf8')), context);
  }
  for (const name of ['bpActiveProgress', 'bpProgressPct', 'bpPhaseStep', 'bpPhaseCounts', 'bpCountText', 'bpIssueCounts', 'bpIssueText', 'bpIssueParts', 'isWaitingJob', 'renderJobList']) {
    vm.runInContext(functionSource('vireo/static/navbar-shared-helpers.js', name), context);
  }
  return {context, state: vm.runInContext('state', context)};
}

const row = extra => ({id: 'job', type: 'send-to-nas', status: 'completed', ...extra});

test('only automatic work needs an origin chip in the list and status panel', () => {
  const {context} = harness();
  for (const job of [row({origin: 'user'}), row({origin: 'user', parent_job_id: 'import'})]) {
    assert.doesNotMatch(context.renderListItem(job, 'history'), /job-origin-chip/);
    assert.doesNotMatch(context.renderJobList([job]), />User</);
  }
  const job = row({origin: 'system', reason: 'Check "new" photos & folders'});
  for (const html of [context.renderListItem(job, 'history'), context.renderJobList([job])]) {
    assert.match(html, />Vireo<\/span>/);
    assert.ok(html.includes('title="Check &quot;new&quot; photos &amp; folders"'));
  }
  assert.match(context.renderProvenance(job), /Started by Vireo.*Check &quot;new&quot; photos &amp; folders/);
});

test('unknown origins remain unlabeled in the list, card and status panel', () => {
  const {context} = harness();
  const job = row({});
  assert.doesNotMatch(context.renderListItem(job, 'history'), /job-origin-chip/);
  assert.doesNotMatch(context.renderJobList([job]), />User<|>Vireo</);
  assert.equal(context.renderProvenance(job), '');
});

test('cards preserve follow-up context and parent links without redundant user badges', () => {
  const {context, state} = harness();
  const parent = row({id: 'import', type: 'Import', origin: 'user'});
  const child = row({origin: 'user', parent_job_id: parent.id});
  state.historyJobs = [parent, child];
  assert.equal(context.renderProvenance(parent), '');
  assert.match(context.renderProvenance(child), /Following your Import/);
  assert.match(context.renderProvenance(child), /data-show-job="import"/);
  assert.doesNotMatch(context.renderListItem(child, 'history', {followUp: true}), /job-origin-chip/);
});

test('the status panel distinguishes phase counts from overall progress', () => {
  const {context} = harness();
  const progress = {current: 16, total: 104, phase_current: 0, phase_total: 20};
  assert.match(context.renderJobList([row({progress})]), /This phase: 0\/20 \(0%\) · Overall: 16\/104/);
  delete progress.phase_total;
  assert.match(context.renderJobList([row({progress})]), /Overall: 16\/104 \(15%\)/);
});

test('the status panel shows a Process run in photos, a percent and its errors', () => {
  const {context} = harness();
  const html = context.renderJobList([row({
    type: 'pipeline', status: 'running',
    progress: {phase: 'Extracting features', stage_id: 'extract_masks', current: 74, total: 104},
    steps: [
      {id: 'thumbnails', status: 'completed', progress: {current: 1965, total: 1965}, error_count: 3},
      {id: 'extract_masks', status: 'running', progress: {current: 641, total: 1965}, error_count: 193},
    ],
  })]);
  assert.match(html, />This phase: 641\/1,965 \(33%\) · Overall: 71%</);
  assert.match(html, /class="bp-job-errors"[^>]*>193 errors</);
  assert.match(html, /class="bp-job-warnings"[^>]*>3 warnings</);
  assert.doesNotMatch(html, /weighted/);
});

test('the job card gives a Process run\'s overall progress as a percent', () => {
  const {context} = harness();
  const progress = {current: 16, total: 104, phase_current: 100, phase_total: 1419, phase_label: 'Species labels'};
  assert.equal(
    context.renderProgressMeta(row({type: 'pipeline', progress})),
    '<span>Overall: 15%</span><span>This phase (Species labels): 7%</span>',
  );
  assert.match(context.renderProgressMeta(row({progress})), /^<span>Overall: 16 \/ 104<\/span>/);
  assert.equal(context.overallText(row({type: 'pipeline', progress: {current: 74, total: 104}})), '71%');
  assert.equal(context.overallText(row({progress: {current: 1200, total: 5000}})), '1,200 / 5,000');
  const pipeline = row({type: 'pipeline', progress: {current: 74, total: 104}});
  assert.equal(context.progressCountsText(pipeline, {current: 74, total: 104, phase: false}), '71%');
  assert.equal(context.progressCountsText(pipeline, {current: 100, total: 1419, phase: true}), '100 / 1,419');
});

test('completed jobs with gaps keep a visible coverage summary above the steps', () => {
  const {context} = harness();
  const job = row({
    type: 'pipeline', coverage_incomplete: true, summary: '1 of 5 <photos>',
    tree: [{id: 'classify', status: 'completed'}],
  });
  assert.match(context.renderListItem(job, 'history'), /job-list-item-dot partial/);
  for (const tree of [job.tree, []]) {
    const card = context.renderJobCard({...job, tree});
    assert.match(card, /Completed with gaps/);
    assert.equal(card.match(/1 of 5 &lt;photos&gt;/g).length, 1);
  }
  assert.doesNotMatch(context.renderCardHeader(row({}), {}, false), /partial|with gaps/);
});

test('finished jobs lead with the outcome and keep timing below the steps', () => {
  const {context} = harness();
  const job = row({origin: 'user', summary: '12 photos exported', duration: 3, started_at: '2026-01-01',
    result_details: ['Saved to &folder'], tree: [{label: 'Write files'}], progress: {current: 12, total: 12}});
  const card = context.renderJobCard(job);
  assert.match(card, /12 photos exported.*Saved to &amp;folder.*Write files.*Duration 3s.*Started Jan 1/);
  assert.doesNotMatch(card, /Overall|100%|Started by User|Elapsed/);
  const live = context.renderJobCard({...job, status: 'running'});
  assert.match(live, /Overall: 100%/);
  assert.doesNotMatch(live, /12 photos exported/);
  const failed = context.renderJobCard({...job, status: 'failed', summary: 'Drive offline', error: 'Drive offline'});
  assert.equal(failed.match(/Drive offline/g).length, 1);
  assert.match(failed, /View recent logs/);
  const canceled = context.renderJobCard({...job, type: 'pipeline', status: 'cancelled'});
  assert.match(canceled, /Canceled/);
  assert.doesNotMatch(canceled, /Open processing review/);
});

test('a single recent observation opens review without putting tokens in markup', () => {
  const {context, state} = harness();
  const result = {ok: true, photo_id: 42, publication_token: 'private',
    comparison: {name: 'Ardea herodias', login: 'birder', id: 15},
    recommendation: {state: 'ready', primary: 42, inat: 42}};
  const job = row({type: 'prepare-inat', summary: 'Observation ready for review', result});
  state.activeJobs = [row({type: 'prepare-inat'})];
  state.historyJobs = [job];
  const calls = [];
  context.reviewObservation = (...args) => calls.push(args);
  const card = context.renderJobCard(job);
  assert.match(card, /src="\/thumb\/42"/);
  assert.match(card, /href="\/library\?photo_id=42"/);
  assert.match(card, /Review observation/);
  assert.doesNotMatch(card, /private|publication_token|birder/);
  assert.equal(calls.length, 0);
  context.reopenObservation(job.id);
  assert.deepEqual(calls, [[42, result.comparison, 'private']]);
  for (const update of [{comparison: undefined}, {recommendation: {state: 'review'}},
    {recommendation: {state: 'ready', primary: 1, inat: 42}}, {photo_id: '42" invalid'}]) {
    const html = context.renderJobCard({...job, result: {...result, ...update}});
    assert.doesNotMatch(html, /Review observation|private|invalid/);
    assert.match(html, /Open iNaturalist comparison/);
  }
  state.activeJobs = [];
  assert.doesNotMatch(context.renderJobCard(job), /Review observation/);
  let notice;
  context.showToast = message => { notice = message; };
  context.reopenObservation(job.id);
  assert.match(notice, /prepare this observation again/);
  assert.equal(calls.length, 1);
});

test('Folders and history never reconstructs a result from private fields', async () => {
  const {context} = harness();
  const pane = {};
  context.byId = () => pane;
  context.safeFetch = async () => [row({result: {publication_token: 'private'}}),
    row({summary: '1 photo processed', result: '{"error":"private"}', origin: 'user'})];
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/workspace/history.js', 'utf8')), context);
  await context.loadHistory();
  assert.match(pane.innerHTML, /1 photo processed/);
  assert.doesNotMatch(pane.innerHTML, /private|publication_token|User/);
});

test('scan estimates separate live phase time from rough and learned totals', () => {
  const {context} = harness();
  const eta = {phase: 'Extracting metadata', seconds: 250, overall: [3600, 8430], history: 0};
  const progress = {current: 0, total: 14057, phase_current: 12900, phase_total: 14057,
    phase_label: eta.phase, scan_eta: eta};
  const render = (status = 'running') => context.renderProgressMeta(row({type: 'scan', status, progress}));
  assert.match(render(), /Scan files 0 \/ 14,057.*Extracting metadata 92% · ~4m left.*Overall ETA 1h–2h 21m \(rough first estimate\)/);
  for (const status of ['pausing', 'paused', 'completed', 'failed', 'cancelled']) {
    assert.doesNotMatch(render(status), /ETA|left/);
  }
  eta.history = 2;
  eta.overall = [1200, 1200];
  assert.match(render(), /Overall ETA ~20m \(based on 2 previous scans\)/);
  delete eta.overall;
  eta.more_roots = true;
  assert.match(render(), /Overall ETA pending remaining folders/);
  delete progress.phase_current;
  Object.assign(progress, {current: 50, total: 100});
  progress.scan_eta = {phase: 'Generating thumbnails', seconds: 30, overall: [30, 30], final_phase: true};
  assert.match(render(), /Generating thumbnails 50% · ~30s left overall/);
  progress.scan_eta = null;
  assert.doesNotMatch(render(), /ETA|left/);
});

test('job cards distinguish phase-only timing from a live overall Process estimate', () => {
  const {context} = harness();
  const progress = {current: 10, total: 100, job_eta: {seconds: 90}};
  const render = (type, status = 'running') => context.renderProgressMeta(row({type, status, progress}));
  assert.match(render('sync'), /~2m left in this phase/);
  assert.doesNotMatch(render('sync'), /overall ETA/);
  progress.phase = 'Detect <subjects>';
  progress.job_eta = {seconds: 300, overall: [300, 3600], step: 'detect'};
  assert.match(render('pipeline'), /Detect &lt;subjects&gt; · ~5m left in this phase.*Rough overall ETA 5m–1h/);
  for (const status of ['queued', 'pausing', 'paused', 'failed', 'completed']) {
    assert.doesNotMatch(render('pipeline', status), /ETA|left/);
  }
});

test('import timing follows the active worker estimate and clears at phase completion', () => {
  const {context} = harness();
  const data = {eta_state: 'ready', eta_phase: 'copy', eta_seconds: 240};
  assert.equal(context.phaseEstimate(data), 'Copy and index · ~4m left');
  data.eta_phase = 'working_copies';
  assert.equal(context.phaseEstimate(data), 'Working copies · ~4m left');
  data.eta_state = 'estimating';
  assert.equal(context.phaseEstimate(data), '');
  assert.equal(context.phaseEstimate({eta_state: 'ready', eta_seconds: 0}), '');
});

test('publishing distinguishes candidate progress from photo export and shares the range across views', () => {
  const {context} = harness();
  vm.runInContext(functionSource('vireo/static/website/shared.js', 'estimateSuffix'), context);
  vm.runInContext(functionSource('vireo/static/website/publish.js', 'pluralizePublishCount'), context);
  vm.runInContext(functionSource('vireo/static/website/publish.js', 'publishProgressText'), context);
  const progress = {
    phase: 'Comparing publication candidates', phase_current: 23, phase_total: 100,
    phase_label: 'Candidates checked or skipped', checked: 20, skipped: 3,
    job_eta: {seconds: 180, range: [60, 540]},
  };
  const job = row({type: 'publish-site', status: 'running', progress});
  const meta = context.renderProgressMeta(job);
  assert.match(meta, /Candidates checked or skipped.*23%.*1m–9m left in this phase/);
  assert.doesNotMatch(meta, /Overall/);
  assert.match(context.renderJobList([job]), /1m–9m left in this phase/);
  assert.equal(context.publishProgressText(progress),
    'Comparing publication candidates · 20 checked, 3 skipped out of 100 · 1m–9m left in this phase');
  assert.match(context.publishProgressText({...progress, reused: 1}), /3 skipped out of 100 · 1 selection reused/);
  assert.match(context.publishProgressText({...progress, reused: 2}), /2 selections reused/);
  progress.job_eta.overall = [120, 840];
  assert.match(context.publishProgressText(progress), /Rough overall ETA 2m–14m/);
  assert.equal(context.publishProgressText({current: 1, total: 9}), 'Publishing photos · 1 of 9');
  job.status = 'paused';
  assert.doesNotMatch(context.renderJobList([job]) + context.renderProgressMeta(job), /left in this phase/);
});

test('audit links keep the fixed review while running and in history', () => {
  const {context} = harness();
  context.URLSearchParams = URLSearchParams;
  for (const status of ['running', 'completed', 'cancelled']) {
    const job = row({type:'audit', id:'audit-1-1', status, config:{check:'all', review:'my photos', collection_id:7}});
    const card = context.renderJobCard(job);
    assert.match(card, /audit\?job=audit-1-1&amp;library_review=my\+photos&amp;collection_id=7/);
    assert.equal(card.match(/Open audit results/g).length, 1);
  }
});

test('a split import offers its remaining photos until a later run takes them', () => {
  const {context, state} = harness();
  const job = row({id: 'split', type: 'import-parts', status: 'failed', result: {photos_remaining: 1200}});
  assert.match(context.renderJobCard(job), /data-continue-parts="split">Import the remaining 1,200 photos</);
  state.activeJobs = [row({id: 'later', type: 'import-parts', status: 'running', parent_job_id: 'split'})];
  assert.match(context.renderJobCard(job), /took over the remaining 1,200 photos.*data-show-job="later"/);
  assert.doesNotMatch(context.renderJobCard(job), /data-continue-parts/);
  state.activeJobs = [];
  const pinned = context.renderJobCard({...job, continuation_job_id: 'outside-page'});
  assert.match(pinned, /data-show-job="outside-page"/);
  assert.doesNotMatch(pinned, /data-continue-parts/);
  for (const other of [{status: 'running'}, {result: {photos_remaining: 0}}, {type: 'import'}]) {
    assert.doesNotMatch(context.renderJobCard({...job, ...other}), /data-continue-parts/);
  }
});

test('batch outcomes use the submitted observation ID and local report routes', () => {
  const {context} = harness();
  const result = {response_status:200, submitted:[{observation_id:42,photo_id:4,partial:true},
    {observation_id:'https://untrusted.example',photo_id:2}]};
  const card = context.renderJobCard(row({type:'inat-submit',status:'failed',result}));
  assert.match(card, /www.inaturalist.org\/observations\/42/);
  assert.match(card, /incomplete upload/);
  assert.doesNotMatch(card, /untrusted/);
  assert.match(card, /\/api\/jobs\/job\/reports\/response/);
  assert.match(context.renderJobCard(row({type:'cache-export'})), /\/reports\/bundle/);
});

test('audit cards open the recorded check and its fixed Library review', () => {
  const {context} = harness();
  context.URLSearchParams = URLSearchParams;
  const job = row({type:'audit', config:{check:'gps', review:'set+one', collection_id:43}});
  const header = context.renderCardHeader(job, {}, false);
  assert.ok(header.includes('href="/audit?job=job&amp;library_review=set%2Bone&amp;collection_id=43#gps"'));
  const whole = context.renderCardHeader(row({type:'audit', config:{check:'all'}}), {}, false);
  assert.ok(whole.includes('href="/audit?job=job"'));
});

test('publishing says how many photos it rendered and how many were unchanged', () => {
  const {context} = harness();
  vm.runInContext(functionSource('vireo/static/website/publish.js', 'pluralizePublishCount'), context);
  vm.runInContext(functionSource('vireo/static/website/publish.js', 'publishOutcome'), context);
  const result = {data_files: ['data/site.json'], exported_images: 490, photo_count: 490, destination: '/site'};
  assert.doesNotMatch(context.publishOutcome({status: 'completed', result: {...result, reused_images: 0}}).message, /unchanged/);
  const outcome = context.publishOutcome({status: 'completed', result: {...result, reused_images: 487}});
  assert.equal(outcome.message, 'Published 490 photos to /site. 3 newly rendered, 487 unchanged.');
  assert.equal(outcome.kind, 'success');
});

test('publishing warns when an edit was applied to the camera JPEG', () => {
  const {context} = harness();
  vm.runInContext(functionSource('vireo/static/website/publish.js', 'pluralizePublishCount'), context);
  vm.runInContext(functionSource('vireo/static/website/publish.js', 'publishOutcome'), context);
  const result = {data_files: ['data/site.json'], exported_images: 380, photo_count: 380, destination: '/site'};
  assert.equal(context.publishOutcome({status: 'completed', result}).kind, 'success');
  const outcome = context.publishOutcome({status: 'completed', result: {...result, camera_jpeg_count: 308}});
  assert.equal(outcome.kind, 'warning');
  assert.match(outcome.message, /could not decode the RAW data of 308 edited photos/);
});

test('a live job shows why it paused for disk space, or that space is low', () => {
  const {context} = harness();
  const card = extra => context.renderJobCard(row({type: 'pipeline', pausable: true, ...extra}), {}, extra.status !== 'completed');
  const paused = card({status: 'paused', progress: {pause_reason: 'Paused: only 1.0 GB free'}});
  assert.match(paused, /job-pause-banner">Paused: only 1.0 GB free/);
  assert.match(card({status: 'running', progress: {space_warning: 'Low disk space: 9 GB free'}}), /job-pause-banner">Low disk space: 9 GB free/);
  assert.doesNotMatch(card({status: 'completed', progress: {space_warning: 'Low disk space: 9 GB free'}}), /Low disk space/);
});

test('troubleshooting is scoped to failed and incomplete jobs, even in history lists', () => {
  const {context} = harness();
  for (const job of [row({status: 'failed', id: 'a"b'}), row({coverage_incomplete: true})]) {
    const card = context.renderJobCard(job);
    assert.ok(card.includes('data-troubleshoot="' + context.escapeAttr(job.id) + '"'));
  }
  for (const status of ['completed', 'running', 'cancelled']) {
    assert.doesNotMatch(context.renderJobCard(row({status})), /data-troubleshoot/);
  }
});

test('ERROR+ recovers earlier errors, ignores routine traffic and rejects a stale filter response', async () => {
  const loads = [];
  const filter = {value:'WARNING'};
  const lines = {replaceChildren(...items) { this.items = items; }};
  const context = vm.createContext({
    document: {getElementById: id => ({lpLevelFilter:filter, lpContent:lines, lpAutoScroll:{}})[id]},
    safeFetch(url) { return new Promise(resolve => loads.push({url, resolve})); },
    LEVEL_ORDER:{DEBUG:0, INFO:1, WARNING:2, ERROR:3, CRITICAL:4},
    lpLines:[], _lpPending:[], logLoadGeneration:0, logThreshold:0, lpMaxLines:200,
    _lpMakeLineEl: record => record.message, updateLogPanelCount() {}, showToast:assert.fail,
  });
  for (const name of ['refreshLogLines', 'acceptLogLine', 'logMinimum', '_lpMinOrder', 'addLpLine']) {
    vm.runInContext(functionSource('vireo/static/navbar-shared-helpers.js', name), context);
  }
  const first = context.refreshLogLines();
  filter.value = 'ERROR';
  const second = context.refreshLogLines();
  assert.match(loads[1].url, /minimum=ERROR/);
  const older = {time:1, level:'ERROR', message:'mask failed'};
  const live = {time:2, level:'CRITICAL', message:'drive disconnected'};
  context._lpPending.push(live);
  for (let i = 0; i < 300; i++) context.addLpLine({time:i + 3, level:'INFO', message:'poll'});
  loads[1].resolve([older, live]);
  await second;
  loads[0].resolve([]);
  await first;
  assert.deepEqual(lines.items, ['mask failed','drive disconnected']);
  assert.equal(context._lpPending.length, 0);
});

test('a log refresh cut off by leaving the page raises no notice', async () => {
  for (const [leaving, notices] of [[true, 0], [false, 1]]) {
    let shown = 0;
    const context = vm.createContext({
      document: {getElementById: () => ({value:''})}, LEVEL_ORDER:{}, logLoadGeneration:0, logThreshold:0,
      safeFetch: async () => { throw new Error('Failed to fetch'); },
      Vireo: {api: {isLeavingPage: () => leaving}}, showToast() { shown += 1; },
    });
    for (const name of ['refreshLogLines', 'logMinimum']) {
      vm.runInContext(functionSource('vireo/static/navbar-shared-helpers.js', name), context);
    }
    await context.refreshLogLines();
    assert.equal(shown, notices);
  }
});

test('history distinguishes cold recovery, a fresh start, and a later run', () => {
  const {context, state} = harness();
  const stopped = row({type: 'previews', status: 'failed', recovery: {restart: true, resume: true},
    result: {interrupted: true}});
  assert.match(context.renderJobCard(stopped), />Resume job</);
  assert.match(context.renderJobCard({...stopped, recovery: {restart: true}}), />Restart job</);
  assert.doesNotMatch(context.renderJobCard({...stopped, recovery: {reason: 'Review files'}}), /data-restart-job/);
  state.restarting.add(stopped.id);
  assert.match(context.renderJobCard(stopped), /disabled>Starting/);
  state.historyJobs.push(row({id: 'child', type: 'previews', parent_job_id: stopped.id}));
  assert.match(context.renderJobCard(stopped), /data-show-job="child"/);
});

test('bulk controls skip queued, finishing and automatically paused jobs', () => {
  const {context} = harness();
  const jobs = ['queued', 'running', 'pausing', 'paused'].map(status => row({id: status, status, pausable: true}));
  jobs.push(row({status: 'running', pausable: true, cancellable: false}),
    row({status: 'paused', pausable: true, progress: {pause_reason: 'Offline'}}));
  assert.deepEqual([...context.bulkTargets(jobs, 'pause')], ['running']);
  assert.deepEqual([...context.bulkTargets(jobs, 'resume')], ['pausing', 'paused']);
});

test('a job waiting for its turn says what it waits for and offers Run next', () => {
  const {context} = harness();
  const blocker = {id: 'big', type: 'representatives', status: 'running'};
  const waiting = row({status: 'running', parked: true, can_run_next: true, waiting_on: [blocker]});
  const card = context.renderJobCard(waiting);
  assert.match(card, /job-detail-status waiting">Waiting</);
  assert.match(card, /Waiting for representatives\. Goes ahead on its own/);
  const sameType = context.renderJobCard({...waiting, type: 'representatives'});
  assert.match(sameType, /Waiting for another representatives job\. Goes ahead on its own/);
  assert.match(card, /data-run-next="job"/);
  assert.match(context.renderListItem(waiting, 'active'), /job-list-item-dot waiting/);
  assert.match(context.renderJobList([waiting]), /\(waiting\)/);

  const chosen = context.renderJobCard({...waiting, can_run_next: false, run_next_rank: 1});
  assert.match(chosen, /Runs next, as soon as representatives reaches/);
  assert.doesNotMatch(chosen, /data-run-next/);

  const transfer = context.renderJobCard({...waiting, parked: false, can_run_next: false, waiting_on: [blocker, {...blocker, type: 'scan'}]});
  assert.match(transfer, /Waiting for representatives and scan to finish/);
});

test('a queued Process run shows its place in line', () => {
  const {context} = harness();
  const queued = row({type: 'pipeline', status: 'queued', queue_position: 3, can_run_next: true});
  assert.match(context.renderJobCard(queued), /Number 3 in line to start/);
  assert.match(context.renderJobCard({...queued, queue_position: 1, can_run_next: false}), /Next in line to start/);
});

test('queue respects Run next, registration order and separate Process positions', () => {
  const {context} = harness();
  const waiting = {status: 'running', waiting_on: [{type: 'representatives'}]};
  const jobs = [
    row({...waiting, id: 'first'}),
    row({...waiting, id: 'paused', status: 'paused'}),
    row({id: 'second-process', status: 'queued', queue_position: 2}),
    row({...waiting, id: 'second'}),
    row({...waiting, id: 'promoted', run_next_rank: 3}),
    row({id: 'first-process', status: 'queued', queue_position: 1}),
    row({id: 'active', status: 'running'}),
  ];
  assert.deepEqual(jobs.filter(context.inQueue).sort(context.queueOrder).map(job => job.id),
    ['promoted', 'first', 'second', 'first-process', 'second-process']);
});
