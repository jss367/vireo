const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {test} = require('node:test');
const vm = require('node:vm');

class Element {
  constructor(tag) { this.tag = tag; this.children = []; }
  append(child) { this.children.push(child); }
  setAttribute(key, value) { this[key] = value; }
  addEventListener(event, callback) { this[event] = callback; }
  tree() { return [this, ...this.children.flatMap(child => child instanceof Element ? child.tree() : [])]; }
}

async function render(file, ids, search, payloads) {
  const elements = Object.fromEntries(ids.map(id => [id, new Element('div')]));
  const requests = [];
  const posts = [];
  const window = {formatBytes: String, Vireo: {api: {
    async json(url, init) { requests.push(url); if (init) posts.push(JSON.parse(init.body)); return payloads.shift(); },
  }}};
  vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../../vireo/static/', file), 'utf8'), {
    window, location: {search, reload() {}}, URLSearchParams,
    document: {getElementById: id => elements[id], createElement: tag => new Element(tag)},
  });
  await new Promise(resolve => setImmediate(resolve));
  return {requests, posts, nodes: Object.values(elements).flatMap(e => e.tree())};
}

test('review history links to the frozen run and a queue page links the entire burst', async () => {
  const query = '?expected_workspace_id=9&run_key=shoot&task=quality';
  const base = {run_key: 'shoot', workspace_id: 9, revision: 4};
  const history = await render('import-reviews.js', ['review-status', 'review-history'], '', [
    {id: 9, name: 'Birds'}, {runs: [{...base, tasks: ['quality'], photo_count: 2,
      collection_ids: [1], started_at: 'today', by_task: {}, overall: {inspected: {agent: 1}}}]},
  ]);
  assert.ok(history.nodes.find(n => n.href === '/import/reviews/queue' + query));
  const queue = {...base, task: 'quality', show: 'open', grouping_jobs: [],
    counts: {groups: 1, pending: 1, by_status: {completed: 0}},
    recovery: {active_jobs: [], archives: [], import_attempts: [], storage: {media: {free: 500}}}};
  const group = {key: 'burst', status: 'in_progress', photo_ids: [12, 17], pending_ids: [17],
    missing_subject_ids: [], multiple_subject_ids: [], changed: {}, next_action: ''};
  const page = ['queue-title', 'queue-status', 'queue-results'];
  const list = await render('import-review-queue.js', page, query, [{...queue, groups: [group]}]);
  assert.deepEqual(list.requests, ['/api/review/imports/queue' + query]);
  const target = query + '&group_key=burst';
  assert.ok(list.nodes.find(n => n.href === '/import/reviews/queue' + target));
  const frames = group.photo_ids.map(id => ({id, filename: id + '.jpg', regions: [], pending: id === 17,
    preview_url: '/frame/' + id, focus_crop_url: '/focus/' + id, location_path: [], species_assignments: []}));
  const detail = await render('import-review-queue.js', page, target,
    [{...queue, group, evidence: {frames, retryable_ids: [], comparison: {incomplete: true, reason: 'Comparison incomplete.'}}}]);
  assert.deepEqual(detail.requests, ['/api/review/imports/queue' + target]);
  for (const view of [list, detail]) {
    assert.ok(!view.nodes.some(n => n.tag === 'p' && !n.textContent && !n.children.length));
  }
  assert.deepEqual(detail.nodes.filter(n => n.tag === 'img').map(n => n.src),
    ['/frame/12', '/focus/12', '/frame/17', '/focus/17']);
  assert.ok(detail.nodes.find(n => n.textContent === '12.jpg · completed context'));
  assert.ok(detail.nodes.find(n => n.textContent === '17.jpg'));
  const quality = {alternatives: [{photo_id: 17, score: .86, difference: .5, basis: 'subject_and_eye',
    eye: {focus_url: '/eye', native_window_px: 64}}], unranked_ids: [12], concerns: []};
  frames[0].regions = [{id: 11, crop_url: '/bird'}, {id: 12, crop_url: '/glint'}];
  frames[0].subject_check = {measured_id: 12, warnings: ['tiny_region'], reflection_peer: 11,
    alternatives: [{detection_id: 11, support: .847, aligned_above: true}]};
  const comparison = await render('import-review-queue.js', page, target + '&proposals=1', [{
    ...queue, group: {...group, next_action: 'Check offline folders.'}, evidence: {frames, retryable_ids: []},
    proposals: {quality, tracking: {links: 1, tracks: []}},
  }]);
  assert.ok(comparison.nodes.find(n => n.textContent === 'Check offline folders.'));
  assert.ok(comparison.nodes.find(n => n.textContent === 'The measured region covers less than 0.01% of the image.'));
  assert.ok(comparison.nodes.find(n => n.href === '/eye'));
  assert.ok(comparison.nodes.find(n => n.href === '/bird' && n.textContent.includes('84% overlap')));
  assert.ok(comparison.nodes.find(n => n.href === '/bird' && n.textContent.includes('Possible reflection')));
  assert.equal(comparison.posts.length, 0);
  assert.ok(comparison.nodes.find(n => n.tag === 'li' && n.textContent.includes('17.jpg')));
});

test('policy choices use the displayed version and keep unvalidated automatic modes hidden', async () => {
  const policy = {mode:'observe', choices:['observe','assist'], release:'current', choice_id:null, validated:false};
  const review = {policies:{species:policy}, proposals:[], changed:{}, processing_ms:25,
    verified_writes:0, audit_count:0, audit_failures:0, outstanding_audits:0, comparable:false};
  const run = {workspace_id:9, run_key:'test', tasks:['species'], photo_count:4, collection_ids:[1],
    started_at:'today', by_task:{}, overall:{inspected:{agent:1}}, review};
  const page = await render('import-reviews.js', ['review-status', 'review-history'], '', [
    {id:9, name:'Birds'}, {runs:[run]}, {},
  ]);
  const buttons = page.nodes.filter(n => n.tag === 'button');
  assert.deepEqual(buttons.map(n => n.textContent), ['observe', 'assist']);
  assert.equal(buttons[0].disabled, true);
  assert.equal(page.posts.length, 0);
  await buttons[1].click();
  assert.deepEqual(page.posts, [{expected_workspace_id:9, run_key:'test', operation:'mode',
    action:'species', mode:'assist', release:'current', choice_id:null}]);
});

test('review history reveals a saved blind prediction only after individual review', async () => {
  const policy = {mode:'observe', choices:['observe'], release:'current', choice_id:null, validated:false};
  const proposals = [
    {token:'done', action:'species', blind:true, ready:true, photo_count:2, sample:null},
    {token:'open', action:'species', blind:true, ready:false, photo_count:3, sample:null},
  ];
  const review = {policies:{species:policy}, proposals, changed:{}, processing_ms:25,
    verified_writes:0, audit_count:0, audit_failures:0, outstanding_audits:0, comparable:false};
  const run = {workspace_id:9, run_key:'test', tasks:['species'], photo_count:5, collection_ids:[1],
    started_at:'today', by_task:{}, overall:{inspected:{agent:1}}, review};
  const revealed = {token:'done', prediction:{photos:[
    {photo_id:17, subjects:[{identity:'Mallard', basis:'single_candidate'}]}]}};
  const page = await render('import-reviews.js', ['review-status', 'review-history'], '', [
    {id:9, name:'Birds'}, {runs:[run]}, revealed,
  ]);
  const buttons = page.nodes.filter(n => n.tag === 'button' && n.textContent.startsWith('Reveal'));
  assert.equal(buttons.length, 1);
  assert.ok(page.nodes.find(n => n.textContent === 'Saved blind species prediction · 3 photos · finish individual review to reveal'));
  await buttons[0].click();
  assert.deepEqual(page.posts, [{expected_workspace_id:9, run_key:'test', operation:'reveal', token:'done'}]);
  const after = page.nodes.flatMap(n => n.tree());
  assert.ok(after.find(n => n.tag === 'li' && n.textContent === 'Photo 17 · Mallard (single candidate)'));
});

test('the exact species preview requires a separate click to apply, without client-supplied changes', async () => {
  const group = {key:'burst', number:2, photo_ids:[17], grouped:true, status:'unstarted'};
  const queue = {workspace_id:9, run_key:'test', task:'species', group, grouping_jobs:[],
    proposals:{tracking:{links:0, tracks:[]}}, evidence:{frames:[], retryable_ids:[]}};
  const preview = {token:'frozen', changes:[{photo_id:17, species:'Mallard'}], review_ids:[], policy:{mode:'assist'}};
  const page = await render('import-review-queue.js', ['queue-title','queue-status','queue-results'], '', [
    queue, preview, {photo_ids:[17],sidecar_pending_ids:[17]},
  ]);
  const root = page.nodes.find(n => n.children.some(child => child.tag === 'button'));
  assert.equal(page.posts.length, 0);
  await root.tree().find(n => n.tag === 'button').click();
  assert.equal(page.posts.length, 1);
  assert.ok(root.tree().find(n => n.textContent === 'Photo 17 · add Mallard'));
  await root.tree().find(n => n.tag === 'button' && n.textContent.startsWith('Apply')).click();
  assert.deepEqual(page.posts[1], {expected_workspace_id:9, run_key:'test', token:'frozen', mode:'assist', actor:'photographer'});
});

test('incomplete quality groups offer a separate read-only comparison before retry', async () => {
  const group = {key:'burst', grouped:true, number:1, photo_ids:[1,2], pending_ids:[1,2], offline_ids:[]};
  const queue = {workspace_id:9, run_key:'shoot', task:'quality', grouping_jobs:[], group,
    evidence:{frames:[], comparison:{incomplete:true}, retryable_ids:[1]}};
  const pages = ['queue-title','queue-status','queue-results'];
  const first = await render('import-review-queue.js', pages, '', [queue]);
  assert.ok(first.nodes.some(n => n.href?.includes('saved_subjects=%7B%7D')));
  const saved_comparison = {options:[{photo_id:1}], undecided:[], complete:false, total:2, baseline:1,
    eligible:1, frames:[{filename:'bird.jpg',focus_crop_url:'/saved',id:1}], leader:1};
  const next = await render('import-review-queue.js', pages, '', [{...queue,saved_comparison}]);
  assert.ok(next.nodes.some(n => n.href === '/saved'));
  assert.ok(!next.nodes.some(n => n.textContent?.includes('Provisional leader')));
  assert.equal(next.posts.length, 0);
});
