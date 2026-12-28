import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness() {
  const storage = new Map(), nodes = new Map();
  const element = id => {
    if (!nodes.has(id)) nodes.set(id, {textContent: '', style: {}, dataset: {}, hidden: false, listeners: {},
      addEventListener(name, callback) {this.listeners[name] = callback;}, removeAttribute(name) {delete this[name];}});
    return nodes.get(id);
  };
  const ctx = vm.createContext({
    localStorage: {getItem: key => storage.get(key), setItem: (key, value) => storage.set(key, value)},
    document: {getElementById: element, querySelectorAll: () => []},
    URL, URLSearchParams, console, Number, JSON, Set, Map,
    window: {location: {search: ''}},
    state: {currentCollection: 'all', currentTab: 'all', currentModel: 'all', currentSort: 'filename',
      reviewEvidenceFilter: 'all', minConfidence: 0, currentLabelsFingerprint: null, currentPhotoIdFilter: null,
      allPredictions: [], predictionsReloading: false},
    VireoFilter: {getRules: () => ({mode:'all',rules:[]}), getVisual: () => null},
    getVisibleItems: () => [],
    reviewErrorMessage: (e, fallback) => e?.message || fallback,
  });
  for (const file of ['queue-state', 'queue-coverage', 'queue-focus', 'queue']) {
    vm.runInContext(moduleAsScript(readFileSync('vireo/static/review/' + file + '.js', 'utf8')), ctx);
  }
  return {ctx, storage, element};
}

test('session reload preserves inspection, selected subject, center and unresolved; never restores flags', () => {
  const {ctx} = harness();
  const state = {photoId: 7, followUpOnly: true, items: {'7': {inspected:true,unresolved:true,subject:22,center:[.7,.2],flag:'rejected'}}};
  const restored = JSON.parse(JSON.stringify(ctx.rqSession(state)));
  assert.deepEqual(restored, {photoId:7,followUpOnly:true,items:{'7':{inspected:true,unresolved:true,subject:22,center:[.7,.2]}}});
  assert.equal(ctx.rqSession({items:{'7':{center:[Infinity, 2]}}}).items['7'].center, null);
});

test('workspace and exact filter scopes have separate resumes, sort preserves the photo anchor', () => {
  const {ctx} = harness();
  ctx.reviewQueue.workspace = 1;
  const first = ctx.rqScopeKey();
  ctx.state.currentSort = 'date';
  assert.equal(ctx.rqScopeKey(), first);
  for (const [field, value] of [['currentCollection','4'],['currentModel','owl'],['currentTab','pending'],['minConfidence',.5],['currentPhotoIdFilter',8]]) {
    ctx.state[field] = value;
    assert.notEqual(ctx.rqScopeKey(), first);
    ctx.state[field] = ({currentCollection:'all',currentModel:'all',currentTab:'all',minConfidence:0,currentPhotoIdFilter:null})[field];
  }
  ctx.reviewQueue.workspace = 2;
  assert.notEqual(ctx.rqScopeKey(), first);
});

test('progress counts unique photographs, keeps burst members, and distinguishes inspection and follow-up', () => {
  const {ctx} = harness();
  ctx.getVisibleItems = includeMembers => {
    assert.equal(includeMembers, true);
    return [{photo_id:1,group_id:'burst',flag:'flagged'},{photo_id:1,flag:'flagged'},
      {photo_id:2,group_id:'burst',flag:'rejected'},{photo_id:3,flag:'none'}];
  };
  ctx.reviewQueue.session.items = {'2':{inspected:true,unresolved:true}};
  assert.deepEqual(JSON.parse(JSON.stringify(ctx.rqProgress())), {total:3,inspected:1,decided:2,unresolved:1});
});

test('a camera focus detail beside the frame leaves the subject and manual center unset', async () => {
  const {ctx, element} = harness();
  ctx.reviewQueue.current = {id:1};
  ctx.reviewQueue.subjects = [{id:42, inspection_reason:'weak region'}];
  ctx.fetch = async url => {
    assert.match(url, /basis=autofocus/);
    assert.doesNotMatch(url, /size=/);
    return new Response('pixels', {headers:{'Content-Type':'image/jpeg', 'X-Vireo-Focus-Basis':'autofocus',
      'X-Vireo-Focus-Center': '0.75,0.2'}});
  };
  ctx.URL = {revokeObjectURL(){}, createObjectURL(){return 'blob:new';}};
  await ctx.rqLoadCrop();
  assert.equal(element('rqCrop').hidden, false);
  assert.equal(element('rqCenter').style.left, '75%');
  assert.match(element('rqCropStatus').textContent, /Camera focus point/);
  assert.equal(ctx.rqItem(1).center, null);
  assert.equal(ctx.rqItem(1).subject, null);
});

test('late crop pixels cannot replace the current photo or create an object URL', async () => {
  const {ctx, element} = harness();
  ctx.reviewQueue.current = {id:1};
  ctx.reviewQueue.session.items = {'1':{center:[.2,.3]}};
  let resolve;
  ctx.fetch = () => new Promise(done => {resolve = done;});
  let created = 0;
  ctx.URL = {revokeObjectURL(){}, createObjectURL(){created++;return 'blob:new';}};
  const loading = ctx.rqLoadCrop();
  ctx.reviewQueue.cropSequence++;
  ctx.reviewQueue.current = {id:2};
  element('rqCropStatus').textContent = 'Photo 2 is loading';
  resolve(new Response('pixels', {headers:{'Content-Type':'image/jpeg'}}));
  await loading;
  assert.equal(created, 0);
  assert.equal(element('rqCropStatus').textContent, 'Photo 2 is loading');
});

test('a failed flag compare disables changes and preserves the stored inspection session', async () => {
  const {ctx, storage, element} = harness();
  ctx.reviewQueue.workspace = 1;
  ctx.reviewQueue.key = 'session';
  ctx.reviewQueue.current = {id:1,flag:'flagged'};
  ctx.reviewQueue.items = [{photo_id:1}];
  ctx.reviewQueue.session.photoId = 1;
  ctx.rqItem(1).unresolved = true;
  ctx.rqSave();
  const before = storage.get('session');
  let sent;
  ctx.safeFetch = async (url, options) => {sent = JSON.parse(options.body);throw new Error('Flag changed elsewhere');};
  await ctx.rqSetFlag('rejected');
  assert.deepEqual(sent, {flag:'rejected',observed_flag:'flagged',observed_workspace_id:1});
  assert.equal(ctx.reviewQueue.current, null);
  assert.match(element('rqFlag').textContent, /changed elsewhere/);
  assert.equal(storage.get('session'), before);
});

for (const flag of ['flagged', 'rejected', 'none']) {
  test('workspace conflict retains unsaved ' + flag + ' across reload, with no catalog decision or automatic retry', async () => {
    const {ctx, storage, element} = harness();
    ctx.reviewQueue.workspace = 1;
    ctx.reviewQueue.key = 'session';
    ctx.reviewQueue.current = {id:1,flag:'flagged'};
    ctx.reviewQueue.items = [{photo_id:1}];
    ctx.reviewQueue.session.photoId = 1;
    ctx.state.allPredictions = [{photo_id:1,flag:'flagged'}];
    let calls = 0;
    ctx.safeFetch = async () => {calls++;throw Object.assign(new Error('Cannot save flag edit during source cleanup'), {code:'workspace_busy',status:409});};
    await ctx.rqSetFlag(flag);
    assert.equal(calls, 1);
    assert.equal(ctx.reviewQueue.current, null);
    assert.equal(ctx.reviewQueue.busy, false);
    assert.equal(ctx.state.allPredictions[0].flag, 'flagged');
    assert.equal(ctx.rqItem(1).inspected, false);
    assert.equal(ctx.rqItem(1).pendingFlag, flag);
    assert.match(element('rqPendingFlag').textContent, /Unsaved review choice/);
    assert.match(element('rqPendingFlag').textContent, /Nothing is retried automatically/);
    ctx.reviewQueue.session = ctx.rqSession(JSON.parse(storage.get('session')));
    ctx.reviewQueue.current = {id:1,flag:'none'}; // refreshed catalog can differ
    ctx.rqShowFlag(); ctx.rqRenderProgress();
    assert.equal(ctx.rqItem(1).pendingFlag, flag);
    assert.equal(calls, 1);
    ctx._clearPredictionRepresentativeStateIfIneligible = () => false;
    ctx.safeFetch = async (_url, options) => {
      calls++;
      const body = JSON.parse(options.body);
      assert.equal(body.flag, flag);
      assert.equal(body.observed_flag, 'none');
      assert.equal(body.observed_workspace_id, 1);
      return {ok:true};
    };
    await ctx.rqSetFlag(flag); // new explicit choice after refresh
    assert.equal(calls, 2);
    assert.equal(ctx.rqItem(1).pendingFlag, undefined);
    assert.equal(ctx.rqItem(1).inspected, true);
    assert.equal(ctx.reviewQueue.current.flag, flag);
    assert.equal(element('rqPendingFlag').textContent, '');
    assert.equal(JSON.parse(storage.get('session')).items['1'].pendingFlag, undefined);
  });
}

test('late workspace conflict keeps intent in the original scope without overwriting the new photo', async () => {
  const {ctx, storage, element} = harness();
  ctx.reviewQueue.workspace = 1;
  ctx.reviewQueue.key = 'old';
  ctx.reviewQueue.current = {id:1,flag:'none'};
  ctx.reviewQueue.session.photoId = 1;
  let reject;
  ctx.safeFetch = () => new Promise((_resolve, fail) => {reject = fail;});
  const write = ctx.rqSetFlag('rejected');
  ctx.reviewQueue.sequence++;
  ctx.reviewQueue.key = 'new';
  ctx.reviewQueue.session = ctx.rqSession({photoId:2});
  ctx.reviewQueue.current = {id:2,flag:'flagged'};
  element('rqFlag').textContent = 'Photo 2';
  reject(Object.assign(new Error('Source cleanup'), {code:'workspace_busy'}));
  await write;
  assert.equal(JSON.parse(storage.get('old')).items['1'].pendingFlag, 'rejected');
  assert.equal(storage.has('new'), false);
  assert.equal(element('rqFlag').textContent, 'Photo 2');
  assert.equal(element('rqPendingFlag').textContent, '');
});

test('discarding unsaved intent requires no catalog write; unknown stored choices are ignored', () => {
  const {ctx, storage, element} = harness();
  ctx.reviewQueue.workspace = 1;
  ctx.reviewQueue.key = 'session';
  ctx.reviewQueue.session = ctx.rqSession({photoId:1,items:{'1':{pendingFlag:'rejected'},'2':{pendingFlag:'invalid'}}});
  ctx.rqPlaceCenter = () => {};
  ctx.window.addEventListener = () => {};
  ctx.bindReviewQueue();
  element('rqDiscardPendingFlag').listeners.click();
  assert.equal(ctx.rqItem(1).pendingFlag, undefined);
  assert.equal(ctx.rqItem(2).pendingFlag, undefined);
  assert.equal(element('rqDiscardPendingFlag').hidden, true);
  assert.equal(JSON.parse(storage.get('session')).items['1'].pendingFlag, undefined);
});


test('resume restores the captured expression, while explicit URL filter handoffs win', () => {
  const {ctx} = harness();
  ctx.reviewQueue.savedRules = {mode:'all',rules:[{field:'filename',op:'contains',value:'owl'}]};
  let calls = 0;
  ctx.VireoFilter.loadExpression = rules => {calls++;assert.equal(rules, ctx.reviewQueue.savedRules);};
  ctx.rqRestoreFilters();
  assert.equal(calls, 1);
  ctx.window.location.search = '?photo_id=7';
  ctx.rqRestoreFilters();
  assert.equal(calls, 2);
  ctx.window.location.search = '?filters=explicit';
  ctx.rqRestoreFilters();
  assert.equal(calls, 2);
});

test('missing or invalid chosen subjects require manual centering without using an unrelated animal', () => {
  const {ctx} = harness();
  ctx.reviewQueue.current = {id:1};
  ctx.rqItem(1).subject = 22;
  ctx.reviewQueue.subjects = [{id:11,box_x:.1,box_y:.1,box_w:.2,box_h:.2}];
  assert.equal(ctx.rqSubjectCenter(), null);
  ctx.reviewQueue.subjects.push({id:22,box_x:-.1,box_y:0,box_w:.5,box_h:.5});
  assert.equal(ctx.rqSubjectCenter(), null);
  ctx.rqItem(1).center = [.7,.3];
  assert.deepEqual([...ctx.rqSubjectCenter()], [.7,.3]);
});

test('review outlines only the selected animal and hides invalid or missing boxes', () => {
  const {ctx, element} = harness();
  ctx.rqOutlineSubject({id:22,box_x:.65,box_y:.1,box_w:.2,box_h:.3});
  const box = element('rqSubjectBox');
  assert.equal(box.hidden, false);
  assert.equal(box.style.left, '65%');
  assert.equal(box.style.height, '30%');
  ctx.rqOutlineSubject({id:22,box_x:.95,box_y:.1,box_w:.2,box_h:.3});
  assert.equal(box.hidden, true);
  ctx.rqOutlineSubject(undefined);
  assert.equal(box.hidden, true);
});

test('burst comparison uses a stored predecessor region and center only for matching evidence', () => {
  const {ctx} = harness();
  const prior = {subject: 10, generation: 'original', center: null};
  ctx.reviewQueue.session.items['7'] = prior;
  const inventory = {previous_photo_id: 7, previous_primary: 11, previous_generation: 'original',
    min_overlap: .35, previous_regions: [{id: 10, x: .6, y: .2, w: .2, h: .2},
      {id: 11, x: .1, y: .2, w: .2, h: .2}]};
  const compare = () => ctx.rqNeighborComparison(inventory, {box_x: .1, box_y: .2, box_w: .2, box_h: .2}, {});
  assert.match(compare(), /last selected region 10.*Possible subject switch/);
  prior.center = [.7, .3];
  assert.match(compare(), /last selected region 10.*continuity unknown/);
  inventory.previous_generation = 'replaced';
  assert.match(compare(), /primary region 11.*Boxes overlap/);
  inventory.previous_primary = null;
  assert.match(compare(), /no selected region.*continuity unknown/);
});
