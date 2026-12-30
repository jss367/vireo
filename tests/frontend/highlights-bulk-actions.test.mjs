import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness(safeFetch, isUnidentified = false) {
  const bucket = {species: 'Hawk', photos: [{id: 1}], has_more: true};
  const data = {buckets: isUnidentified ? [] : [bucket], unidentified: isUnidentified ? bucket : null};
  const state = {
    currentData: data, loadedHighlightsScope: 'folder_id=1', highlightsLoadSeq: 1,
    bucketRefetchSeq: {}, bucketRefetchDone: {}, bucketRefetchFailed: {},
  };
  let folderId = 1;
  const toasts = [];
  const context = vm.createContext({
    state,
    safeFetch,
    showToast: (message, kind) => toasts.push({message, kind}),
    highlightsScopeParams: () => new URLSearchParams({folder_id: folderId}),
    requestScopeParams: () => new URLSearchParams({folder_id: folderId}),
    appendHighlightFilterParams: () => {},
    readsLibraryView: () => false,
  });
  for (const file of ['render.js', 'species.js', 'ordering.js']) {
    const url = new URL('../../vireo/static/highlights/' + file, import.meta.url);
    vm.runInContext(moduleAsScript(readFileSync(url, 'utf8')), context);
  }
  return {
    bucket, state, toasts, getIds: () => isUnidentified ? context.unidPhotoIds() : context.bucketPhotoIds(bucket),
    refetch: () => context.refetchBucketFromZero(bucket, isUnidentified),
    getIdsFor: target => isUnidentified ? context.ensureFullBucketLoaded(target, null) : context.bucketPhotoIds(target),
    selectFolder: id => { folderId = id; },
    reload: () => {
      const url = new URL('../../vireo/static/highlights/loading.js', import.meta.url);
      vm.runInContext(moduleAsScript(readFileSync(url, 'utf8')), context);
      context.document = {getElementById: id => id === 'perRowSlider'
        ? {value: '20'} : {options: [{textContent: 'Folder'}], selectedIndex: 0}};
      context.render = () => {};
      context.VireoLoadingStatus = {create: () => ({start() {}, done() {}, fail() {}})};
      state.rejectedFromGrid = new Set();
      return context.loadHighlights();
    },
  };
}

function assertToldNothingChanged(toasts) {
  assert.equal(toasts.length, 1);
  assert.equal(toasts[0].kind, 'error');
  assert.match(toasts[0].message, /^Nothing was changed/);
}

test('changing folders during a bulk action drops the old page and cancels the action', async () => {
  let finishPage;
  const pendingPage = new Promise(resolve => { finishPage = resolve; });
  const requests = [];
  const {bucket, state, toasts, getIds, selectFolder} = harness(url => {
    requests.push(url);
    return pendingPage;
  });

  const action = getIds();
  assert.equal(requests.length, 1);
  selectFolder(2);
  const replacement = {species: 'Hawk', photos: [{id: 3}], has_more: false};
  state.currentData = {buckets: [replacement], unidentified: null};
  state.loadedHighlightsScope = 'folder_id=2';
  state.highlightsLoadSeq++;
  finishPage({photos: [{id: 2}], loaded_count: 2, has_more: true});

  assert.equal(await action, null);
  assert.equal(requests.length, 1);
  assert.deepEqual(bucket.photos, [{id: 1}]);
  assert.deepEqual(replacement.photos, [{id: 3}]);
  assertToldNothingChanged(toasts);
});

test('a pending scope change cannot start an action on the displayed bucket', async () => {
  const {bucket, toasts, getIds, selectFolder} = harness(() => assert.fail('unexpected page request'));
  bucket.has_more = false;

  selectFolder(2);

  assert.equal(await getIds(), null);
  assertToldNothingChanged(toasts);
});

test('a bulk action loads every page within the same folder', async () => {
  const {toasts, getIds} = harness(async url => {
    const params = new URL(url, 'http://localhost').searchParams;
    assert.equal(params.get('folder_id'), '1');
    const offset = Number(params.get('offset'));
    return {photos: [{id: offset + 1}], loaded_count: offset + 1, has_more: offset < 2};
  });

  assert.deepEqual(Array.from(await getIds()), [1, 2, 3]);
  assert.deepEqual(toasts, []);
});

test('a page that claims more photos but makes no progress ends the bulk action', async () => {
  const {toasts, getIds} = harness(async () => ({photos: [], loaded_count: 1, has_more: true}));

  assert.equal(await getIds(), null);
  assertToldNothingChanged(toasts);
});

for (const isUnidentified of [false, true]) {
  for (const refetchFirst of [false, true]) {
    test(`a ${isUnidentified ? 'unidentified' : 'species'} refetch invalidates pending pagination (${refetchFirst ? 'refetch' : 'page'} resolves first)`, async () => {
      const pending = [];
      const {bucket, getIds, refetch} = harness(url => new Promise(resolve => {
        pending.push({params: new URL(url, 'http://localhost').searchParams, resolve});
      }), isUnidentified);
      const action = getIds();
      const refresh = refetch();
      assert.equal(pending.length, 2);
      assert.equal(pending[0].params.get('offset'), '1');
      assert.equal(pending[1].params.get('offset'), '0');
      assert.equal(pending[0].params.get(isUnidentified ? 'section' : 'species'), isUnidentified ? '__unidentified__' : 'Hawk');
      assert.equal(pending[0].params.get(isUnidentified ? 'species' : 'section'), null);
      const finishRefresh = () => pending[1].resolve({photos: [{id: 2}], loaded_count: 1, has_more: true});
      if (refetchFirst) { finishRefresh(); assert.equal(await refresh, true); }
      pending[0].resolve({photos: [{id: 2}], loaded_count: 2, has_more: false});
      assert.equal(await action, null);
      if (!refetchFirst) { finishRefresh(); assert.equal(await refresh, true); }
      assert.deepEqual(Array.from(bucket.photos, photo => photo.id), [2]);
      assert.equal(bucket.loaded_count, 1);
      assert.equal(bucket.has_more, true);
      assert.equal(pending.length, 2);
    });
  }
}

test('refetching a different bucket does not invalidate pagination', async () => {
  let finishPage;
  const {getIds, state} = harness(() => new Promise(resolve => { finishPage = resolve; }));
  const action = getIds();
  state.bucketRefetchSeq.Owl = 1;
  finishPage({photos: [{id: 2}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await action), [1, 2]);
});

// A Pick/Unpick that fires refetchBucketFromZero before the user clicks
// Confirm/Change leaves the refetch in flight when pagination starts. Seq is
// bumped at the refetch's start, so pagination captures the already-bumped
// value and the equality check alone would still pass. The bulk action must
// cancel instead of returning the old client prefix combined with the newly
// reordered backend tail.
for (const isUnidentified of [false, true]) {
  test(`a ${isUnidentified ? 'unidentified' : 'species'} refetch in flight when pagination starts cancels the bulk action`, async () => {
    const pending = [];
    const {bucket, toasts, getIds, refetch} = harness(url => new Promise(resolve => {
      pending.push({params: new URL(url, 'http://localhost').searchParams, resolve});
    }), isUnidentified);
    const refresh = refetch();
    assert.equal(pending.length, 1);
    assert.equal(pending[0].params.get('offset'), '0');
    const action = getIds();
    // Pagination must bail immediately on the in-flight refetch, before
    // issuing its own /api/highlights/bucket request.
    assert.equal(pending.length, 1);
    assert.equal(await action, null);
    assertToldNothingChanged(toasts);
    pending[0].resolve({photos: [{id: 2}], loaded_count: 1, has_more: true});
    assert.equal(await refresh, true);
    assert.deepEqual(Array.from(bucket.photos, photo => photo.id), [2]);
  });
}

test('a settled refetch does not block later pagination', async () => {
  const pending = [];
  const {bucket, getIds, refetch} = harness(url => new Promise(resolve => {
    pending.push({params: new URL(url, 'http://localhost').searchParams, resolve});
  }));
  const refresh = refetch();
  assert.equal(pending.length, 1);
  // Refetch leaves has_more true so pagination still runs afterward.
  pending[0].resolve({photos: [{id: 9}], loaded_count: 1, has_more: true});
  assert.equal(await refresh, true);
  // Pagination now sees no refetch in flight and proceeds normally.
  const action = getIds();
  assert.equal(pending.length, 2);
  assert.equal(pending[1].params.get('offset'), '1');
  pending[1].resolve({photos: [{id: 10}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await action), [9, 10]);
  assert.deepEqual(Array.from(bucket.photos, photo => photo.id), [9, 10]);
});

// The Pick/Unpick's server mutation already applied before safeFetch rejects.
// target.photos still holds the pre-pick prefix while the backend's tail has
// been reordered; pagination must stay disabled for this bucket until a
// successful refetch or a full reload rebases it on the backend's new order.
test('a failed refetch keeps pagination disabled against the stale prefix', async () => {
  const pending = [];
  const {bucket, toasts, getIds, refetch} = harness(url => new Promise((resolve, reject) => {
    pending.push({params: new URL(url, 'http://localhost').searchParams, resolve, reject});
  }));
  const refresh = refetch();
  assert.equal(pending.length, 1);
  pending[0].reject(new Error('network'));
  await refresh.catch(() => {});
  // Even though no refetch is now outstanding, the bucket's loaded window is
  // stale against the reordered backend tail; the bulk action must cancel.
  const action = getIds();
  assert.equal(pending.length, 1);
  assert.equal(await action, null);
  assertToldNothingChanged(toasts);
  // target.photos was never overwritten by the failed refetch.
  assert.deepEqual(Array.from(bucket.photos, photo => photo.id), [1]);
  // A successful refetch replaces the prefix, so pagination may resume.
  const retry = refetch();
  assert.equal(pending.length, 2);
  pending[1].resolve({photos: [{id: 9}], loaded_count: 1, has_more: true});
  assert.equal(await retry, true);
  const resumed = getIds();
  assert.equal(pending.length, 3);
  assert.equal(pending[2].params.get('offset'), '1');
  pending[2].resolve({photos: [{id: 10}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await resumed), [9, 10]);
});

// A pick that triggers refetch A; a quick unpick before A resolves starts
// refetch B. B resolves first and writes target.photos. A is still pending
// (slow or hung). target already reflects the backend's current order, so
// pagination must not be stranded by A — the guard is based on the latest
// settled seq, not an outstanding count.
test('a hung older refetch does not block pagination after the newer one settles', async () => {
  const pending = [];
  const {bucket, getIds, refetch} = harness(url => new Promise(resolve => {
    pending.push({params: new URL(url, 'http://localhost').searchParams, resolve});
  }));
  const refreshA = refetch();
  const refreshB = refetch();
  assert.equal(pending.length, 2);
  // B (the newer refetch) resolves first and writes target.photos.
  pending[1].resolve({photos: [{id: 42}], loaded_count: 1, has_more: true});
  assert.equal(await refreshB, true);
  assert.deepEqual(Array.from(bucket.photos, photo => photo.id), [42]);
  // A is still pending (hung). Pagination must proceed against target.
  const action = getIds();
  assert.equal(pending.length, 3);
  assert.equal(pending[2].params.get('offset'), '1');
  pending[2].resolve({photos: [{id: 43}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await action), [42, 43]);
  // A finally resolves but its seq check short-circuits before mutating.
  pending[0].resolve({photos: [{id: 99}], loaded_count: 1, has_more: true});
  assert.equal(await refreshA, false);
  assert.deepEqual(Array.from(bucket.photos, photo => photo.id), [42, 43]);
});

function deferredHarness(isUnidentified = false) {
  const pending = [];
  const result = harness(url => new Promise((resolve, reject) => {
    pending.push({params: new URL(url, 'http://localhost').searchParams, resolve, reject});
  }), isUnidentified);
  return {...result, pending};
}

async function failRefetch(request, refresh, mode) {
  if (mode === 'reject') {
    const rejection = assert.rejects(refresh, /network/);
    request.reject(new Error('network'));
    await rejection;
  } else {
    request.resolve(mode === 'null' ? null : {photos: null});
    await refresh;
  }
}

for (const isUnidentified of [false, true]) {
  for (const mode of ['reject', 'null', 'malformed']) {
    test(`a ${isUnidentified ? 'unidentified' : 'species'} ${mode} refetch blocks stale IDs until a real retry succeeds`, async () => {
      const {bucket, pending, getIds, refetch} = deferredHarness(isUnidentified);
      const refresh = refetch();
      await failRefetch(pending[0], refresh, mode);
      const action = getIds();
      // The backend order is now [2, 1], while the client still holds [1].
      // If pagination is attempted, its offset-one tail repeats 1 and omits 2.
      if (pending.length > 1) pending[1].resolve({photos: [{id: 1}], loaded_count: 2, has_more: false});
      assert.equal(await action, null);
      assert.equal(pending.length, 1);
      assert.deepEqual(Array.from(bucket.photos, p => p.id), [1]);
      const retry = refetch();
      pending[1].resolve({photos: [{id: 2}], loaded_count: 1, has_more: true});
      assert.equal(await retry, true);
      const resumed = getIds();
      assert.equal(pending[2].params.get('offset'), '1');
      pending[2].resolve({photos: [{id: 1}], loaded_count: 2, has_more: false});
      assert.deepEqual(Array.from(await resumed), [2, 1]);
    });
  }

  test(`an older ${isUnidentified ? 'unidentified' : 'species'} rejection cannot invalidate a newer successful refetch`, async () => {
    const {pending, getIds, refetch} = deferredHarness(isUnidentified);
    const old = refetch();
    const latest = refetch();
    pending[1].resolve({photos: [{id: 2}], loaded_count: 1, has_more: true});
    assert.equal(await latest, true);
    await failRefetch(pending[0], old, 'reject');
    const action = getIds();
    if (pending.length > 2) pending[2].resolve({photos: [{id: 1}], loaded_count: 2, has_more: false});
    assert.deepEqual(Array.from(await action || []), [2, 1]);
  });

  test(`a newer failed ${isUnidentified ? 'unidentified' : 'species'} refetch cannot be rescued by an older successful response`, async () => {
    const {pending, getIds, refetch} = deferredHarness(isUnidentified);
    const old = refetch();
    const latest = refetch();
    await failRefetch(pending[1], latest, 'reject');
    pending[0].resolve({photos: [{id: 3}], loaded_count: 1, has_more: true});
    assert.equal(await old, false);
    assert.equal(await getIds(), null);
    assert.equal(pending.length, 2);
  });
}

test('a failed bucket does not disable pagination in another bucket', async () => {
  const {pending, getIds, state} = deferredHarness();
  state.bucketRefetchFailed.Owl = true;
  const action = getIds();
  assert.equal(pending.length, 1);
  pending[0].resolve({photos: [{id: 2}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await action), [1, 2]);
});

test('a full reload permits pagination after a failed refetch', async () => {
  const {pending, getIds, getIdsFor, refetch, reload, state} = deferredHarness();
  const refresh = refetch();
  await failRefetch(pending[0], refresh, 'reject');
  assert.equal(await getIds(), null);
  const replacement = {species: 'Hawk', photos: [{id: 2}], has_more: true};
  const loaded = reload();
  pending[1].resolve({buckets: [replacement], unidentified: null, folders: []});
  await loaded;
  assert.equal(state.bucketRefetchFailed.Hawk, undefined);
  // The old row reference is rejected; the replacement can paginate normally.
  assert.equal(await getIds(), null);
  const resumed = getIdsFor(replacement);
  assert.equal(pending[2].params.get('offset'), '1');
  pending[2].resolve({photos: [{id: 1}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await resumed), [2, 1]);
});

test('a null later refetch page cannot validate a partially refreshed window', async () => {
  const pending = [];
  let secondRequested;
  const secondRequest = new Promise(resolve => { secondRequested = resolve; });
  const {bucket, getIds, refetch} = harness(() => new Promise(resolve => {
    pending.push({resolve});
    if (pending.length === 2) secondRequested();
  }));
  bucket.photos = Array.from({length: 501}, (_, id) => ({id: id + 1}));
  const refresh = refetch();
  pending[0].resolve({photos: Array.from({length: 500}, (_, id) => ({id: id + 2})), has_more: true});
  await secondRequest;
  assert.equal(pending.length, 2);
  pending[1].resolve(null);
  await refresh;
  const action = getIds();
  if (pending.length > 2) pending[2].resolve({photos: [{id: 1}], loaded_count: 502, has_more: false});
  assert.equal(await action, null);
  assert.equal(pending.length, 2);
  assert.equal(bucket.photos.length, 501);
  assert.equal(bucket.photos[0].id, 1);
});

// A Pick that triggers refetchBucketFromZero for Hawk; before its /bucket
// request resolves, the user changes scope and the full reload completes with
// a fresh Hawk bucket. The reload rebases every bucket on the backend's
// current order, so the still-pending (or hung) refetch no longer governs
// pagination — the newly loaded bucket must accept Load more and bulk
// Confirm/Change immediately, not wait for the obsolete request to settle.
test('a hung older refetch does not block pagination after a full reload', async () => {
  const {bucket, pending, getIdsFor, refetch, reload, state} = deferredHarness();
  const old = refetch();
  assert.equal(pending.length, 1);
  const replacement = {species: 'Hawk', photos: [{id: 2}], has_more: true};
  const loaded = reload();
  pending[1].resolve({buckets: [replacement], unidentified: null, folders: []});
  await loaded;
  // The reload cleared the Hawk failure flag and marked the pending refetch
  // as settled, so pagination on the newly loaded bucket proceeds immediately
  // even though the old /bucket response hasn't arrived.
  assert.equal(state.bucketRefetchFailed.Hawk, undefined);
  const action = getIdsFor(replacement);
  assert.equal(pending[2].params.get('offset'), '1');
  pending[2].resolve({photos: [{id: 1}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await action || []), [2, 1]);
  // The old refetch eventually resolves and writes to its captured (now
  // orphaned) bucket target, but the replacement the user sees is untouched.
  pending[0].resolve({photos: [{id: 99}], loaded_count: 1, has_more: true});
  await old;
  assert.deepEqual(Array.from(replacement.photos, p => p.id), [2, 1]);
  assert.deepEqual(Array.from(bucket.photos, p => p.id), [99]);
});

test('an old refetch rejection cannot invalidate a completed full reload', async () => {
  const {pending, getIdsFor, refetch, reload} = deferredHarness();
  const old = refetch();
  const replacement = {species: 'Hawk', photos: [{id: 2}], has_more: true};
  const loaded = reload();
  pending[1].resolve({buckets: [replacement], unidentified: null, folders: []});
  await loaded;
  await failRefetch(pending[0], old, 'reject');
  const action = getIdsFor(replacement);
  if (pending.length > 2) pending[2].resolve({photos: [{id: 1}], loaded_count: 2, has_more: false});
  assert.deepEqual(Array.from(await action || []), [2, 1]);
});

for (const isUnidentified of [false, true]) {
  for (const outcome of ['pending', 'success', 'reject', 'null']) {
    test(`a reload issued before a ${isUnidentified ? 'unidentified' : 'species'} refetch cannot rebase its ${outcome} result`, async () => {
      const {pending, getIdsFor, refetch, reload, state} = deferredHarness(isUnidentified);
      const loaded = reload();
      const refresh = refetch();
      if (outcome === 'success') {
        pending[1].resolve({photos: [{id: 2}], loaded_count: 1, has_more: true});
        await refresh;
      } else if (outcome !== 'pending') {
        await failRefetch(pending[1], refresh, outcome);
      }
      const stale = {species: 'Hawk', photos: [{id: 1}], has_more: true};
      const staleData = {buckets: isUnidentified ? [] : [stale], unidentified: isUnidentified ? stale : null, folders: []};
      pending[0].resolve(staleData);
      // All responses are controlled promises; drain their continuations before
      // checking that the stale reload was discarded and a fresh one requested.
      await new Promise(setImmediate);
      assert.notEqual(state.currentData, staleData);
      assert.equal(pending.length, 3);
      assert.equal(pending[2].params.has('limit_per_bucket'), true);
      const fresh = {species: 'Hawk', photos: [{id: 2}], has_more: true};
      pending[2].resolve({buckets: isUnidentified ? [] : [fresh], unidentified: isUnidentified ? fresh : null, folders: []});
      await loaded;
      const action = getIdsFor(fresh);
      assert.equal(pending[3].params.get('offset'), '1');
      pending[3].resolve({photos: [{id: 1}], loaded_count: 2, has_more: false});
      assert.deepEqual(Array.from(await action), [2, 1]);
      if (outcome === 'pending') {
        pending[1].resolve({photos: [{id: 99}], loaded_count: 1, has_more: true});
        await refresh;
      }
      assert.deepEqual(Array.from(fresh.photos, p => p.id), [2, 1]);
    });
  }
}

// A row of photos between two species is not the unidentified section: its
// pages are asked for under the row's own key, or a bulk label would load
// another row's photos.
test('a row of undecided photos loads its pages under its own key', async () => {
  const requested = [];
  const {state, toasts, getIdsFor} = harness(async url => {
    const params = new URL(url, 'http://localhost').searchParams;
    requested.push([params.get('section'), params.get('species')]);
    return {photos: [{id: 2}], loaded_count: 2, has_more: false, avg_confidence: 0.8};
  }, true);
  const pair = {key: '__pair__:Hawk|Owl', kind: 'pair', options: ['Hawk', 'Owl'], photos: [{id: 1}], has_more: true};
  state.currentData = {buckets: [], undecided: [pair], unidentified: null};

  assert.deepEqual(Array.from(await getIdsFor(pair)), [1, 2]);
  // The key travels as `section`, never as a species name.
  assert.deepEqual(requested, [['__pair__:Hawk|Owl', null]]);
  // The header's number follows the server's row.
  assert.equal(pair.avg_confidence, 0.8);
  assert.deepEqual(toasts, []);
});

test('Highlights presets set eligibility independently of the Library scope and photo count', () => {
  const fields = new Map();
  const listeners = {};
  function element(id) {
    if (!fields.has(id)) fields.set(id, {
      value:'',checked:false, setAttribute() {},
      addEventListener: (name,fn) => {listeners[id + name] = fn;},
    });
    return fields.get(id);
  }
  element('speciesPreset').selectedOptions = [{text:'Life List'}];
  const scope = {saved_id:87};
  const context = vm.createContext({
    URLSearchParams, location:{search:'?preset=life'}, document:{getElementById:element},
    readsLibraryView:()=>true, libraryScope:()=>scope,
  });
  for (const file of ['views.js','scope.js']) {
    const url = new URL('../../vireo/static/highlights/' + file, import.meta.url);
    vm.runInContext(moduleAsScript(readFileSync(url, 'utf8')), context);
  }
  let loads = 0;
  context.bindSpeciesViews(()=>loads++);
  const params = () => context.requestScopeParams();
  assert.equal(params().get('species_only'),'1');
  assert.equal(params().get('confirmation'),'confirmed');
  assert.equal(element('perRowSlider').value,'1');
  element('perRowSlider').value = '5';
  listeners.perRowSliderchange();
  assert.equal(params().get('species_only'),'1');
  for (const [preset,key,value] of [
    ['portfolio','chosen_only','1'],['unknown','confirmation','unconfirmed'],['highlights','confirmation','all'],
  ]) {
    element('speciesPreset').value = preset;
    listeners.speciesPresetchange();
    assert.equal(params().get(key),value);
    assert.equal(params().has('species_only'),false);
    assert.equal(params().get('library_view'),JSON.stringify(scope));
    assert.equal(params().has('hide_unidentified'),preset === 'portfolio');
  }
  assert.equal(loads,3);
});

function speciesExportHarness(limit, fetch) {
  const slider = {value:String(limit)};
  const assigned = [];
  const messages = [];
  const saved = new Map();
  const params = {scope:'workspace',confirmation:'confirmed',species_only:'1'};
  const data = {catalog:'birds',buckets:[
    {species:'Heron', photos:[{id:2}, {id:1}], has_more:true},
    {species:'Egret', photos:[{id:2}]},
  ]};
  const context = vm.createContext({
    state:{currentData:data, loadedHighlightsScope:new URLSearchParams(params).toString(),
      expandedBuckets:new Set(['Heron']), highlightsLoadSeq:1},
    document:{getElementById:id => id === 'perRowSlider' ? slider : {}},
    location:{assign:url => assigned.push(url)}, safeFetch:fetch, crypto:{randomUUID:() => 'handoff'},
    sessionStorage:{setItem:(k,v)=>saved.set(k,v), getItem:k=>saved.get(k), removeItem:k=>saved.delete(k)},
    highlightsScopeParams:() => new URLSearchParams(params), speciesLibraryParams:() => new URLSearchParams(),
    showToast:message => messages.push(message),
  });
  for (const file of ['cards.js','ordering.js','save.js']) {
    const url = new URL('../../vireo/static/highlights/' + file, import.meta.url);
    vm.runInContext(moduleAsScript(readFileSync(url,'utf8')),context);
  }
  const boot = readFileSync(new URL('../../vireo/static/library/boot.js', import.meta.url),'utf8');
  vm.runInContext(boot.slice(boot.indexOf('async function reviewSpeciesExport()'),boot.indexOf('async function start()')),context);
  const reviews = [];
  Object.assign(context, {catalog:{catalog:data.catalog}, ready:true, query:new URLSearchParams({species_export:'handoff'}),
    previewAction:(action,ids)=>reviews.push([action,Array.from(ids)])});
  return {context, assigned, messages, reviews, saved, slider};
}

test('Highlights export sends one unique photo even after expanding a row and opens a single Library review', async () => {
  const {context,assigned,reviews} = speciesExportHarness(1, async url => {
    const query = new URL(url,'http://localhost').searchParams;
    assert.equal(query.get('species_only'),'1');
    assert.equal(query.get('view'),'selection');
    assert.equal(query.get('per_species'),'1');
    return {catalog:'birds',photo_ids:[2]};
  });
  await context.exportSpeciesPhotos();
  assert.deepEqual(assigned,['/library?species_export=handoff']);
  await context.reviewSpeciesExport();
  await assert.rejects(context.reviewSpeciesExport(), /unavailable/);
  assert.deepEqual(reviews,[['export',[2]]]);
});

test('All includes later pages even if the photographer never expanded them', async () => {
  const {context,reviews} = speciesExportHarness(21, async url => {
    assert.equal(new URL(url,'http://localhost').searchParams.get('per_species'),'0');
    return {catalog:'birds',photo_ids:[2,1,3,4]};
  });
  await context.exportSpeciesPhotos();
  await context.reviewSpeciesExport();
  assert.deepEqual(reviews,[['export',[2,1,3,4]]]);
});

test('A loaded prefix of burst mates loads the rest of the row before export compares counts', async () => {
  const {context,assigned,reviews} = speciesExportHarness(3, async () => ({catalog:'birds',photo_ids:[2,6,7]}));
  const heron = context.state.currentData.buckets[0];
  heron.photos = [{id:2}, {id:5, burst_mate:true}];
  const loads = [];
  context.loadMoreSection = async (row, isOther) => {
    loads.push([row.species, isOther]);
    row.photos = row.photos.concat([{id:6}, {id:7}]);
    row.has_more = false;
    return true;
  };
  await context.exportSpeciesPhotos();
  assert.deepEqual(loads,[['Heron',false]]);
  assert.deepEqual(assigned,['/library?species_export=handoff']);
  await context.reviewSpeciesExport();
  assert.deepEqual(reviews,[['export',[2,6,7]]]);
});

test('Changed leaders, limits, or catalogs cancel export and an empty handoff cannot expand to the whole view', async () => {
  for (const response of [{catalog:'birds',photo_ids:[1]}, {catalog:'another',photo_ids:[2]}, {catalog:'birds',photo_ids:[]}]) {
    const {context,assigned,messages} = speciesExportHarness(1,async () => response);
    await context.exportSpeciesPhotos();
    assert.deepEqual(assigned,[]);
    assert.match(messages[0],/changed/);
  }
  const {context,assigned,reviews,slider,saved} = speciesExportHarness(1, async () => {
    slider.value = '5';
    return {catalog:'birds',photo_ids:[2]};
  });
  await context.exportSpeciesPhotos();
  assert.deepEqual(assigned,[]);
  saved.set('vireo.species.export',JSON.stringify({catalog:'birds',key:'handoff',photo_ids:[]}));
  await assert.rejects(context.reviewSpeciesExport(),/unavailable/);
  assert.deepEqual(reviews,[]);
});

test('Website defaults to shared counts and restores independent limits for old and new sites', () => {
  const fields = {};
  const field = id => fields[id] ??= {dataset:{}, checked:true, value:'', type:'checkbox'};
  field('publishSpeciesPreset').type = 'select-one';
  for (const id of ['publishSpeciesCount','publishGalleryCount']) {
    Object.assign(field(id), {type:'select-one', options:['1','3','5','12','0'].map(value=>({value})),
      add(option) { this.options.push(option); }});
  }
  const context = vm.createContext({document:{getElementById:field}, Option:class {
    constructor(text,value) { this.text = text; this.value = value; }
  }});
  for (const file of ['source.js','publish.js']) {
    const url = new URL('../../vireo/static/website/' + file, import.meta.url);
    vm.runInContext(moduleAsScript(readFileSync(url,'utf8')),context);
  }
  context.restoreOptions({include_life_list:true, photos_per_species:1, limit_per_bucket:12});
  context.updateSpeciesControls();
  const legacy = context.publishRequestOptions();
  assert.equal(legacy.species_preset,undefined);
  assert.equal(legacy.photos_per_species,1);
  assert.equal(legacy.limit_per_bucket,12);
  assert.equal(field('publishCountRow').hidden,true);
  context.restoreOptions({species_preset:'life',photos_per_species:3,include_life_list:false,include_highlights:true});
  context.updateSpeciesControls();
  const site = context.publishRequestOptions();
  assert.equal(site.species_preset,'life');
  assert.equal(site.photos_per_species,3);
  assert.equal(site.limit_per_bucket,3);
  assert.equal(field('publishCountRow').hidden,false);
  assert.equal(field('publishLocations').disabled,true);
  context.restoreOptions({species_preset:'life',photos_per_species:1,limit_per_bucket:3,include_life_list:true,include_highlights:true});
  context.updateSpeciesControls();
  assert.equal(field('publishSeparate').checked,true);
  assert.equal(field('publishGalleryRow').hidden,false);
  assert.equal(context.publishRequestOptions().limit_per_bucket,3);
  field('publishSeparate').checked = false;
  context.updateSpeciesControls();
  assert.equal(context.publishRequestOptions().limit_per_bucket,1);
  context.restoreOptions({species_preset:'highlights',photos_per_species:1,limit_per_bucket:7,
    include_life_list:false,include_highlights:true});
  context.updateSpeciesControls();
  assert.equal(field('publishCountRow').hidden,true);
  assert.equal(field('publishGalleryRow').hidden,false);
  assert.equal(field('publishGalleryCount').options.at(-1).value,'7');
  assert.equal(context.publishRequestOptions().limit_per_bucket,7);
  context.restoreOptions({species_preset:'unknown',photos_per_species:0});
  context.updateSpeciesControls();
  assert.equal(context.publishRequestOptions().photos_per_species,0);
  assert.equal(field('publishLifeList').disabled,true);
  assert.equal(field('publishLifeList').checked,false);
});
