const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const test = require('node:test');
const vm = require('node:vm');

function panel() {
  const requests = [];
  const picker = {value: 'import:12'};
  const ctx = vm.createContext({
    AbortController, setTimeout,
    document: {getElementById(id) { return id === 'syncPreviewScope' ? picker : {style: {}, dataset: {}}; }},
    checkPendingSync() {}, safeEventSource() {}, showToast() {},
    Vireo: {async confirm() { return true; }},
    async safeFetch(url, options) {
      if (options.body) {
        requests.push({url, body: JSON.parse(options.body)});
        return {job_id: 'test'};
      }
      if (url.startsWith('/api/sync/status')) return {pending_photo_count: 40000};
      requests.push({url});
      const first = url.includes('offset=0');
      return {
        photos: [{changes: [{id: first ? 2 : 4, type: 'rating'}, {id: first ? 3 : 5, type: 'flag'}]}],
        revision: 'snapshot', total_photos: 2, total_changes: 4, change_type_counts: {rating: 2, flag: 2},
        has_more: first, next_offset: first ? 1 : null,
      };
    },
  });
  for (const source of ['state', 'preview-load', 'preview-actions', 'run']) {
    vm.runInContext(readFileSync('vireo/static/sync-panel/' + source + '.js', 'utf8'), ctx);
  }
  Object.assign(ctx, {
    _syncModalOpen: true,
    _syncBeginPreviewLoad() { ctx._syncPreviewAbortController = new AbortController(); },
    _syncPopulateScopes() {}, renderSyncPreview() {}, _syncUpdatePreviewProgress() {},
    _syncFinishPreviewLoad() {}, closeSyncPreview() { ctx._syncModalOpen = false; },
    _syncRefreshPreviewAfterDiscard() {},
  });
  return {ctx, picker, requests};
}

test('each page and the checked writes stay inside the saved import', async () => {
  const {ctx, requests} = panel();
  await ctx._syncStartPreviewLoad();
  assert.equal(requests.length, 2);
  for (const request of requests) assert.match(request.url, /scope=import%3A12/);
  assert.match(requests[1].url, /revision=snapshot/);
  ctx.toggleSyncFilter('flag');
  await ctx.runVisibleSync();
  assert.deepEqual(requests[2], {url: '/api/jobs/sync', body: {
    change_ids: [2, 4], scope: 'import:12', revision: 'snapshot',
  }});
});

test('discarding a folder selection cannot use the library-wide discard', async () => {
  const {ctx, picker, requests} = panel();
  picker.value = 'folder:15';
  await ctx._syncStartPreviewLoad();
  await ctx.discardAllChanges();
  assert.deepEqual(requests[2], {url: '/api/sync/discard', body: {
    change_ids: [2, 3, 4, 5], scope: 'folder:15', revision: 'snapshot',
  }});
});

test('changing scope while a discard confirmation is open cancels that discard', async () => {
  const {ctx, picker, requests} = panel();
  await ctx._syncStartPreviewLoad();
  ctx.Vireo.confirm = async () => {
    picker.value = '';
    await ctx._syncStartPreviewLoad();
    return true;
  };
  await ctx.discardAllChanges();
  assert.equal(requests.filter(r => r.body).length, 0);
});
