// Pipeline Review's Folder/Collection scope hides photos but keeps the saved
// review editable. This loads every Pipeline Review module (except boot.js,
// which starts requests) into one context, then drives every entry point that
// can turn a photo ID into a write target with the ID of a photo the scope
// hides. No request may name it.
//
// The files are ES modules. Each one's body runs as a script, as
// tests/frontend/module-source.mjs does: its imports are dropped (the shared
// context holds every file's declarations) and its `export` keywords removed.
// shared.js runs first, against the `window` stub below, so the page reaches
// the navbar and lightbox through its real forwarders; state.js runs next.
//
// A new entry point that skips the scope guard in scope.js fails here, not
// one Codex review round later.
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');

function moduleAsScript(source) {
  return source
    .replace(/^export \{[^}]*\} from '[^']+';\n/gm, '')
    .replace(/^import\s[^;]*?\sfrom\s+'[^']+';\n/gm, '')
    .replace(/(^|\*\/ )export (?=(?:async\s+)?function|const |let |var |class )/gm, '$1');
}

const FIRST = ['shared.js', 'state.js'];
const scripts = FIRST.concat(
  fs.readdirSync('vireo/static/pipeline-review')
    .filter(name => name.endsWith('.js') && name !== 'boot.js' && !FIRST.includes(name)).sort(),
).map(name => 'vireo/static/pipeline-review/' + name);
assert(scripts.length > 10, 'Pipeline Review modules must exist');
// shared.js re-exports the shared burst key resolver the inspector uses.
scripts.push('vireo/static/burst-review/keyboard.js');

const IN_SCOPE = 1;
const HIDDEN = 2;

function classList(initial) {
  const set = new Set(initial || []);
  return {
    add: c => set.add(c), remove: c => set.delete(c),
    contains: c => set.has(c), toggle: c => (set.has(c) ? set.delete(c) : set.add(c)),
  };
}

function makePage() {
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) {
      elements.set(id, {
        id, innerHTML: '', textContent: '', value: '', style: {}, dataset: {},
        classList: classList(), focus() {}, setAttribute() {}, appendChild() {},
        querySelector: () => null, querySelectorAll: () => [],
      });
    }
    return elements.get(id);
  };
  const listeners = {};
  const lightboxReadOnlyCalls = [];
  const lightboxSession = {_photoId: null, requestedPhotoId() { return this._photoId; }};
  const location = {href: '/pipeline/review'};
  const requests = [];
  const toasts = [];
  const lightboxOpens = [];
  // The shared globals the page's shared.js reads.
  const windowStub = {
    location,
    setLightboxReadOnlyMode: (readOnly, message) => {
      lightboxReadOnlyCalls.push({readOnly: readOnly, message: message});
    },
    vireoLightboxSession: lightboxSession,
    escapeHtml: s => String(s == null ? '' : s),
    escapeAttr: s => String(s == null ? '' : s),
    // Minimal stand-in for the real helper in vireo-utils.js (which the
    // template loads from the shared navbar). Pipeline Review's search path
    // only needs case-insensitive substring matching against a token list.
    VireoTextSearch: {
      matchesFields(fields, query) {
        if (!query) return true;
        const parts = String(query).trim().split(/\s+/).filter(Boolean);
        const values = (Array.isArray(fields) ? fields : [fields])
          .filter(v => v != null)
          .map(v => String(v).toLowerCase());
        return parts.every(token =>
          values.some(value => value.indexOf(String(token).toLowerCase()) !== -1));
      },
      readOptions: () => ({matchCase: false, wholeWord: false}),
      toggle() {}, renderOptions() {},
    },
    // The navbar's shortcut matcher and defaults (keymap.js, shortcuts/labels.js).
    vireoShortcutDefaults: () => ({flag: 'p', reject: 'x', unflag: 'u'}),
    matchesShortcut: (e, k) => !!k && !e.metaKey && !e.ctrlKey && !e.altKey && !e.shiftKey &&
      e.key.toLowerCase() === k,
    showToast: (msg, kind) => toasts.push([msg, kind]),
    openLightbox: (...args) => lightboxOpens.push(args),
    safeFetch: async (url, opts) => {
      const method = (opts && opts.method) || 'GET';
      const body = opts && opts.body ? JSON.parse(opts.body) : null;
      requests.push({url, method, body});
      if (url === '/api/collections') return [];
      if (url === '/api/pipeline/group/state') {
        const photos = {};
        (body.photo_ids || []).forEach(id => { photos[id] = {flag: 'none'}; });
        return {photos};
      }
      return {ok: true};
    },
  };
  const ctx = vm.createContext({
    console, setTimeout: fn => { fn(); return 0; }, clearTimeout() {},
    HTMLElement: class {},
    window: windowStub,
    location,
    document: {
      getElementById: element,
      querySelector: () => null, querySelectorAll: () => [],
      addEventListener(type, fn) { listeners[type] = fn; }, removeEventListener() {},
      createElement: () => element('created-' + Math.random()),
    },
    localStorage: {getItem: () => null, setItem() {}},
    sessionStorage: {getItem: () => null, setItem() {}},
    navigator: {clipboard: {writeText: async () => {}}},
  });
  for (const file of scripts) {
    vm.runInContext(moduleAsScript(fs.readFileSync(file, 'utf8')), ctx, {filename: file});
  }
  // The grid renderer needs the full page DOM; these checks are about which
  // requests go out, so stub the redraws.
  ctx.renderResults = () => {};
  ctx.updateSummaryBar = () => {};
  ctx.renderGroupModal = () => {};
  ctx.grmSyncZoneCards = () => {};
  // The shared navbar's native-menu resolver (navbar-shared-helpers.js) asks
  // the page for its selection through getActiveSelection().
  windowStub.nativeMenuActivePhotoIds = () => ctx.getActiveSelection();

  vm.runInContext(`
    state.pipelineResults = {
      source: 'cache',
      photos: [
        {id: 1, filename: 'a.jpg', label: 'REVIEW', flag: 'none', rating: 0},
        {id: 2, filename: 'b.jpg', label: 'REVIEW', flag: 'none', rating: 0},
        {id: 3, filename: 'c.jpg', label: 'REVIEW', flag: 'none', rating: 0},
      ],
      encounters: [{
        photo_ids: [1, 2, 3], photo_count: 3, burst_count: 0, bursts: [],
        species: ['Owl'],
        trace: [{decision: 'kept', dt_seconds: 1, score: 0.5},
                {decision: 'kept', dt_seconds: 1, score: 0.5}],
      }],
      summary: {total_photos: 3},
    };
    state.reviewScopeMode = 'folder';
    state.reviewScopeFolderId = 'f1';
    state.reviewScopeRegrouped = false;
    state.reviewScopePhotoIds = new Set([${IN_SCOPE}]);
    state.reviewScopeTotal = 1;
  `, ctx);
  return {ctx, requests, toasts, lightboxOpens, lightboxReadOnlyCalls,
          lightboxSession, element, location, listeners};
}

function run(ctx, code) { return vm.runInContext(code, ctx); }

function namesHidden(req) {
  const text = req.url + ' ' + JSON.stringify(req.body);
  return new RegExp('(^|\\D)' + HIDDEN + '(\\D|$)').test(text);
}

function writes(requests) {
  return requests.filter(r => r.method !== 'GET');
}

async function settle() {
  for (let i = 0; i < 5; i++) await new Promise(resolve => setImmediate(resolve));
}

async function hiddenPhotoIsNeverAWriteTarget() {
  const {ctx, requests, lightboxOpens, element, location} = makePage();

  // Selection sources the native Photo menu reads.
  run(ctx, `state.pipelineReviewContextPhotoIds = [${HIDDEN}]`);
  assert.deepEqual(Array.from(ctx.getActiveSelection()), []);
  run(ctx, `window._vireoNativeMenuPhotoIdsOverride = [${HIDDEN}, ${IN_SCOPE}]`);
  assert.deepEqual(Array.from(ctx.getActiveSelection()), [IN_SCOPE]);
  run(ctx, `window._vireoNativeMenuPhotoIdsOverride = null; state.inspectPhotoId = ${HIDDEN}`);
  assert.deepEqual(Array.from(ctx.getActiveSelection()), [],
    'a stale inspectPhotoId must not become the native menu target');

  // Native menu commands that resolve through that selection.
  run(ctx, `state.pipelineReviewContextPhotoIds = [${HIDDEN}]; state.inspectPhotoId = null`);
  await ctx.batchSetRating(4);
  await ctx.batchSetFlag('rejected');
  await ctx.addToCollection();
  ctx.batchAddKeyword();
  assert(!element('pipelineKeywordModal').classList.contains('open'));
  assert(!element('pipelineCollectionModal').classList.contains('open'));

  // The inspector: opening it (card click, filmstrip, trace link) and its
  // P/X shortcuts on a stale inspectPhotoId.
  ctx.openInspect(HIDDEN);
  assert.equal(run(ctx, 'state.inspectPhotoId'), null);
  assert(!element('inspectOverlay').classList.contains('open'));
  run(ctx, `state.inspectPhotoId = ${HIDDEN}`);
  ctx.inspectKeyHandler({key: 'x', target: {tagName: 'DIV'}, preventDefault() {}, stopPropagation() {}});
  run(ctx, 'state.inspectPhotoId = null');

  // Algorithm trace links render no openInspect action for the hidden photo.
  run(ctx, 'state.focusedEncounterIdx = 0');
  ctx.renderAlgorithmTrace();
  assert(element('algorithmTrace').innerHTML.includes('data-pr-click="openInspect" data-pr-photo="' + IN_SCOPE + '"'));
  assert(!element('algorithmTrace').innerHTML.includes('data-pr-click="openInspect" data-pr-photo="' + HIDDEN + '"'));

  // Direct writers, as the shared lightbox and native menu call them.
  assert.equal(await ctx.setPipelineReviewFlag(HIDDEN, 'flagged'), false);
  assert.equal(await ctx.setRatingFor(HIDDEN, 3), false);
  assert.equal(await ctx.setWildlifeExcludedFor(HIDDEN, true), false);
  await ctx.detachPhoto(0, null, HIDDEN);
  await ctx.setPipelineReviewGroupFlag(
    {key: 'encounter:0', noun: 'encounter', photoIds: [IN_SCOPE, HIDDEN]}, 'rejected');

  // Organization dialogs whose photos left scope while they were open.
  run(ctx, `pipelineReviewKeywordPhotoIds = [${HIDDEN}]`);
  element('pipelineKeywordInput').value = 'tag';
  await ctx.confirmPipelineKeyword();
  run(ctx, `pipelineReviewCollectionPhotoIds = [${HIDDEN}]; pipelineReviewSelectedCollectionId = 9`);
  element('pipelineCollectionNewName').value = '';
  await ctx.confirmPipelineCollection();

  // Lightbox and editor.
  assert.equal(ctx.openPipelineLightbox(HIDDEN), false);
  assert.equal(lightboxOpens.length, 0);
  assert.equal(ctx.pipelineReviewLightboxOptions(HIDDEN).readOnly, true,
    'Find Similar must open a hidden photo read-only');
  assert.equal(ctx.openPipelinePhotoEditor(HIDDEN), false);
  assert.equal(location.href, '/pipeline/review');

  // Every enabled action of a context menu built for the hidden photo.
  const items = ctx.buildPipelinePhotoContextMenu([HIDDEN], HIDDEN, false);
  for (const item of items) {
    if (item.chips) item.chips.forEach(chip => !chip.disabled && chip.onClick());
    else if (item.onClick && !item.disabled) await item.onClick();
  }

  await settle();
  const leaked = requests.filter(namesHidden);
  assert.deepEqual(leaked, [], 'requests named the hidden photo: ' + JSON.stringify(leaked));
  // The only write that went out is the group reject, narrowed to the
  // in-scope photo.
  assert.deepEqual(writes(requests).map(r => r.url),
    ['/api/pipeline/group/state', '/api/batch/flag']);
  assert.deepEqual(writes(requests)[1].body.photo_ids, [IN_SCOPE]);
}

async function inScopePhotosStayWritable() {
  const {ctx, requests} = makePage();
  run(ctx, `state.pipelineReviewContextPhotoIds = [${IN_SCOPE}]`);
  assert.deepEqual(Array.from(ctx.getActiveSelection()), [IN_SCOPE]);
  await ctx.setPipelineReviewFlag(IN_SCOPE, 'flagged');
  await ctx.setRatingFor(IN_SCOPE, 2);
  ctx.openInspect(IN_SCOPE);
  assert.equal(run(ctx, 'state.inspectPhotoId'), IN_SCOPE);
  await settle();
  assert.deepEqual(writes(requests).map(r => r.url),
    ['/api/photos/' + IN_SCOPE + '/flag', '/api/batch/rating']);
}

async function groupReviewStillEditsTheWholeBurst() {
  // Group Review deliberately shows and edits the whole burst, including
  // members outside the scope.
  const {ctx, requests, element} = makePage();
  element('grmOverlay').classList.add('open');
  run(ctx, `grmState.items = [{id: ${IN_SCOPE}}, {id: ${HIDDEN}}];
            grmState.selectedIds = new Set([${HIDDEN}]); grmState.selected = ${HIDDEN};`);
  run(ctx, `window._vireoNativeMenuPhotoIdsOverride = [${HIDDEN}]`);
  assert.deepEqual(Array.from(ctx.getActiveSelection()), [HIDDEN]);
  run(ctx, 'window._vireoNativeMenuPhotoIdsOverride = null');
  const staged = await ctx.setPipelineReviewFlag(HIDDEN, 'rejected');
  assert.equal(staged && staged.provisional, true);
  assert(run(ctx, `grmState.rejects.has(${HIDDEN})`));
  await ctx.setPipelineReviewRating([HIDDEN], 5);
  await settle();
  assert.deepEqual(writes(requests).map(r => [r.url, r.body.photo_ids]),
    [['/api/batch/rating', [HIDDEN]]]);
}

async function allReviewedPhotosIsUnfiltered() {
  const {ctx, requests} = makePage();
  run(ctx, "state.reviewScopeMode = 'cache'; state.reviewScopePhotoIds = null;");
  await ctx.setPipelineReviewFlag(HIDDEN, 'flagged');
  await settle();
  assert.deepEqual(writes(requests).map(r => r.url), ['/api/photos/' + HIDDEN + '/flag']);
}

async function membershipRefreshDropsTheInspectedPhoto() {
  const {ctx, element} = makePage();
  run(ctx, `state.reviewScopeMode = 'collection'; state.reviewScopeCollectionId = 'c1';
            state.reviewScopePhotoIds = new Set([${IN_SCOPE}, ${HIDDEN}]);
            state.pipelineReviewContextPhotoIds = [${HIDDEN}];`);
  ctx.openInspect(HIDDEN);
  assert.equal(run(ctx, 'state.inspectPhotoId'), HIDDEN);
  ctx.window.safeFetch = async () => ({photo_ids: [IN_SCOPE]});
  ctx.maybeRefreshCollectionScopeMembership();
  await settle();
  assert.equal(run(ctx, 'state.inspectPhotoId'), null);
  assert(!element('inspectOverlay').classList.contains('open'));
  assert.deepEqual(Array.from(run(ctx, 'state.pipelineReviewContextPhotoIds')), []);
}

async function staleMembershipRefreshIsDropped() {
  // A refresh that started before a scope load (cache and back to the same
  // collection) must not overwrite the membership that load brought back.
  const {ctx} = makePage();
  run(ctx, `state.reviewScopeMode = 'collection'; state.reviewScopeCollectionId = 'c1';
            state.reviewScopePhotoIds = new Set([${IN_SCOPE}, ${HIDDEN}]);`);
  let answerRefresh;
  ctx.window.safeFetch = () => new Promise(resolve => { answerRefresh = resolve; });
  ctx.maybeRefreshCollectionScopeMembership();
  // The newer scope load lands first.
  run(ctx, `++state.reviewScopeMembershipSeq; state.reviewScopePhotoIds = new Set([${IN_SCOPE}]);`);
  answerRefresh({photo_ids: [IN_SCOPE, HIDDEN, 3]});
  await settle();
  assert.deepEqual(Array.from(run(ctx, 'state.reviewScopePhotoIds')), [IN_SCOPE]);
}

async function membershipRefreshReconcilesTheOpenLightbox() {
  // A photo rated in the lightbox can leave a smart collection; the lightbox
  // itself keeps the (now hidden) photo on screen. reconcileReviewScopeTargets
  // must refresh _lbReadOnly against the current lightbox photo so shared
  // actions such as lightboxDelete stop writing.
  const {ctx, element, lightboxReadOnlyCalls, lightboxSession} = makePage();
  run(ctx, `state.reviewScopeMode = 'collection'; state.reviewScopeCollectionId = 'c1';
            state.reviewScopePhotoIds = new Set([${IN_SCOPE}, ${HIDDEN}]);`);
  element('lightboxOverlay').classList.add('active');
  lightboxSession._photoId = HIDDEN;
  ctx.window.safeFetch = async () => ({photo_ids: [IN_SCOPE]});
  ctx.maybeRefreshCollectionScopeMembership();
  await settle();
  const last = lightboxReadOnlyCalls[lightboxReadOnlyCalls.length - 1];
  assert(last && last.readOnly === true,
    'lightbox must flip to read-only when its current photo leaves the scope');
  assert(/outside the selected collection/i.test(last.message || ''),
    'read-only message must explain the scope mismatch, got: ' + last.message);
}

function arrowNavigationUsesPerPhotoReadOnly() {
  // The lightbox's arrow-navigation re-evaluates the getLightboxOpenOptions
  // page hook for each new photo (not just the first one Find Similar opens).
  // Verify that the function pipeline-review registers as that hook computes
  // readOnly per-photo, since the lightbox-level test lives in e2e.
  const {ctx} = makePage();
  // boot.js registers the hook; the harness skips boot.js so expose it here.
  run(ctx, 'window.getLightboxOpenOptions = pipelineReviewLightboxOptions;');
  run(ctx, `state.reviewScopeMode = 'folder'; state.reviewScopeFolderId = 'f1';
            state.reviewScopePhotoIds = new Set([${IN_SCOPE}]); state.reviewScopeRegrouped = false;`);
  const inScopeOpts = ctx.window.getLightboxOpenOptions(IN_SCOPE);
  assert.equal(inScopeOpts.readOnly, false,
    'in-scope photo must open editable');
  const hiddenOpts = ctx.window.getLightboxOpenOptions(HIDDEN);
  assert.equal(hiddenOpts.readOnly, true,
    'out-of-scope photo must open read-only on arrow navigation too');
  assert(/outside the selected folder/i.test(hiddenOpts.readOnlyMessage || ''),
    'out-of-scope read-only message must name the folder scope, got: '
      + hiddenOpts.readOnlyMessage);
}

async function deletedPhotoLeavesTheFolderScope() {
  // Folder membership is never re-fetched from this page, so a photo deleted
  // from the lightbox must leave the scope set and its total locally.
  const {ctx, element, listeners} = makePage();
  run(ctx, `state.reviewScopePhotoIds = new Set([${IN_SCOPE}, 99]); state.reviewScopeTotal = 2;`);
  ctx.bindPipelineReviewPhotoEvents();
  listeners['lightbox:photodeleted']({detail: {photoId: IN_SCOPE}});
  assert.deepEqual(Array.from(run(ctx, 'state.reviewScopePhotoIds')), [99]);
  assert.equal(run(ctx, 'state.reviewScopeTotal'), 1);
  assert.equal(element('reviewScopeStatus').textContent, '0 of 1 in saved results');
}

function speciesSearchHidesEncountersWithOnlyOutOfScopeEvidence() {
  // encounterMatchesSearch must not surface an encounter whose only species
  // evidence lives in an entirely out-of-scope burst. A query matching a
  // species predicted only by hidden bursts would otherwise draw the
  // encounter and show its unrelated in-scope burst's content.
  const {ctx} = makePage();
  run(ctx, `
    state.hideConfirmed = false;
    state.minConfidence = 40;
    state.speciesFilter = 'Mute Swan';
    state.speciesFilterText = 'Mute Swan';
    state.speciesFilterSearchOptions = {wordMode: false, caseSensitive: false};
    state.reviewScopePhotoIds = new Set([1, 2]);
  `);
  const photos = {
    1: {id: 1, filename: 'in1.jpg'}, 2: {id: 2, filename: 'in2.jpg'},
    10: {id: 10, filename: 'out1.jpg'}, 11: {id: 11, filename: 'out2.jpg'},
  };
  const enc = {
    photo_ids: [1, 2, 10, 11],
    species_predictions: [{species: 'Mute Swan',
                           models: [{model_id: 'm', confidence: 0.9}]}],
    bursts: [
      {photo_ids: [1, 2], species_predictions: []},
      {photo_ids: [10, 11],
       species_predictions: [{species: 'Mute Swan',
                              models: [{model_id: 'm', confidence: 0.9}]}]},
    ],
  };
  function inScope(pid) { return pid === 1 || pid === 2; }
  assert.equal(ctx.encounterMatchesSearch(enc, photos, inScope), false,
    'search must not match when every supporting burst is out of scope');

  // In-scope burst that also predicts Mute Swan: the match should surface.
  const encWithInScopeEvidence = {
    photo_ids: [1, 2, 10, 11],
    species_predictions: [{species: 'Mute Swan',
                           models: [{model_id: 'm', confidence: 0.9}]}],
    bursts: [
      {photo_ids: [1, 2],
       species_predictions: [{species: 'Mute Swan',
                              models: [{model_id: 'm', confidence: 0.9}]}]},
      {photo_ids: [10, 11], species_predictions: []},
    ],
  };
  assert.equal(ctx.encounterMatchesSearch(encWithInScopeEvidence, photos, inScope), true,
    'search must match when the in-scope burst backs the species');

  // Filename of an out-of-scope photo must not surface the encounter either.
  run(ctx, "state.speciesFilter = 'out1.jpg'; state.speciesFilterText = 'out1.jpg';");
  assert.equal(ctx.encounterMatchesSearch(enc, photos, inScope), false,
    'filename search must not match a hidden out-of-scope photo');

  // Burst-level confirmed overrides on a hidden burst must not match either.
  run(ctx, "state.speciesFilter = 'Great Egret'; state.speciesFilterText = 'Great Egret';");
  const encWithHiddenOverride = {
    photo_ids: [1, 2, 10, 11],
    bursts: [
      {photo_ids: [1, 2], species_predictions: []},
      {photo_ids: [10, 11],
       species_predictions: [],
       species_override: {species: 'Great Egret', confirmed: true}},
    ],
  };
  assert.equal(ctx.encounterMatchesSearch(encWithHiddenOverride, photos, inScope), false,
    'a confirmed burst override on a hidden burst must not surface the encounter');
}

function speciesSearchIsUnchangedWhenNoScopeIsActive() {
  // The inScope default is always-true, so an unscoped caller sees identical
  // behavior: an encounter whose only Mute Swan evidence lives in one burst
  // still matches when no scope filter is active.
  const {ctx} = makePage();
  run(ctx, `
    state.hideConfirmed = false;
    state.minConfidence = 40;
    state.speciesFilter = 'Mute Swan';
    state.speciesFilterText = 'Mute Swan';
    state.speciesFilterSearchOptions = {wordMode: false, caseSensitive: false};
    state.reviewScopePhotoIds = null;
    state.reviewScopeMode = 'cache';
  `);
  const photos = {
    1: {id: 1, filename: 'a.jpg'}, 2: {id: 2, filename: 'b.jpg'},
    10: {id: 10, filename: 'c.jpg'}, 11: {id: 11, filename: 'd.jpg'},
  };
  const enc = {
    photo_ids: [1, 2, 10, 11],
    species_predictions: [{species: 'Mute Swan',
                           models: [{model_id: 'm', confidence: 0.9}]}],
    bursts: [
      {photo_ids: [1, 2], species_predictions: []},
      {photo_ids: [10, 11],
       species_predictions: [{species: 'Mute Swan',
                              models: [{model_id: 'm', confidence: 0.9}]}]},
    ],
  };
  assert.equal(ctx.encounterMatchesSearch(enc, photos), true,
    'unscoped callers must see the pre-fix behavior');
}

(async () => {
  await hiddenPhotoIsNeverAWriteTarget();
  await deletedPhotoLeavesTheFolderScope();
  await inScopePhotosStayWritable();
  await groupReviewStillEditsTheWholeBurst();
  await allReviewedPhotosIsUnfiltered();
  await membershipRefreshDropsTheInspectedPhoto();
  await membershipRefreshReconcilesTheOpenLightbox();
  arrowNavigationUsesPerPhotoReadOnly();
  await staleMembershipRefreshIsDropped();
  speciesSearchHidesEncountersWithOnlyOutOfScopeEvidence();
  speciesSearchIsUnchangedWhenNoScopeIsActive();
})().catch(err => { console.error(err); process.exitCode = 1; });
