const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {test} = require('node:test');
const vm = require('node:vm');

const fixture = process.env.VIREO_LOCATION_GROUP_FIXTURE
  ? JSON.parse(readFileSync(process.env.VIREO_LOCATION_GROUP_FIXTURE, 'utf8'))
  : {
    groups: ['kw:1', 'kw:2', 'none'].map((key, i) => ({key, cells: [i + ',0'],
      sample_paths: ['/invented/' + i], suggestion: null, latitude: i, longitude: 0})),
    file_cells: {'/invented/0': '0,0', '/invented/1': '1,0', '/invented/2': '2,0'},
    location_options: [{id: 20, name: 'Exact', label: 'Exact · Root [#20]'},
      {id: 22, name: 'Exact', label: 'Exact · Root [#22]'},
      {id: 34, name: 'Beach · City', label: 'Beach · City'}],
  };

// The Import and Jobs pages are ES modules: run a file's declarations as a
// script, as tests/frontend/module-source.mjs does. Its imports are dropped
// (the context supplies those names, the page `state` object among them).
function moduleAsScript(source) {
  return source
    .replace(/^import\s[^;]*?\sfrom\s+'[^']+';\n/gm, '')
    .replace(/(^|\*\/ )export (?=(?:async\s+)?function|const |let |var |class )/gm, '$1');
}

function harness({uniqueKeys = false} = {}) {
  class Element {
    constructor() { this.children = []; this.dataset = {}; this.handlers = {}; this.value = ''; }
    setAttribute() {}
    append(...items) { this.children.push(...items); }
    appendChild(item) { this.children.push(item); }
    addEventListener(name, fn) { this.handlers[name] = fn; }
  }
  const ctx = vm.createContext({
    document: {getElementById: () => ({checked: true}), createElement: () => new Element()},
    state: {importPreviewedPaths: Object.keys(fixture.file_cells), importDeselected: new Set()},
    importSelectionEnabled: () => false, updateStartGate: () => {},
    fetch: () => { throw new Error('HTTP forbidden in fake-DOM control'); },
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/import/locations.js', 'utf8')), ctx);
  ctx.data = structuredClone(fixture);
  if (uniqueKeys) ctx.data.groups.forEach((group, i) => { group.key = "isolated:" + i; });
  vm.runInContext('importLocations.data = data;', ctx);
  const run = code => vm.runInContext(code, ctx);
  function edit(index, name) {
    ctx.index = index;
    ctx.name = name;
    run(`globalThis.row = renderImportLocationGroup(data.groups[index]);
      globalThis.input = row.children[2].children[1];
      input.value = name; input.handlers.input();`);
  }
  const choices = () => JSON.parse(run('JSON.stringify(importLocationChoices())'));
  return {ctx, run, edit, choices};
}

test('vanished and unnamed groups retain independent edited choices', () => {
  const h = harness();
  h.edit(0, 'First typed location');
  assert.equal(h.choices().length, 1);
  assert.deepEqual(h.choices()[0].cells, fixture.groups[0].cells);
  h.edit(1, 'Second typed location');
  assert.equal(h.choices().length, 2);
  assert.deepEqual(h.choices().map(c => c.name), ['First typed location', 'Second typed location']);
  h.run('row.children[0].checked = false; row.children[0].handlers.change();');
  assert.deepEqual(h.choices().map(c => c.name), ['First typed location']);
});

test('every displayed picker label resolves to its own saved keyword ID', () => {
  for (const option of fixture.location_options) {
    const h = harness({uniqueKeys: true});
    h.edit(0, option.label);
    assert.equal(h.choices().length, 1);
    assert.equal(h.choices()[0].keyword_id, option.id, option.label);
  }
});

test('an ambiguous bare saved-place name never selects the first keyword', () => {
  const names = new Map();
  for (const option of fixture.location_options) {
    const key = option.name.toLocaleLowerCase();
    names.set(key, [...(names.get(key) || []), option]);
  }
  const ambiguous = [...names.values()].find(options => options.length > 1
    && !fixture.location_options.some(option => option.label.toLocaleLowerCase()
      === options[0].name.toLocaleLowerCase()));
  assert.ok(ambiguous);
  const h = harness({uniqueKeys: true});
  h.edit(0, ambiguous[0].name);
  assert.deepEqual(h.choices(), []);
});

test('location admission counts only selected choices and distinct cells at backend limits', () => {
  const h = harness();
  h.ctx.selected = [];
  h.run('importLocationChoices = () => selected;');
  const problem = () => h.run('importLocationChoicesProblem()');
  h.ctx.selected = Array.from({length: 1000}, (_, i) => ({cells: [String(i)]}));
  assert.equal(problem(), null);
  h.ctx.selected.push({cells: ['extra']});
  assert.match(problem(), /1,000.*Uncheck/);
  h.ctx.selected = [{cells: Array.from({length: 100000}, (_, i) => String(i))}];
  assert.equal(problem(), null);
  h.ctx.selected.push({cells: ['0']});
  assert.equal(problem(), null, 'count distinct cells');
  h.ctx.selected[1].cells.push('extra');
  assert.match(problem(), /100,000.*Uncheck/);
  h.ctx.selected = [];
  assert.equal(problem(), null);
  const backend = readFileSync('vireo/services/import_locations.py', 'utf8');
  assert.match(backend, /MAX_SUGGESTION_PATHS = 100_000\b/);
  assert.match(backend, /MAX_CHOICES = 1000\b/);
  assert.match(backend, /MAX_CHOICE_CELLS = MAX_SUGGESTION_PATHS\b/);
});

test('legacy GPS intent survives both copy retry builders without invented choices', () => {
  for (const [file, name] of [['jobs/import-retry.js', 'importRetryBody'],
    ['import/jobs.js', 'retryBodyFromFinishedJob']]) {
    const ctx = vm.createContext({jobConfig: job => job.config});
    vm.runInContext(moduleAsScript(readFileSync('vireo/static/' + file, 'utf8')), ctx);
    for (const legacy of [true, false, undefined]) {
      ctx.job = {id: 17, type: 'import', config: {sources: ['/invented'],
        destination: '/invented-output', location_from_gps: legacy}};
      const body = vm.runInContext(name + '(job)', ctx);
      assert.equal(body.location_from_gps, !!legacy, file);
      assert.equal(body.location_choices.length, 0);
    }
  }
});

test('video selection survives both copy retry builders', () => {
  for (const [file, name] of [['jobs/import-retry.js', 'importRetryBody'],
    ['import/jobs.js', 'retryBodyFromFinishedJob']]) {
    const ctx = vm.createContext({jobConfig: job => job.config});
    vm.runInContext(moduleAsScript(readFileSync('vireo/static/' + file, 'utf8')), ctx);
    for (const includeVideos of [true, false, undefined]) {
      ctx.job = {id: 17, type: 'import', config: {sources: ['/invented'],
        destination: '/invented-output', include_videos: includeVideos}};
      const body = vm.runInContext(name + '(job)', ctx);
      if (includeVideos) assert.equal(body.include_videos, true, file);
      else assert.equal('include_videos' in body, false, file);
    }
  }
});

test('form admission blocks excessive location selections in both import modes', () => {
  const ctx = vm.createContext({
    state: {sources: ['/invented'], newImagesSnapshotId: null, importExiftoolRequired: false},
    document: {getElementById: () => ({checked: false})},
    importLocationChoicesProblem: () => 'Select at most 1,000 location groups.',
    selectedImportMode: () => { throw new Error('must reject before mode-specific admission'); }});
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/import/form.js', 'utf8')), ctx);
  assert.match(vm.runInContext('importFormProblem().message', ctx), /1,000/);
  ctx.state.newImagesSnapshotId = 123;
  ctx.state.newImagesFileCount = 0;
  assert.match(vm.runInContext('importFormProblem().message', ctx), /1,000/);
});

test('preview work-limit refusal blocks GPS Start until a new preview or opt-out', () => {
  const h = harness();
  h.ctx.data = {groups: [], file_cells: {}, no_gps_paths: [], location_options: [],
    work_limit_error: 'GPS locations support at most 1,000 groups per import. Preview fewer files, or turn off GPS location suggestions.'};
  h.run('importLocations.data = data;');
  assert.match(h.run('importLocationChoicesProblem()'), /1,000.*Preview fewer files/);
  h.ctx.document.getElementById = () => ({checked: false});
  assert.equal(h.run('importLocationChoicesProblem()'), null);
  assert.deepEqual(h.choices(), []);
  h.ctx.document.getElementById = () => ({checked: true});
  h.run('delete importLocations.data.work_limit_error;');
  assert.equal(h.run('importLocationChoicesProblem()'), null);
});

test('large choices and keystroke validation read candidate cells only linearly', () => {
  for (const size of [10000, 20000]) {
    const h = harness();
    let reads = 0;
    const paths = Array.from({length: size}, (_, i) => '/invented/' + i);
    const fileCells = Object.fromEntries(paths.map((path, i) => [path, String(i % 1000)]));
    h.ctx.large = {groups: Array.from({length: 1000}, (_, i) => ({
      key: String(i), cells: [String(i)], suggestion: null, sample_paths: [],
      latitude: 0, longitude: 0,
    })), file_cells: new Proxy(fileCells, {get(target, key) {
      if (++reads > size * 8) throw new Error('quadratic candidate-path scan');
      return target[key];
    }}), no_gps_paths: [], location_options: []};
    h.ctx.state.importPreviewedPaths = paths;
    h.run(`importLocations.data = large;
      large.groups.forEach(group => importLocations.choices.set(group.key,
        {enabled: true, value: 'Invented ' + group.key}));`);
    assert.equal(h.choices().length, 1000);
    assert.equal(reads, size, 'one path lookup per candidate, across every group');
    reads = 0;
    h.run('updateStartGate = () => importLocationChoicesProblem();');
    h.edit(0, 'Edited invented location');
    assert.ok(reads <= size * 4, 'keystroke status and Start validation use constant linear passes');
    reads = 0;
    h.ctx.importSelectionEnabled = () => true;
    h.ctx.importGridCards = () => [];
    h.ctx.importSelectableCardPaths = () => [paths[0]];
    h.ctx.state.importDeselected = new Set();
    assert.equal(h.choices().length, 1, 'selection replacement takes effect immediately');
    assert.equal(reads, 1);
    h.ctx.state.importDeselected.add(paths[0]);
    assert.deepEqual(h.choices(), [], 'deselection is never cached');
    h.ctx.state.importPreviewedPaths = ['/invented/replacement'];
    h.ctx.importSelectionEnabled = () => false;
    h.ctx.large.file_cells = {'/invented/replacement': '1'};
    assert.deepEqual(h.choices()[0].cells, ['1'], 'new preview mapping replaces old counts');
  }
});

test('a clicked nearby place becomes a Google choice only while the box names it', () => {
  const h = harness();
  h.ctx.data.groups[0].suggestion = {kind: 'google', source: 'google_area',
    place_id: 'county', name: 'San Diego County', summary: 'San Diego County · California'};
  h.ctx.data.groups[0].nearby_places = [
    {place_id: 'lake', name: 'Big Laguna Lake', type: 'natural_feature',
      distance_m: 574, farthest_m: 2186},
    {place_id: 'lmra', name: 'Laguna Mountain Recreation Area', type: 'park',
      distance_m: 2176, farthest_m: 2210}];
  h.run(`importLocations.data = data;
    globalThis.row = renderImportLocationGroup(data.groups[0]);
    globalThis.body = row.children[2];
    globalThis.input = body.children[1];
    globalThis.nearby = body.children[4];`);
  assert.equal(h.choices()[0].place_id, 'county', 'the broad suggestion stays the default');
  const labels = JSON.parse(h.run('JSON.stringify(nearby.children[1].children.map(b => b.textContent))'));
  // Closest–farthest photo; a range that rounds to one value reads as one.
  assert.deepEqual(labels, ['Big Laguna Lake · 574 m–2.2 km', 'Laguna Mountain Recreation Area · 2.2 km']);
  assert.match(h.run('nearby.children[0].textContent'), /can’t tell whether the photos were taken inside/);

  h.run('nearby.children[1].children[0].handlers.click();');
  assert.equal(h.run('input.value'), 'Big Laguna Lake');
  const [choice] = h.choices();
  assert.deepEqual({kind: choice.kind, place_id: choice.place_id, name: choice.name},
    {kind: 'google', place_id: 'lake', name: 'Big Laguna Lake'});
  assert.ok(!('latitude' in choice), 'no coordinates are sent for a Google place');

  h.run('input.value = "Big Laguna Lake trail"; input.handlers.input();');
  assert.equal(h.choices()[0].kind, 'new', 'typing a different name drops the Google place');
  h.run('input.value = "big laguna lake"; input.handlers.input();');
  assert.equal(h.choices()[0].place_id, 'lake', 'back to the picked name is the picked place');
});

test('a picked nearby place is sent with every cell of its outing', () => {
  // The server splits broad names into outings and offers only places whose
  // pin reaches every photo, so a pick never drops part of the group.
  const h = harness();
  h.ctx.data.groups[0].cells = ['0,0', '1,0', '2,0'];
  h.ctx.data.file_cells = {'/invented/0': '0,0', '/invented/1': '1,0', '/invented/2': '2,0'};
  h.ctx.data.groups[0].suggestion = {kind: 'google', source: 'google_area',
    place_id: 'county', name: 'San Diego County', summary: 'San Diego County · California'};
  h.ctx.data.groups[0].nearby_places = [
    {place_id: 'lake', name: 'Big Laguna Lake', type: 'natural_feature',
      distance_m: 574, farthest_m: 2186}];
  h.ctx.state.importPreviewedPaths = ['/invented/0', '/invented/1', '/invented/2'];
  h.run(`importLocations.data = data;
    globalThis.nearby = renderImportLocationGroup(data.groups[0]).children[2].children[4];`);
  assert.deepEqual(h.choices()[0].cells, ['0,0', '1,0', '2,0']);
  h.run('nearby.children[1].children[0].handlers.click();');
  const [lake] = h.choices();
  assert.equal(lake.place_id, 'lake');
  assert.deepEqual(lake.cells, ['0,0', '1,0', '2,0']);
});

test('a clicked nearby place wins over a same-named broad suggestion', () => {
  // A county and a park can share a normalized name; the clicked place
  // must still submit its own place_id instead of the broad suggestion's.
  const h = harness();
  h.ctx.data.groups[0].suggestion = {kind: 'google', source: 'google_area',
    place_id: 'county', name: 'Laguna', summary: 'Laguna · California'};
  h.ctx.data.groups[0].nearby_places = [
    {place_id: 'park', name: 'Laguna', type: 'park', distance_m: 500, farthest_m: 900}];
  h.run(`importLocations.data = data;
    globalThis.row = renderImportLocationGroup(data.groups[0]);
    globalThis.body = row.children[2];
    globalThis.input = body.children[1];
    globalThis.nearby = body.children[4];`);
  assert.equal(h.choices()[0].place_id, 'county', 'default is the broad suggestion');
  h.run('nearby.children[1].children[0].handlers.click();');
  assert.equal(h.choices()[0].place_id, 'park', 'clicking the same-named park submits the park');
});

test('a broadly named group says why it has no nearby places', () => {
  const h = harness();
  h.ctx.data.groups[0].nearby_places = [];
  h.ctx.data.groups[0].nearby_unresolved = 'transient_error';
  h.run(`importLocations.data = data;
    globalThis.nearby = renderImportLocationGroup(data.groups[0]).children[2].children[4];`);
  assert.match(h.run('nearby.children[0].textContent'), /didn’t answer.*Preview again/);
  h.run(`data.groups[0].nearby_unresolved = 'spread_out';
    globalThis.nearby = renderImportLocationGroup(data.groups[0]).children[2].children[4];`);
  assert.match(h.run('nearby.children[0].textContent'), /too spread out for one nearby place/);
  h.run('delete data.groups[0].nearby_unresolved;');
  h.run('globalThis.nearby = renderImportLocationGroup(data.groups[0]).children[2].children[4];');
  assert.match(h.run('nearby.children[0].textContent'), /no visited park or natural feature within 5 km of all of them/);
  const backend = readFileSync('vireo/services/import_locations.py', 'utf8');
  assert.match(backend, /NEARBY_RADIUS_M = 5000\b/);
});

test('a list from partly failed lookups says it may be missing places', () => {
  const h = harness();
  h.ctx.data.groups[0].nearby_places = [
    {place_id: 'lake', name: 'Big Laguna Lake', type: 'natural_feature', distance_m: 574, farthest_m: 900}];
  h.ctx.data.groups[0].nearby_unresolved = 'transient_error';
  h.run(`importLocations.data = data;
    globalThis.nearby = renderImportLocationGroup(data.groups[0]).children[2].children[4];`);
  assert.equal(h.run('nearby.children[1].children.length'), 1);
  assert.match(h.run('nearby.children[2].textContent'), /may be missing nearby places.*Preview again/);
  h.run(`delete data.groups[0].nearby_unresolved;
    globalThis.nearby = renderImportLocationGroup(data.groups[0]).children[2].children[4];`);
  assert.equal(h.run('nearby.children.length'), 2, 'a complete list carries no warning');
});

test('uncertain GPS suggestion needs confirmation and permits a broader label', () => {
  const {ctx, run, edit, choices} = harness();
  ctx.data.groups[0].suggestion = {
    kind: 'google', source: 'google_park', name: 'Nearby Park', place_id: 'park',
    warning: 'Nearby park, not a verified capture site.',
  };
  run('globalThis.row = renderImportLocationGroup(data.groups[0]);');
  assert.equal(run('row.children[0].checked'), false);
  assert.match(run('row.children[2].children[2].textContent'), /not a verified capture site/);
  assert.deepEqual(choices(), []);
  edit(0, 'Verified broader area');
  assert.equal(choices()[0].name, 'Verified broader area');
  assert.equal(choices()[0].kind, 'new');
});

test('an outing park shows the grouped walk and requires a choice', () => {
  const {ctx, run, choices} = harness();
  const group = ctx.data.groups[0];
  group.suggestion = {kind: 'google', source: 'outing', name: 'Preserve', place_id: 'park',
    warning: 'Confirm this park before assigning it to these photos.'};
  group.outing_paths = ['/card/a', '/card/b'];
  run('globalThis.row = renderImportLocationGroup(data.groups[0]);');
  assert.match(run('row.children[2].children[2].textContent'), /Inferred/);
  assert.match(run('row.children[2].children[2].children[0].children[0].textContent'), /2 photos/);
  assert.deepEqual(choices(), []);
  run('row.children[0].checked = true; row.children[0].handlers.change();');
  assert.equal(choices()[0].place_id, 'park');
});
