import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

test('an optional comparison leaves the reviewed frame selected until the photographer chooses', () => {
  const choices = [];
  const panel = {
    querySelector: () => panel, querySelectorAll: () => choices, addEventListener() {},
    append: choice => choices.push(choice),
  };
  const context = vm.createContext({
    document: {getElementById: () => null, querySelector: () => panel, createElement: () => ({}), addEventListener() {}},
    button: (_, click) => ({
      click,
      setAttribute(key, value) { this[key] = value; },
      append(image, label) { this.label = label; },
    }),
    thumbnail: p => p.filename, caption: p => p.filename,
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/inat-comparison/queue.js', 'utf8')), context);
  const rec = {primary: 2, inat: 2, alternative: 1,
    photos: [{id: 1, filename: 'other.jpg'}, {id: 2, filename: 'highlight.jpg'}]};
  let selected = rec.inat;
  context.appendChoices(panel, rec, selected, id => { selected = id; });
  assert.deepEqual(choices.map(c => c.label), ['Recommended · highlight.jpg', 'Alternative · other.jpg']);
  assert.deepEqual(choices.map(c => c['aria-pressed']), ['true', 'false']);
  choices[1].click();
  assert.equal(selected, 1);
  assert.equal(rec.inat, 2);
  assert.deepEqual(choices.map(c => c['aria-pressed']), ['false', 'true']);
});

function review() {
  const fields = {
    inatTaxon0:{value:'Woodpecker'}, inatDate0:{value:'2025-05-01'}, inatDesc0:{value:'In a tree'},
    inatLat0:{value:'1'}, inatLng0:{value:'2'}, inatRadius0:{value:'30'}, inatGeo0:{value:'private'},
    inatIncludeLocation0:{checked:true}, inatAuto0:{checked:false},
  };
  const context = vm.createContext({
    window:{vireoOperations:{}}, document:{getElementById:id => fields[id]},
    escapeHtml:String, escapeAttr:String, bindExternalLinks() {},
  });
  for (const name of ['inat-views', 'inat-copies', 'inat']) {
    vm.runInContext(moduleAsScript(readFileSync('vireo/static/lightbox/' + name + '.js','utf8')), context);
  }
  const item = context._inatQueueItem(1, {filename:'first.jpg', saved_token:'original', publication_token:'auto'});
  item.additional_photo_ids = [2,3];
  item.viewDetails = {2:{saved_token:'crop'},3:{saved_token:'full', publication_token:'alternative'}};
  item.order = [3,1,2];
  return {context, fields, item};
}

test('lead order stays separate from observation fields and per-photo edits', () => {
  const {context, fields, item} = review();
  const body = context.readInatSubmission(item);
  assert.deepEqual([...body.view_order], [3,1,2]);
  assert.equal(body.photo_id, 1);
  assert.equal(body.observed_on, '2025-05-01');
  assert.equal(body.publication_token, 'original');
  assert.deepEqual({...body.view_tokens}, {2:'crop',3:'alternative'});
  assert.equal(body.geoprivacy, 'private');
  assert.equal(body.copy_destination, undefined);
  fields.inatAuto0.checked = true;
  item.additional_photo_ids = [2,4];
  assert.equal(context.readInatSubmission(item).publication_token, 'auto');
  assert.deepEqual([...context.orderedViews(item)], [1,2,4]);
});

test('manual group export omits protected coordinates and all upload-only fields', () => {
  const {context, item} = review();
  const fields = context.manualExportFields(item);
  assert.equal(fields.include_location, false);
  assert.equal(fields.latitude, undefined);
  assert.equal(fields.longitude, undefined);
  assert.equal(fields.copy_destination, undefined);
  assert.equal(fields.taxon_name, 'Woodpecker');
});

test('a partial submission keeps its observation link and is never recreated on token retry', () => {
  const {context, item} = review();
  const status = {};
  context.showInatSubmitFailure(item, status, {message:'Missing attachment', body:{
    partial:true, observation_url:'https://www.inaturalist.org/observations/5',
  }});
  assert.equal(item.submitted, true);
  assert.match(status.innerHTML, /observations\/5/);
});

test('local failure can be corrected without marking the observation as sent', () => {
  const {context, item} = review();
  const status = {};
  context.showInatSubmitFailure(item, status, {message:'Drive unavailable', body:{before_upload:true}});
  assert.equal(!!item.submitted, false);
  assert.match(status.textContent, /Drive unavailable/);
});

test('a browser batch exports the chosen views and never submits observations', async () => {
  const {context, fields, item} = review();
  const requests = [];
  const warnings = [];
  fields.inatQuickExportBtn = {dataset:{manual:'true'}, textContent:'Export JPEGs…'};
  fields.inatQuickExportStatus = {};
  fields.inatModal = {classList:{contains:() => true}};
  context.document.querySelector = selector => selector === '#inatPrepareBatch:checked' ? {} : null;
  context.showToast = message => warnings.push(message);
  context.Vireo = {prompt:async () => '/exports'};
  context.safeFetch = async (url, options) => {
    requests.push([url, JSON.parse(options.body)]);
    return {job_id:1};
  };
  context.safeEventSource = () => ({close() {}});
  context.inatQueue = [item];
  fields.inatTaxon0.value = '';
  await context.exportInatQuickPhotos();
  assert.equal(requests.length, 0);
  assert.match(warnings[0], /species/);
  fields.inatTaxon0.value = 'Sitta canadensis';
  await context.exportInatQuickPhotos();
  assert.equal(requests.length, 1);
  const [[url, body]] = requests;
  assert.equal(url, '/api/inat/export');
  assert.equal(body.prepare_batch, true);
  assert.deepEqual(body.submissions.map(row => row.photo_id), [3,1,2]);
  assert.ok(body.submissions.every(row => row.taxon_name === 'Sitta canadensis' && !row.include_location));
});

test('only a complete batch offers the local checklist', () => {
  const {context} = review();
  const run = {status:{}, button:{}, label:'Export'};
  const result = {exported:[{}], errors:[{error:'Missing species'}], manifest:null};
  context._inatReportExportResult(run, {status:'failed', result});
  assert.match(run.status.textContent, /Batch incomplete/);
  assert.match(run.status.textContent, /Missing species/);
  context._inatReportExportResult(run, {status:'completed', result:{
    exported:[{}], errors:[], manifest:'/batch/manifest.json', destination:'/batch/photos',
  }});
  assert.match(run.status.textContent, /\/batch\/photos/);
  assert.match(run.status.textContent, /Nothing was posted/);
});
