import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness() {
  const escape = value => String(value).replaceAll('<', '&lt;').replaceAll('"', '&quot;');
  const ctx = vm.createContext({
    escapeHtml: escape, escapeAttr: escape, photoThumbnailUrl: photo => '/thumb/' + photo.id,
    byId: () => ({checked:true}), state: {},
  });
  for (const name of ['clock-pairs', 'clocks']) {
    vm.runInContext(moduleAsScript(readFileSync('vireo/static/audit/' + name + '.js', 'utf8')), ctx);
  }
  return ctx;
}

const before = {id:1, filename:'last<shot>.NEF', captured:'2026-03-02T02:05:00', folder:'/photos/USA',
  offset:'-03:00', zone:'America/Sao_Paulo', proposed:{captured:'2026-03-01T21:05:00', offset:'-08:00'}};
const after = {id:2, filename:'first.NEF', captured:'2026-03-01T21:14:00', folder:'/photos/USA',
  offset:'-08:00', zone:'America/Los_Angeles', gps_zone:'America/Los_Angeles', gps_offset:'-08:00'};
const fix = {refs:[1], first:before.filename, last:before.filename, group:'one', count:1, shift_minutes:-300,
  recorded_offset:before.offset, target_offset:after.offset, recorded_zone:before.zone, target_zone:after.zone,
  explanation:'GPS evidence', expected_state:'snapshot', keeps_instant:true};
const finding = {folder_path:'/photos/USA', photo_count:2, fixes:[fix], summary:'Clock evidence', evidence:['Shutter count'],
  breaks:[{kind:'jump', order:'shutter count', before, after}]};

test('shot order, date rollover, setting labels and the two-photo lightbox', () => {
  const ctx = harness();
  const html = ctx.findingHtml(finding, 0);
  assert.match(html, /Last on Brazil time.*UTC-03:00.*After correction · Mar 1, 2026 · 21:05:00 UTC-08:00.*First on California time.*Zone matches GPS/s);
  assert.match(html, /9 min apart/);
  assert.match(html, /last&lt;shot>/);
  assert.doesNotMatch(html, /last<shot>/);
  assert.match(html, /Change 1 photo from Brazil time to California time…/);
  assert.equal(html.match(/data-read-only/g).length, 2);
  let opened;
  ctx.openClockPhoto = (photo, pair) => { opened = [photo.id, ...pair.map(p => p.id)]; };
  ctx.inspectPair({dataset:{side:'after', pair:'0'}, closest:() => ({dataset:{finding:'0'}})}, {findings:[finding]});
  assert.deepEqual(opened, [2,1,2]);
});

test('the correction retains only its own IDs and state through confirmation and cancel', () => {
  const ctx = harness();
  ctx.state.clockData = {findings:[finding]};
  const actions = {};
  const row = {dataset:{finding:'0', fix:'0'}, querySelector:() => actions};
  ctx.confirmFix(row);
  assert.match(actions.innerHTML, /1 original file, keeping an ExifTool backup/);
  assert.match(actions.innerHTML, /data-action="confirm">Change 1 photo from Brazil time to California time</);
  ctx.resetActions(row);
  assert.match(actions.innerHTML, /data-action="apply">Change 1 photo from Brazil time to California time…/);
  assert.deepEqual({...ctx.captureTimeBody(ctx.fixFor(row))}, {photo_ids:[1], expected_state:'snapshot',
    mode:'set_offset', target_offset:'-08:00', shift_minutes:-300});
});

test('missing evidence keeps offsets explicit and older reports still open', () => {
  const ctx = harness();
  const legacy = {...finding, breaks:undefined, fixes:[{...fix, recorded_zone:null, target_zone:null}]};
  const html = ctx.findingHtml(legacy, 0);
  assert.match(html, /Clock evidence.*Check Camera Clocks again.*Shutter count/s);
  assert.match(html, /Change 1 photo from UTC-03:00 to UTC-08:00/);
  assert.doesNotMatch(html, /Brazil|California|<img/);
  const locked = ctx.findingHtml({...finding, fixes:[], evidence:['Review manually']}, 0);
  assert.match(locked, /Review manually/);
  assert.doesNotMatch(locked, /data-action="apply"/);
});

test('the optional day trip has its own photo range, confirmation and preview token', () => {
  const ctx = harness();
  const day = {...fix, same_day:true, refs:[2,1,3], count:3, first:after.filename, last:'end.NEF',
    expected_state:'day', explanation:'Check <Cabin> before changing both places.', recommended:false};
  const trip = {...finding, photo_count:3, fixes:[fix, day], breaks:[
    {...finding.breaks[0], kind:'place_start'}, {...finding.breaks[0], kind:'place_end'},
  ]};
  const html = ctx.findingHtml(trip, 0);
  assert.match(html, /Start of the visit.*End of the visit/s);
  assert.match(html, /Mapped place only · 1 photo · last&lt;shot>/);
  assert.match(html, /Both places · 3 photos · first.NEF – end.NEF/);
  assert.match(html, /Check &lt;Cabin> before changing both places/);
  assert.doesNotMatch(html, /Suggested|Where the correction/);
  ctx.state.clockData = {findings:[trip]};
  const actions = {};
  const row = {dataset:{finding:'0', fix:'1'}, querySelector:() => actions};
  ctx.confirmFix(row);
  assert.match(actions.innerHTML, /Rewrite the capture time in 3 original files/);
  const request = ctx.captureTimeBody(ctx.fixFor(row));
  assert.deepEqual(request.photo_ids, [2,1,3]);
  assert.equal(request.expected_state, 'day');
  row.dataset.fix = '0';
  assert.deepEqual(ctx.captureTimeBody(ctx.fixFor(row)).photo_ids, [1]);
});

test('Camera Clocks explains tag-based changes and keeps daylight-only findings read-only', () => {
  const context = harness();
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

test('the Audit breakdown exposes changed rules and loads outstanding photos only on request', async () => {
  const elements = {};
  const requests = [];
  function element(tag) {
    return {
      tag, hidden: true, children: [], dataset: {},
      append(...children) { this.children.push(...children); },
      replaceChildren() { this.children = []; },
      setAttribute(key, value) { this[key] = value; },
      addEventListener(event, handler) { this[event] = handler; },
      get childElementCount() { return this.children.length; },
    };
  }
  const ctx = vm.createContext({
    CHECK_LABELS: {clocks: 'Camera Clocks'},
    document: {createElement: element},
    byId: id => elements[id] ??= element('div'),
    safeFetch: async url => {
      requests.push(url);
      return {photos: [{filename:'<frame>.NEF', folder:'/a', ran_at:'2026-12-15', version:1}], next:null};
    },
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/audit/summary.js', 'utf8')), ctx);
  const clocks = {current: 0, outstanding: 1, version: 2, rules_changed: 1, changes: ['Check camera resets.']};
  const summary = {integrity:{total:1}, coverage:{clocks}};
  ctx.renderCoverage(summary);
  assert.equal(elements.btnOutstanding.hidden, false);
  assert.equal(elements.coverageDetails.open, '');
  const row = elements.coverageList.children[0];
  assert.equal(row.children[0].textContent, 'Camera Clocks · v2');
  assert.match(row.children.at(-2).textContent, /Check camera resets/);
  const details = row.children.at(-1);
  assert.deepEqual(requests, []);
  details.open = true;
  details.toggle();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(requests, ['/api/audit/outstanding/clocks?after=0']);
  const item = details.children[1].children[0];
  assert.match(item.textContent, /<frame>.NEF — Rules changed from v1 to v2/);
  assert.equal(item.children[0].textContent, '/a');
  Object.assign(clocks, {current:1, outstanding:0, rules_changed:0, changes:[], description:'Check camera resets.'});
  ctx.renderCoverage(summary);
  assert.equal(elements.btnOutstanding.hidden, true);
  assert.match(elements.coverageTitle.textContent, /up to date/);
});

test('Dates separates outdated or incomplete checks from a missing record', () => {
  const ctx = vm.createContext({});
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/library-sidebar/dates.js', 'utf8')), ctx);
  const button = {dataset:{}, setAttribute(key, value) { this[key] = value; }};
  ctx.markAudit(button, 'April', 2, {audited:0, last_audit:'2026-12-01'});
  assert.equal(button.dataset.audit, 'due');
  assert.match(button['aria-label'], /Checks outstanding · 0 of 2 up to date/);
  ctx.markAudit(button, 'April', 2, {audited:0, last_audit:null});
  assert.equal(button.dataset.audit, 'none');
});
