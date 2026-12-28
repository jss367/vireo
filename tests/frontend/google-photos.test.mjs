import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import {setImmediate} from 'node:timers/promises';
import vm from 'node:vm';

const script = readFileSync('vireo/static/google-photos/upload.js', 'utf8').replaceAll('export function', 'function');

class Element extends EventTarget {
  constructor(tag) {
    super();
    this.tag = tag;
    this.checked = this.disabled = false;
    this.children = [];
  }
  append(...items) { this.children.push(...items); }
  replaceChildren(...items) { this.children = items; }
  setAttribute() {}
  createTHead() { return this.add('thead'); }
  createTBody() { return this.add('tbody'); }
  get rows() { return this.children; }
  insertRow() { return this.add('tr'); }
  insertCell() { return this.add('td'); }
  add(tag) { const el = new Element(tag); this.append(el); return el; }
  focus() {}
  showModal() { this.open = true; }
  close() { this.open = false; this.dispatchEvent(new Event('close')); }
  remove() {}
  async click() {
    assert(!this.disabled);
    this.dispatchEvent(new Event('click'));
    await setImmediate();
  }
  toggle() { this.checked = !this.checked; this.dispatchEvent(new Event('change')); }
  find(tag) {
    return this.children.filter(child => child instanceof Element)
      .flatMap(child => child.tag === tag ? [child] : child.find(tag));
  }
}

test('Google Photos requires review and separate consent for changed and unconfirmed copies', async () => {
  const start = new Element('button');
  const body = new Element('body');
  const requests = [];
  const document = {body, createElement:tag => new Element(tag), getElementById:() => start};
  const responses = [
    {connected:true, albums:[]},
    {account:'owner@example.org', album:'Trip', revision:'reviewed', new:0, sent:4, uncertain:1, changed:2,
      quality:92, metadata:'Location', gps:7, gps_by_state:{new:0, changed:2, uncertain:1, sent:4},
      filenames:{new:[], changed:['owl.jpg','hawk.jpg'], uncertain:['ibis.jpg'], sent:['wren.jpg']}},
    {job_id:'job'},
  ];
  const fetch = async (url, options) => {
    requests.push([url, options.body && JSON.parse(options.body)]);
    return {ok:true, json:async () => responses.shift()};
  };
  const context = vm.createContext({document, fetch, AbortController});
  vm.runInContext(script, context);
  let completed = false;
  const selection = {format:'jpg', metadata_fields:['location'], library_manifest:'trip-selection'};
  context.bindGoogleUpload(async () => selection, () => {completed = true;});
  await start.click();
  const [dialog] = body.children;
  const [album] = dialog.find('input');
  album.value = ' Trip ';
  await dialog.find('button')[1].click();
  assert.deepEqual(requests.map(([path]) => path), ['/api/google-photos', '/api/google-photos/preview']);
  const [retry, changed] = dialog.find('input');
  const [, send] = dialog.find('button');
  assert(send.disabled);
  changed.toggle();
  assert.equal(send.textContent, 'Upload 2 photos');
  assert(dialog.find('p').some(item => item.textContent === 'GPS included in 2 uploads'));
  assert(dialog.find('p').some(item => item.textContent.includes('owl.jpg')));
  retry.toggle();
  assert.equal(send.textContent, 'Upload 3 photos');
  retry.toggle();
  await send.click();
  assert.deepEqual(requests[2], ['/api/jobs/google-photos', {
    ...selection, album:'Trip', revision:'reviewed', include_changed:true, retry_uncertain:false,
  }]);
  assert(completed && !dialog.open);
});

const comparison = readFileSync('vireo/static/library/compare-species.js','utf8')
  .replace(/^import .*$/gm,'').replaceAll('export function','function');

function comparisonContext(options = {}) {
  const results = new Element('section');
  const context = vm.createContext({
    results, structuredClone, failure:assert.fail,
    node:(tag, textContent) => Object.assign(new Element(tag),{textContent}),
    button:(text, action) => {
      const item = new Element('button');
      item.textContent = text;
      item.addEventListener('click',action);
      return item;
    },
    select:(label, choices) => Object.assign(new Element('select'),{label,choices,value:choices[0][0]}),
    ...options,
  });
  vm.runInContext(comparison, context);
  return context;
}

test('species comparison keeps the view, switches destinations and ignores stale album reads', async () => {
  const requests = [];
  const inat = [];
  const account = {connected:true,account:'owner',album_access:true,connection:'key',albums:['Trip','Year']};
  const context = comparisonContext({
    showComparison:(...args) => inat.push(args),
    request:(path,body) => path.includes('?') ? Promise.resolve(account) :
      new Promise(resolve => requests.push({body,resolve})),
  });
  const scope = {catalog:1,saved_id:53,revision:2};
  const signal = new AbortController().signal;
  const tools = new Element('div');
  const refresh = () => context.compareSpecies(tools,scope,{},signal,()=>{},refresh);
  assert.equal(refresh(),false);
  const switchTo = key => {
    const [picker] = tools.find('select');
    picker.value = key;
    picker.dispatchEvent(new Event('change'));
  };
  switchTo('inaturalist');
  assert.equal(inat[0][1],scope);
  switchTo('google');
  await setImmediate();
  const [album] = context.results.find('select');
  for (const value of account.albums) {
    album.value = value;
    album.dispatchEvent(new Event('change'));
  }
  assert.equal(requests.length,2);
  assert.deepEqual(requests[1].body.library_source,scope);
  assert.equal(requests[1].body.album,'Year');
  requests[1].resolve({live:true,rows:[{label:'Heron',photo_id:1,state:'missing'}]});
  await setImmediate();
  requests[0].resolve({live:true,rows:[]});
  await setImmediate();
  assert(context.results.find('button').some(item => item.textContent === 'Heron'));
});

test('only eligible missing winners start selected, shared frames are sent once and upgrades require a choice', async () => {
  const rows = [
    {label:'Eagle',photo_id:7,state:'missing'}, {label:'Egret',photo_id:7,state:'missing'},
    {label:'Owl',photo_id:null,state:'missing'}, {label:'Ibis',photo_id:8,state:'better'},
    {label:'Finch',photo_id:9,state:'uploaded'}, {label:'Loon',photo_id:10,state:'unconfirmed'},
  ];
  const calls = [];
  const context = comparisonContext({
    dialog:{open:true}, modal:new Element('section'), panel:() => 1, dialogGeneration:1,
    panelSignal:()=>undefined, request:async (path,body) => {
      calls.push({path,body});
      return {token:'manifest',count:body.selection.length};
    },
    jobSettings:(...args) => calls.push(args),
  });
  const plan = {library_source:{saved_id:3},album:'Trip',revision:'r1'};
  context.render(context.results,{catalog:1,rows},plan,()=>{});
  const [filter] = context.results.find('select');
  const [review] = context.results.find('button');
  assert.equal(review.textContent,'Review 1 photo…');
  assert.equal(context.results.find('tbody')[0].children.length,3);
  const [, first, linked] = context.results.find('input');
  first.toggle();
  assert.equal(linked.checked,false);
  assert(review.disabled);
  first.toggle();
  await review.click();
  assert.deepEqual(Array.from(calls[0].body.selection),[7]);
  assert.equal(calls[0].path,'library/preview');
  assert.equal(calls[1][4],plan);
  filter.value = 'better';
  filter.dispatchEvent(new Event('change'));
  assert(review.disabled);
  context.results.find('input')[1].toggle();
  await review.click();
  assert.deepEqual(Array.from(calls[2].body.selection),[8]);
});

test('removed photos require explicit approval with a locked comparison album', async () => {
  const start = new Element('button');
  const body = new Element('body');
  const document = {body, createElement:tag => new Element(tag), getElementById:() => start};
  const posted = [];
  const responses = [
    {connected:true,albums:['Trip']},
    {account:'owner',album:'Trip',revision:'reviewed',new:0,sent:0,uncertain:0,changed:0,removed:1,
      quality:92,metadata:'Location',gps_by_state:{new:0,changed:0,uncertain:0,sent:0,removed:1},
      filenames:{removed:['owl.jpg']}},
    {job_id:'job'},
  ];
  const fetch = async (url, options) => {
    if (options.body) posted.push(JSON.parse(options.body));
    return {ok:true,json:async () => responses.shift()};
  };
  const context = vm.createContext({document,fetch,AbortController,Option:Element});
  vm.runInContext(script,context);
  context.bindGoogleUpload(async () => ({album:'Trip',comparison:{revision:'album'},format:'jpg'}),()=>{});
  await start.click();
  const [dialog] = body.children;
  const [album] = dialog.find('input');
  assert.equal(album.value,'Trip');
  assert(album.readOnly);
  await dialog.find('button')[1].click();
  const [, send] = dialog.find('button');
  assert(send.disabled);
  dialog.find('input')[0].toggle();
  await send.click();
  assert(posted[1].restore_removed);
  assert.equal(posted[1].comparison.revision,'album');
});

test('eBird comparison ignores an old checklist, selects each photo once and keeps credentials out of export', async () => {
  const reads = [];
  const plans = [];
  const context = comparisonContext({
    dialog:{open:true}, modal:new Element('section'), panel:() => 1, dialogGeneration:1,
    panelSignal:()=>undefined,
    entry:(placeholder,value) => Object.assign(new Element('input'),{placeholder,value,validity:{valid:true}}),
    request:async (path,body,signal,headers)=>{
      if (path === 'ebird/compare') return new Promise(resolve=>reads.push({body,headers,resolve}));
      assert.equal(path,'library/preview');
      plans.push(body);
      return {token:'manifest',count:body.selection.length};
    },
    jobSettings:(...args)=>plans.push(args[4]),
  });
  vm.runInContext(readFileSync('vireo/static/library/ebird.js','utf8')
    .replace(/^import .*$/gm,'').replaceAll('export function','function'),context);
  const tools = new Element('div');
  const scope = {catalog:1,saved_id:12,revision:2};
  const signal = new AbortController().signal;
  const refresh = () => context.compareSpecies(tools,scope,{},signal,()=>{},refresh);
  refresh();
  const [picker] = tools.find('select');
  picker.value = 'ebird';
  picker.dispatchEvent(new Event('change'));
  const [id,key] = context.results.find('input');
  key.value = 'private-key';
  for (const sub of ['S1','S2']) {
    id.value = sub;
    id.dispatchEvent(new Event('input'));
    await context.results.find('button')[0].click();
  }
  assert.equal(reads[1].headers['X-eBirdApiToken'],key.value);
  assert.deepEqual(reads[1].body.library_source,scope);
  const sample = {timestamp:'2026-01-01T08:00',state:'ready',photo_id:1,meters:40};
  const rows = [
    {...sample,label:'Grebe',code:'a'}, {...sample,label:'Coot',code:'b'},
    {...sample,photo_id:2,state:'review',code:'c'}, {...sample,photo_id:3,mark:'receipt',code:'d'},
    {...sample,photo_id:4,state:'local'},
  ];
  reads[1].resolve({catalog:1,checklist:'S2',start:sample.timestamp,rows});
  await setImmediate();
  reads[0].resolve({catalog:1,checklist:'S1',start:sample.timestamp,rows:[]});
  await setImmediate();
  const boxes = context.results.find('input').filter(el=>el.type==='checkbox');
  assert.deepEqual(boxes.map(el=>el.checked),[true,false,false]);
  boxes[1].toggle();
  assert.deepEqual(boxes.map(el=>el.checked),[false,true,false]);
  await context.results.find('button').find(b=>b.textContent === 'Review 1 selected…').click();
  assert.deepEqual(Array.from(plans[0].selection),[1]);
  assert.equal(plans[1].ebird.checklist,'S2');
  assert.equal(plans[1].ebird.photos[0].label,'Coot');
  assert(!JSON.stringify(plans).includes(key.value));
});
