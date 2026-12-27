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
