import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function harness({desktop = true, clipboard = true} = {}) {
  const launches = [], copies = [], requests = [];
  class Element {
    constructor() { this.dataset = {}; }
    addEventListener(name, handler) { this[name] = handler; }
    showModal() { this.open = true; }
    close() { this.open = false; }
    select() { this.selected = true; }
    focus() {}
    setSelectionRange() {}
    closest() { return this; }
    getAttribute() { return this.id; }
    querySelectorAll() { return [agent]; }
  }
  const agent = new Element();
  agent.dataset.assistant = 'claude';
  const elements = {};
  const get = id => elements[id] ??= new Element();
  const bridge = {invoke: async (name, args) => { launches.push([name, args]); throw Error('uninstalled'); }};
  const context = vm.createContext({
    Element, HTMLDialogElement: Element, HTMLElement: Element, HTMLButtonElement: Element,
    HTMLTextAreaElement: Element, jobsElement: get,
    window: desktop ? {__TAURI_INTERNALS__: bridge} : {},
    navigator: clipboard ? {clipboard: {writeText: text => copies.push(text)}} : {},
    safeFetch: (url, opts) => new Promise((resolve, reject) => requests.push({url, opts, resolve, reject})),
  });
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/jobs/troubleshoot.js', 'utf8')), context);
  context.bindTroubleshooting();
  const open = id => get('jobDetailPane').click({target: Object.assign(new Element(), {id})});
  return {get, agent, requests, open, launches, copies};
}

const data = {summary: 'Import failed', case_id: 'a'.repeat(32), context: {version: '1.2', os: 'Linux'}};

test('preview stays local and a connected launch only passes the assistant and case reference', async () => {
  const h = harness();
  const ready = h.open('job#1');
  assert.equal(h.requests[0].url, '/api/jobs/job%231/troubleshoot');
  assert.equal(h.requests[0].opts.method, 'POST');
  h.requests[0].resolve(data);
  await ready;
  assert.equal(h.launches.length + h.copies.length, 0);
  assert.match(h.get('troubleText').value, /Import failed/);
  await h.agent.click();
  assert.deepEqual(JSON.parse(JSON.stringify(h.launches)), [
    ['open_troubleshooting_chat', {assistant: 'claude', caseId: data.case_id}],
  ]);
  assert.match(h.get('troubleStatus').textContent, /Could not open/);
  await h.get('copyCase').click();
  assert.ok(h.copies[0].includes(data.case_id));
  assert.doesNotMatch(h.copies[0], /Import failed/);
  await h.get('copyTrouble').click();
  assert.equal(h.copies[1], h.get('troubleText').value);
  assert.ok(!h.copies[1].includes(data.case_id));
  let reviews = 0;
  h.get('reportToggle').click = () => reviews++;
  h.get('reportTrouble').click();
  assert.equal(reviews, 1);
  assert.equal(h.get('reportDescription').value.trim(), data.summary);
  assert.equal(h.requests.length, 1);
});

test('reopening ignores stale previews and works without a desktop bridge or clipboard', async () => {
  const h = harness({desktop: false, clipboard: false});
  assert.ok(h.agent.hidden);
  const first = h.open('first');
  h.get('troubleshoot').close();
  const second = h.open('second');
  h.requests[1].resolve(data);
  await second;
  h.requests[0].resolve({...data, summary: 'wrong case'});
  await first;
  await h.get('copyTrouble').click();
  assert.ok(h.get('troubleText').selected);
  assert.match(h.get('troubleText').value, /Import failed/);
  h.get('troubleshoot').close();
  const third = h.open('third');
  h.requests[2].reject(Error('gone'));
  await third;
  assert.ok(h.get('troubleOptions').hidden);
  assert.equal(h.get('troubleText').value, '');
});
