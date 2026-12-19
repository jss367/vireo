import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

// settings/claude-desktop.js is an ES module: its imports (safeFetch,
// showToast) come from the context.
const source = moduleAsScript(readFileSync(
  new URL('../../vireo/static/settings/claude-desktop.js', import.meta.url), 'utf8'));
const ids = ['claudeDesktopStatus', 'claudeDesktopAddButton', 'claudeDesktopRemoveButton',
  'claudeDesktopDownload', 'claudeDesktopManual'];

function harness(safeFetch) {
  const elements = Object.fromEntries(ids.map(id => [id, {textContent: '', hidden: true, disabled: false, open: false}]));
  const toasts = [];
  const ctx = vm.createContext({document: {getElementById: id => elements[id]}, safeFetch,
    showToast: (message, kind) => toasts.push([kind, message]), Error});
  vm.runInContext(source, ctx);
  return {ctx, elements, toasts};
}

const visible = h => ['claudeDesktopAddButton', 'claudeDesktopRemoveButton', 'claudeDesktopDownload']
  .filter(id => !h.elements[id].hidden);

test('each state shows its sentence and only the controls that apply', async () => {
  const cases = [
    ['not_added', ['claudeDesktopAddButton'], /Not added yet/],
    ['added', ['claudeDesktopRemoveButton'], /quit and reopen Claude Desktop/],
    ['different', ['claudeDesktopAddButton', 'claudeDesktopRemoveButton'], /\/old\/vireo-server, not this installation/],
    ['not_found', ['claudeDesktopDownload'], /isn’t on this computer/],
    ['unreadable', [], /left it unchanged\. Fix it in Claude Desktop/],
    ['unsupported', [], /isn’t available for this operating system/],
  ];
  for (const [state, controls, sentence] of cases) {
    const h = harness(async () => ({state, entry: {command: '/old/vireo-server'},
      message: 'Claude Desktop’s settings file is not valid JSON, so Vireo left it unchanged.'}));
    await h.ctx.loadClaudeDesktopStatus();
    assert.deepEqual(visible(h), controls, state);
    assert.match(h.elements.claudeDesktopStatus.textContent, sentence, state);
    assert.equal(h.elements.claudeDesktopManual.open, state === 'unreadable' || state === 'unsupported', state);
  }
  const h = harness(async () => ({state: 'different', entry: {command: '/old'}}));
  await h.ctx.loadClaudeDesktopStatus();
  assert.equal(h.elements.claudeDesktopAddButton.textContent, 'Update Claude Desktop');
});

test('adding shows the new state, the backup and one toast', async () => {
  const calls = [];
  const h = harness(async (url, init) => {
    calls.push([url, init && init.method]);
    return {state: 'added', changed: true, backed_up: true,
      backup_path: '/Users/me/Claude/claude_desktop_config.json.vireo-backup'};
  });
  await h.ctx.addToClaudeDesktop();
  assert.deepEqual(calls, [['/api/system/claude-desktop', 'POST']]);
  assert.deepEqual(visible(h), ['claudeDesktopRemoveButton']);
  assert.match(h.elements.claudeDesktopStatus.textContent, /saved the previous settings file as .*vireo-backup/);
  assert.deepEqual(h.toasts.map(t => t[0]), ['success']);
  assert.equal(h.elements.claudeDesktopAddButton.disabled, false);
});

test('an add that changed nothing raises no toast', async () => {
  const h = harness(async () => ({state: 'added', changed: false, backed_up: false}));
  await h.ctx.addToClaudeDesktop();
  assert.deepEqual(h.toasts, []);
});

test('a refused change shows the server’s reason and the file’s state', async () => {
  const h = harness(async () => {
    throw Object.assign(new Error('Claude Desktop’s settings file changed while Vireo was editing it.'),
      {status: 409, body: {state: 'not_added'}});
  });
  await h.ctx.addToClaudeDesktop();
  assert.deepEqual(h.toasts, [['error', 'Claude Desktop’s settings file changed while Vireo was editing it.']]);
  assert.deepEqual(visible(h), ['claudeDesktopAddButton']);
  assert.equal(h.elements.claudeDesktopAddButton.disabled, false);
});

test('a status request that fails points to the manual setup', async () => {
  const h = harness(async () => { throw new Error('boom'); });
  await h.ctx.loadClaudeDesktopStatus();
  assert.match(h.elements.claudeDesktopStatus.textContent, /add Vireo by hand below/);
  assert(!h.elements.claudeDesktopStatus.textContent.includes('boom'));
});
