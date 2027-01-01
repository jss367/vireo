import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

function source(file) {
  return moduleAsScript(readFileSync(new URL('../../vireo/static/' + file + '.js', import.meta.url), 'utf8'));
}

function keyboard() {
  const listeners = new Set();
  class Element {
    constructor(tagName) { this.tagName = tagName; }
    closest() { return null; }
  }
  const context = vm.createContext({
    console, HTMLElement: Element, Element, navigator: {platform:'MacIntel'},
    document: {
      body:{style:{}}, activeElement:null, querySelector: () => null,
      addEventListener: (type, cb) => { if (type === 'keydown') listeners.add(cb); },
      removeEventListener: (type, cb) => listeners.delete(cb),
    },
  });
  context.window = context;
  for (const file of ['keymap', 'shortcuts/commands', 'shortcuts/labels']) vm.runInContext(source(file), context);
  context.matchesShortcut = context.Keymap.matchesShortcut;
  context.vireoShortcutDefaults = context.defaultsFor;
  context.key = (key, overrides = {}) => {
    const event = {key, target:new Element('DIV'), preventDefault() { this.defaultPrevented = true; },
      stopImmediatePropagation() { this.stopped = true; }, stopPropagation() {}, ...overrides};
    for (const fn of listeners) { fn(event); if (event.stopped) break; }
    return event;
  };
  return context;
}

test('all navigation destinations and inherited commands have labels and collision-free defaults', () => {
  const ctx = keyboard();
  const pages = Array.from(source('navbar-tabs').matchAll(/\{id: '([\w-]+)',\s+label: '[^']+',\s+href: '/g), m => m[1]);
  const defaults = vm.runInContext('BINDINGS', ctx);
  assert.deepEqual(Object.keys(defaults.navigation).sort(), pages.sort());
  for (const [context, actions] of Object.entries(defaults)) {
    const expected = context === 'pipeline_rapid_review' ? ctx.effectiveRapidBindings({}) : actions;
    const labels = vm.runInContext('SHORTCUT_LABELS.' + context, ctx);
    assert.deepEqual(Object.keys(labels).filter(k => k !== '_title').sort(), Object.keys(expected).sort());
    for (const [action, key] of Object.entries(expected)) {
      assert.equal(ctx.collision(context, action, key, {}), null, context + '.' + action);
    }
  }
  assert.match(ctx.collision('browse','flag','s',{}), /Review queues/);
  assert.equal(ctx.collision('browse','flag','s',{pipeline_rapid_review:{pick:''}}), null);
  assert.match(ctx.collision('navigation','review','ctrl+f',{}), /Find/);
  assert.match(ctx.collision('navigation','review','ctrl+shift+p',{}), /Run Process/);
  assert.match(ctx.collision('browse','reject','f',{}), /Fullscreen/);
  assert.match(ctx.collision('browse','rate_0','0',{}), /Fit/);
  assert.equal(ctx.collision('browse','clear_grid','0',{}), null);
});

test('logical digits, shifted symbols, literal Control, and text composition are distinguished', () => {
  const {Keymap:k} = keyboard();
  assert.equal(k.shortcutFromEvent({key:')',code:'Digit0',shiftKey:true}), 'shift+0');
  assert.equal(k.shortcutFromEvent({key:'0',code:'Digit0',shiftKey:true}), '0');
  assert.equal(k.shortcutFromEvent({key:'5',code:'Digit5',shiftKey:true}), '5');
  assert.equal(k.shortcutFromEvent({key:' ',altKey:true}), 'alt+space');
  assert.equal(k.shortcutFromEvent({key:'+',shiftKey:true}), 'plus');
  assert.equal(k.shortcutFromEvent({key:'?',shiftKey:true}), '?');
  assert.equal(k.shortcutFromEvent({key:'x',isComposing:true}), '');
  assert.equal(k.shortcutFromEvent({key:'x',getModifierState:() => true}), '');
  assert.ok(k.matchesShortcut({key:'Tab',ctrlKey:true},'control+tab'));
  assert.ok(!k.matchesShortcut({key:'Tab',metaKey:true},'control+tab'));
  assert.ok(!k.matchesShortcut({key:'z',metaKey:true},'z'));
});

test('held keys repeat movement only and one Escape closes one layer', () => {
  const ctx = keyboard();
  const calls = [];
  for (const key of ['x', 'ctrl+enter', 'arrowright']) {
    ctx.Keymap.register('queue', {key, repeat:key === 'arrowright', action:() => calls.push(key)});
  }
  ctx.Keymap.setScope('queue');
  ctx.key('x');
  ctx.key('x',{repeat:true});
  ctx.key('Enter',{metaKey:true,repeat:true});
  ctx.key('ArrowRight',{repeat:true});
  ctx.key('x',{isComposing:true});
  ctx.document.activeElement = new ctx.Element('INPUT');
  ctx.key('x');
  ctx.Keymap.pushEsc(() => calls.push('photo'));
  ctx.Keymap.pushEsc(() => calls.push('palette'));
  ctx.key('Escape');
  ctx.key('Escape',{repeat:true});
  assert.deepEqual(calls, ['x','arrowright','palette']);
  ctx.key('Escape');
  assert.equal(calls.at(-1), 'photo');
});

test('a burst honors shared overrides and cannot turn arrows, repeats or undo into decisions or zoom', () => {
  const ctx = keyboard();
  vm.runInContext(source('burst-review/keyboard'),ctx);
  ctx._vireoShortcuts = {browse:{flag:'alt+p',reject:'x',unflag:'',zoom:'z'}};
  const calls = [];
  const actions = new Proxy({}, {get:(_, name) => () => calls.push(name)});
  const press = (key, mods) => ctx.handleBurstKey(ctx.key(key,mods),actions);
  press('ArrowUp'); press('ArrowDown'); press('u'); press('p'); press('p',{altKey:true});
  press('x',{repeat:true}); press('z',{metaKey:true}); press('z',{ctrlKey:true}); press('Enter');
  press('ArrowRight',{repeat:true}); press('z'); press('x');
  ctx.document.querySelector = () => ({});
  press('x');
  assert.deepEqual(calls,['pick','step','zoom','reject']);
});

test('Lightbox fit, clear rating, colors and photo flags never write to an incoming frame', () => {
  const ctx = keyboard();
  const events = [];
  Object.assign(ctx, {
    location:{pathname:'/library'}, navbarState:{shortcuts:{}}, lbState:{},
    lightboxKeyMatchesConfiguredBrowseShortcut:() => false,
    vireoLightboxSession:{displayedPhotoId:() => 1, requestedPhotoId:() => 1},
    vireoLightboxViewport:{fit:() => events.push('fit')},
    _lbGuardMarks:() => false, _lbApplyFlag:(id, value) => events.push([id,value]),
    applyLightboxRating:n => events.push(n), color:([id], value) => events.push([id,value]),
    HTMLInputElement:class {},
  });
  ctx.document.getElementById = id => id === 'lightboxOverlay' ? {classList:{contains:() => true}} : null;
  vm.runInContext(source('lightbox/keyboard'), ctx);
  ctx.bindLightboxKeyboard();
  ctx.key('0'); ctx.key(')',{shiftKey:true,code:'Digit0'}); ctx.key('6'); ctx.key('x');
  ctx.key('x',{repeat:true}); ctx.key('4',{target:new ctx.Element('TEXTAREA')});
  ctx.vireoLightboxSession.requestedPhotoId = () => 2;
  ctx.key('x'); ctx.key('7'); ctx.key('2');
  assert.deepEqual(events,['fit',0,[1,'red'],[1,'rejected']]);
});

test('Escape cancels recording even over a pending Escape callback and Backspace explicitly clears', () => {
  const ctx = keyboard();
  let saves = 0;
  Object.assign(ctx, {
    state:{currentShortcuts:{review:{reject:'r'}}}, renderShortcutsEditor() {}, saveShortcuts:() => saves++,
    pauseKeymapDispatch:ctx.Keymap.pauseDispatch, resumeKeymapDispatch:ctx.Keymap.resumeDispatch, findConflict:() => null,
  });
  vm.runInContext(source('shortcuts/capture'),ctx);
  ctx.document.getElementById = () => null;
  const button = {focus(){},classList:{add(){},remove(){}},addEventListener(){},removeEventListener(){}};
  ctx.Keymap.pushEsc(() => assert.fail('recording dismissed the underlying dialog'));
  ctx.startCapture(button,'review','reject');
  ctx.key('Escape');
  assert.equal(ctx.state.currentShortcuts.review.reject, 'r');
  assert.equal(ctx.Keymap.isDispatchPaused(), false);
  ctx.startCapture(button,'review','reject');
  ctx.key('Backspace');
  assert.equal(ctx.state.currentShortcuts.review.reject, '');
  assert.equal(saves, 1);
});

test('closing the command palette restores focus and leaves the background Escape owner intact', () => {
  const ctx = keyboard();
  const calls = [];
  const opener = new ctx.HTMLElement('BUTTON');
  opener.isConnected = true;
  opener.focus = () => calls.push('opener');
  ctx.document.activeElement = opener;
  ctx.renderCommandPalette = () => {};
  const input = {focus:() => calls.push('input')};
  const overlay = {removeAttribute() {},setAttribute() {calls.push('closed');}};
  ctx.document.getElementById = id => id === 'commandPalette' ? overlay : input;
  vm.runInContext(source('navbar-command-palette-open'),ctx);
  ctx.Keymap.pushEsc(() => calls.push('background'));
  ctx.revealCommandPalette();
  ctx.key('Escape');
  assert.deepEqual(calls,['input','closed','opener']);
  ctx.key('Escape');
  assert.equal(calls.at(-1),'background');
});

test('queue history owns empty undo and redo as well as a named staged decision', () => {
  const ctx = keyboard();
  let hooks;
  Object.assign(ctx,{
    rapid:{items:[{id:4,filename:'bird.jpg'}],history:[],seeded:true},
    registerPageHooks:value => { hooks = value; }, leaveReview() {}, isQueuePromptOpen:() => false,
    undoLast:() => ctx.rapid.history.pop(),
  });
  vm.runInContext(source('pipeline-rapid-review/loading'),ctx);
  ctx.registerRapidHistoryHooks();
  assert.equal(hooks.localHistoryStatus('undo').available,false);
  assert.equal(hooks.changeLocalHistory('undo'),false);
  ctx.rapid.history.push({id:4});
  assert.match(hooks.localHistoryStatus('undo').description,/bird.jpg/);
  assert.equal(hooks.changeLocalHistory('redo'),false);
  assert.equal(hooks.changeLocalHistory('undo'),true);
  assert.equal(hooks.changeLocalHistory('undo'),false);
});
