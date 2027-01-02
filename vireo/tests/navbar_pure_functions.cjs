// Unit tests for pure helpers in the shared navbar scripts (vireo/static/navbar-*.js).
// Each helper is lifted out of the file the browser actually loads and run in
// an isolated context, so a change to the shipped code is what gets tested.
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');

const STATIC = 'vireo/static/';
function source(file) {
  return [].concat(file).map(f => fs.readFileSync(STATIC + f, 'utf8')).join('\n');
}
function fn(file, name) {
  const found = source(file).match(new RegExp('(?:async )?function ' + name + '\\([^]*?\\n\\}'));
  assert(found, file + ': function ' + name);
  return found[0];
}
function decl(file, name) {
  const found = source(file).match(new RegExp('(?:var|let|const) ' + name + ' = [^]*?;\\n'));
  assert(found, file + ': declaration ' + name);
  return found[0];
}
function load(parts, globals) {
  const ctx = vm.createContext(Object.assign({}, globals));
  vm.runInContext(parts.join('\n'), ctx);
  return ctx;
}

const tests = [];
function test(name, body) { tests.push([name, body]); }

const inspector = 'navbar-pipeline-inspector.js';
const banners = 'navbar-folder-banners.js';
const helpers = 'navbar-shared-helpers.js';

test('the inspector distinguishes a part crop from an independent species prediction', () => {
  const ctx = load(['matchRunVerdict', 'renderMatchScoreTable'].map(name => fn(inspector, name)), {
    escapeHtml: String, escapeAttr: String, backgroundCell: () => '', formatMatchScore: String,
  });
  const html = ctx.renderMatchScoreTable([{
    detection_id: 2, part_of: 1, top_species: 'Mexican Duck', detector_model: 'megadetector-v6',
  }], {1: 1});
  assert.match(html, /Mexican Duck/);
  assert.match(html, /part of #1/);
  assert.match(html, /excluded from species suggestions/);
  assert.equal(ctx.matchRunVerdict({part_of: 1, is_current: false}).label, 'superseded');
});

test('a repeated background warning names the conflicting guesses and escapes them once', () => {
  const ctx = load(['highlightsRoleText', 'regionDetectorText', 'renderRegionTable'].map(name => fn(inspector, name)), {
    escapeHtml: value => String(value).replaceAll('&', '&amp;').replaceAll('<', '&lt;'),
  });
  const html = ctx.renderRegionTable([{
    number: 2, detector_confidence: 0.72, top_species: 'Serval', top_confidence: 0.96,
    highlights_role: 'conflicting_labels', conflicting_labels: ['Serval', 'Wild Boar', 'A & B <test>'], nearby_dismissals: 2,
  }], 50);
  assert.match(html, /Possible background.*Serval, Wild Boar, A &amp; B &lt;test>.*Omitted from species suggestions/);
  assert.match(html, /2 other photos were marked “Not an animal”/);
  assert.doesNotMatch(html, /<test>|&amp;amp;/);
});

test('detection-only pipeline describes the crop without claiming classification ran', () => {
  const content = {innerHTML: ''};
  const ctx = load([
    ...[
      'boxStyle', 'regionNumbers', 'highlightsRoleText', 'regionDetectorText', 'renderRegionTable',
      'renderDetectionImage', 'renderDetectionStep', 'formatMatchScore', 'renderPredictionTable',
      'renderOriginalStep', 'renderCropStep', 'renderPredictionContext', 'renderNoPredictionsNote',
      'renderClassificationStep', 'renderQualityStep', 'renderKeywordsStep', 'renderPipeline',
    ].map(name => fn(inspector, name)),
  ], {
    document: {getElementById: () => content},
    escapeHtml: value => String(value),
    renderMatchSummary: () => '',
    renderMatchScoreTable: () => '',
  });
  ctx.renderPipeline({
    filename: 'bird.jpg',
    detection_box: {x: 0.25, y: 0.25, w: 0.5, h: 0.5},
    detection_conf: 0.9,
    crop_box: {x: 0, y: 0, w: 1, h: 1},
    predictions: [],
    classification_diagnostics: {classifier_run_count: 0},
  }, 42);
  assert.match(content.innerHTML, /Solid box = detection, dashed box = classifier crop/);
  assert.match(content.innerHTML, /No predictions yet &mdash; run classification first/);
  assert.doesNotMatch(content.innerHTML, /sent to classifier/);
  assert.match(content.innerHTML, /class="pipeline-crop-box" style="left:0%;top:0%;width:100%;height:100%;"/);
  assert.match(content.innerHTML, /class="pipeline-crop-box"[^>]*><\/div><\/div><div class="pipeline-img-label">/);
});

test('a blank frame says why detection and identification did not run', () => {
  const content = {innerHTML: ''};
  const render = diagnostics => {
    const ctx = load([
      'boxStyle', 'regionNumbers', 'highlightsRoleText', 'regionDetectorText', 'renderRegionTable',
      'renderDetectionImage', 'renderDetectionStep', 'formatMatchScore', 'renderPredictionTable',
      'renderOriginalStep', 'renderCropStep', 'renderPredictionContext', 'blankFrameNote',
      'renderNoPredictionsNote', 'renderClassificationStep', 'renderQualityStep', 'renderKeywordsStep',
      'renderPipeline',
    ].map(name => fn(inspector, name)), {
      document: {getElementById: () => content},
      escapeHtml: value => String(value),
      renderMatchSummary: () => '',
      renderMatchScoreTable: () => '',
    });
    ctx.renderPipeline({filename: 'frame.jpg', predictions: [], classification_diagnostics: diagnostics}, 42);
    return content.innerHTML;
  };
  const blank = render({blank_frame: true});
  assert.match(blank, /Blank frame: every pixel has the same brightness, so there is nothing to detect or identify\. Subject detection was not run on it\./);
  assert.match(blank, /so there is nothing to detect or identify\. Species identification was not run on it\./);
  assert.doesNotMatch(blank, /No subject detected|run classification first/);
  // An empty scene with content keeps the ordinary wording.
  const empty = render({blank_frame: false});
  assert.match(empty, /No subject detected/);
  assert.match(empty, /No predictions yet &mdash; run classification first/);
  assert.doesNotMatch(empty, /Blank frame/);
});

test('detection image omits both crop box and crop legend when no crop exists', () => {
  const ctx = load([fn(inspector, 'boxStyle'), fn(inspector, 'renderDetectionImage')]);
  for (const crop of [undefined, null, {x: null}]) {
    const html = ctx.renderDetectionImage(42, {x: 0, y: 0.25, w: 0.5, h: 0.5}, crop);
    assert.match(html, /class="pipeline-det-box" style="left:0%;top:25%;width:50%;height:50%;"/);
    assert.match(html, /class="pipeline-img-label">Solid box = detection<\/div>/);
    assert.doesNotMatch(html, /pipeline-crop-box|dashed box|classifier/);
    assert.match(html, /class="pipeline-det-box"[^>]*><\/div><\/div><div class="pipeline-img-label">/);
  }
});

test('detection image numbers every retained region without inventing a crop', () => {
  const ctx = load([fn(inspector, 'boxStyle'), fn(inspector, 'renderDetectionImage')]);
  const box = {x: 0.1, y: 0.2, w: 0.3, h: 0.4};
  const regions = [
    {number: 1, is_subject: true, box},
    {number: 2, is_subject: false, box: {x: 0.6, y: 0, w: 0.1, h: 1}},
  ];
  for (const crop of [undefined, box]) {
    const html = ctx.renderDetectionImage(42, box, crop, regions);
    assert.match(html, /pipeline-det-box[^]*pipeline-region-tag">1/);
    assert.match(html, /pipeline-region-box[^]*pipeline-region-tag">2/);
    assert.match(html, /Bold box = subject; other numbered boxes = retained regions/);
    assert.equal(html.includes('dashed box = classifier crop'), !!crop);
    assert.equal(html.includes('pipeline-crop-box'), !!crop);
    assert.doesNotMatch(html, /sent to the classifier/);
  }
});

const lightboxControls = 'lightbox/controls.js';
const contextMenu = 'navbar-report-context-menu.js';

test('lightbox interaction remembers its external opener before locking scroll', () => {
  class Element {}
  const opener = new Element();
  const state = {};
  let locked = 0;
  const ctx = load([fn(lightboxControls, 'beginLightboxInteraction')], {
    HTMLElement: Element, document: {activeElement: opener}, lbState: state,
    Keymap: {lockBodyScroll: () => { locked++; }},
  });
  ctx.beginLightboxInteraction();
  assert.equal(state.returnFocus, opener);
  assert.equal(locked, 1);
});

test('overlay focus restoration skips unavailable targets and uses a usable page fallback', () => {
  const focused = [];
  const target = name => ({name, isConnected: true, disabled: false, inert: false, visible: true,
    matches() { return this.disabled; }, closest() { return this.inert; },
    getClientRects() { return this.visible ? [{}] : []; },
    focus: () => focused.push(name)});
  const opener = target('opener');
  const fallback = target('page');
  const ctx = load([fn(helpers, 'restoreOverlayFocus')], {
    document: {body: {}, querySelector: () => fallback},
    getComputedStyle: element => ({visibility: element.visible ? 'visible' : 'hidden'}),
  });
  ctx.restoreOverlayFocus(opener);
  assert.deepEqual(focused, ['opener']);
  for (const key of ['isConnected', 'disabled', 'inert', 'visible']) {
    const invalid = target('invalid');
    invalid[key] = key === 'disabled' || key === 'inert';
    ctx.restoreOverlayFocus(invalid);
    assert.equal(focused.at(-1), 'page');
  }
  fallback.inert = true;
  const count = focused.length;
  ctx.restoreOverlayFocus(null);
  assert.equal(focused.length, count, 'never focus an inert fallback behind another dialog');
});

for (const [file, openName, closeName, prefix, overlayId] of [
  [inspector, 'openPipeline', 'closePipeline', '_pipeline', 'pipelineOverlay'],
  ['navbar-similar-photos.js', 'findSimilar', 'closeSimilar', '_similar', 'similarOverlay'],
]) {
  test(closeName + ' restores the original page focus without stealing newer external focus', () => {
    class Element {}
    const opener = new Element();
    const closeButton = new Element();
    const otherControl = new Element();
    const document = {activeElement: opener, getElementById: id => id === overlayId ? overlay : {}};
    const overlay = {classList: {add() {}, remove() {}}, contains: target => target === closeButton};
    const restored = [];
    let token = 0;
    const ctx = load([fn(file, openName), fn(file, closeName)], {
      HTMLElement: Element, document, [prefix + 'EscToken']: null, [prefix + 'ReturnFocus']: null,
      Keymap: {pushEsc: () => ++token, popEsc() {}, lockBodyScroll() {}, unlockBodyScroll() {}},
      safeFetch: () => new Promise(() => {}),
      restoreOverlayFocus: target => { restored.push(target); document.activeElement = target; },
    });
    ctx[openName](1);
    document.activeElement = closeButton;
    ctx[openName](2);
    ctx[closeName]();
    assert.deepEqual(restored, [opener], 'reopening must not replace the original return target');
    ctx[openName](3);
    document.activeElement = otherControl;
    ctx[closeName]();
    assert.deepEqual(restored, [opener]);
    assert.equal(document.activeElement, otherControl);
  });
}

test('context-menu rows and chips activate from the keyboard but disabled actions do not', () => {
  const calls = [];
  function element() {
    return {
      attributes: {}, handlers: {}, dataset: {}, children: [],
      setAttribute(name, value) { this.attributes[name] = value; },
      addEventListener(name, callback) { this.handlers[name] = callback; },
      appendChild(child) { this.children.push(child); },
      click() { this.handlers.click?.({stopPropagation() {}}); },
    };
  }
  const ctx = load([fn(contextMenu, 'prepareContextMenuItem'), fn(contextMenu, '_renderItem')], {
    document: {createElement: element}, window: {},
    closeContextMenu: () => calls.push('close'),
  });
  for (const chips of [false, true]) {
    for (const disabled of [false, true]) {
      const item = {label: 'Action', title: 'Accessible action', disabled,
        onClick: () => calls.push('action')};
      const rendered = ctx._renderItem(chips ? {chips: [item]} : item);
      const target = chips ? rendered.children[0] : rendered;
      assert.equal(target.attributes.role, 'menuitem');
      assert.equal(target.attributes['aria-disabled'], String(disabled));
      assert.equal(target.tabIndex, disabled ? -1 : 0);
      if (chips) assert.equal(target.attributes['aria-label'], 'Accessible action');
      for (const key of ['Enter', ' ']) {
        calls.length = 0;
        target.handlers.keydown({key,
          preventDefault: () => calls.push('prevent'),
          stopPropagation: () => calls.push('stop')});
        assert.deepEqual(calls, disabled ? [] : ['prevent', 'stop', 'close', 'action']);
      }
    }
  }
});

test('context-menu arrows wrap and dismissal restores the keyboard opener', () => {
  const document = {activeElement: null, removeEventListener() {}};
  const opener = {isConnected: true, focus: () => { document.activeElement = opener; }};
  const items = [0, 1, 2].map(() => ({closest: () => menu, focus() { document.activeElement = this; }}));
  const child = {closest: () => submenu, focus() { assert.fail('focused a child of a different menu'); }};
  const submenu = {};
  let removed = false;
  const popped = [];
  const menu = {
    querySelectorAll: selector => { assert.match(selector, /aria-disabled/); return [...items, child]; },
    contains: target => items.includes(target),
    closest: () => null,
    remove: () => { removed = true; },
  };
  const ctx = load([fn(contextMenu, 'navigateContextMenu'), fn(contextMenu, 'closeContextMenu')], {
    document, Element: class {}, window: {removeEventListener() {}}, _outside() {},
    _ctxEl: menu, _ctxReturnFocus: opener, _ctxEscToken: 7, _ctxDismiss: null,
    Keymap: {popEsc: token => popped.push(token)},
  });
  const press = key => ctx.navigateContextMenu({key, preventDefault() {}, stopPropagation() {}});
  press('ArrowDown'); assert.equal(document.activeElement, items[0]);
  press('ArrowUp'); assert.equal(document.activeElement, items[2]);
  press('Home'); assert.equal(document.activeElement, items[0]);
  press('End'); assert.equal(document.activeElement, items[2]);
  press('ArrowDown'); assert.equal(document.activeElement, items[0]);
  press('Tab');
  assert(removed);
  assert.equal(document.activeElement, opener);
  assert.equal(ctx._ctxEl, null);
  assert.deepEqual(popped, [7]);
});

test('lightbox keyboard context-menu keys use the image position and focus the first action', () => {
  const events = [];
  let focused = 0;
  let rect = {left: 10, top: 20, right: 210, bottom: 120, width: 200, height: 100};
  let wrapper = {left: 0, top: 0, right: 800, bottom: 600};
  const image = {
    getBoundingClientRect: () => rect,
    dispatchEvent: event => events.push(event),
  };
  const ctx = load([fn(lightboxControls, 'openLightboxKeyboardMenu')], {
    document: {getElementById: id => id === 'lightboxImg' ? image : {getBoundingClientRect: () => wrapper},
      querySelector: () => ({focus: () => { focused++; }})},
    window: {innerWidth: 800, innerHeight: 600},
    MouseEvent: function(type, options) { Object.assign(this, {type}, options); },
  });
  for (const [key, shiftKey] of [['F10', true], ['ContextMenu', false], ['F10', false]]) {
    ctx.openLightboxKeyboardMenu({key, shiftKey, preventDefault() {}, stopPropagation() {}});
  }
  assert.equal(events.length, 2);
  assert.equal(focused, 2);
  for (const event of events) {
    assert.equal(event.type, 'contextmenu');
    assert.equal(event.clientX, 110);
    assert.equal(event.clientY, 70);
  }
  for (const [bounds, x, y] of [
    [{left: -900, top: -900, right: 100, bottom: 100, width: 1000, height: 1000}, 50, 50],
    [{left: 700, top: 500, right: 1700, bottom: 1500, width: 1000, height: 1000}, 750, 550],
  ]) {
    rect = bounds;
    ctx.openLightboxKeyboardMenu({key: 'ContextMenu', preventDefault() {}, stopPropagation() {}});
    assert.equal(events.at(-1).clientX, x);
    assert.equal(events.at(-1).clientY, y);
  }
  wrapper = {left: 0, top: 0, right: 750, bottom: 550};
  ctx.openLightboxKeyboardMenu({key: 'ContextMenu', preventDefault() {}, stopPropagation() {}});
  assert.equal(events.at(-1).clientX, 725);
  assert.equal(events.at(-1).clientY, 525);
  rect = {left: -200, top: -200, right: -100, bottom: -100, width: 100, height: 100};
  ctx.openLightboxKeyboardMenu({key: 'ContextMenu', preventDefault() {}, stopPropagation() {}});
  assert.equal(events.length, 5, 'an entirely hidden image has no visible anchor');
  assert.equal(focused, 5);
  assert.match(fs.readFileSync('vireo/templates/_navbar.html', 'utf8'),
    /<img id="lightboxImg"[^>]*tabindex="0"[^>]*aria-haspopup="menu"/);
});

for (const [label, tool] of [['Find similar', 'similar'], ['Show processing steps', 'pipeline']]) {
  test(label + ' resolves the visible photo at click time before closing its session', () => {
    let displayed = 11;
    let requested = 11;
    const calls = [];
    const ctx = load([
      fn(lightboxControls, 'buildLightboxContextMenu'), fn(lightboxControls, 'openTool'),
      fn(lightboxControls, 'leaveFullscreenForDialog'),
      fn('shortcuts/labels.js', 'photoFlagTitles'),
      ...['buildPhotoMenu', 'photoActions', 'writeHint', 'chipRows'].map(name => fn('navbar-photo-menu.js', name)),
    ], {
      window: {}, lbState: {}, Vireo: {pageHook: () => null}, reveal: () => {},
      buildOpenInEditorMenuItems: () => [], speciesMenuItems: () => [], viewToggleMenuItems: () => [],
      document: {getElementById: id => ({querySelector: selector => {
        assert.equal(selector, 'button');
        return {focus: () => calls.push(['focus', id])};
      }})},
      vireoLightboxSession: {
        displayedPhotoId: () => displayed,
        requestedPhotoId: () => requested,
      },
      closeLightbox: () => { calls.push(['close']); displayed = requested = null; },
      findSimilar: id => calls.push(['similar', id]),
      openPipeline: id => calls.push(['pipeline', id]),
    });
    const item = ctx.buildLightboxContextMenu(11).find(entry => entry.label === label);
    assert(item);
    for (const [visible, pending, expected] of [[22, 22, 22], [22, 33, 22], [null, 33, 33]]) {
      displayed = visible;
      requested = pending;
      calls.length = 0;
      item.onClick();
      const overlayId = tool === 'similar' ? 'similarOverlay' : 'pipelineOverlay';
      assert.deepEqual(calls, [['close'], [tool, expected], ['focus', overlayId]]);
    }
    calls.length = 0;
    item.onClick();
    assert.deepEqual(calls, [], 'a dismissed session cannot launch a stale photo');
  });
}
// Follow the order navbar-boot.js imports the lightbox modules in instead of
// duplicating the list.
const lightbox = Array.from(
  fs.readFileSync(STATIC + 'navbar-boot.js', 'utf8').matchAll(
    /^import '\.\/(lightbox\/[^']+\.js)';$/gm
  ), match => match[1]
);
assert(lightbox.length > 10, 'navbar-boot.js imports the lightbox modules');

test('safeEventSource toasts a dropped stream unless the caller shows its own message', () => {
  for (const [quietError, expected] of [[undefined, ['Connection lost']], [true, []]]) {
    const toasts = [];
    let source;
    let handled = 0;
    const ctx = load([fn(helpers, 'safeEventSource')], {
      EventSource: function(url) {
        source = this;
        this.addEventListener = () => {};
        this.close = () => { this.closed = true; };
      },
      showToast: (message) => toasts.push(message),
    });
    ctx.safeEventSource('/api/jobs/x/stream', {quietError, onError: () => { handled += 1; }});
    source.onerror();
    assert.equal(source.closed, true);
    assert.equal(handled, 1);
    assert.deepEqual(toasts, expected);
  }
});

test('safeEventSource logs an error thrown while handling an event', () => {
  const listeners = {};
  const logged = [];
  const ctx = load([fn(helpers, 'safeEventSource')], {
    EventSource: function() {
      this.addEventListener = (name, handler) => { listeners[name] = handler; };
      this.close = () => {};
    },
    console: {error: (message, error) => logged.push([message, error.message])},
  });
  const fail = () => { throw new Error('no such element'); };
  ctx.safeEventSource('/s', {onProgress: fail, onComplete: fail});
  listeners.progress({data: '{}'});
  listeners.complete({data: '{}'});
  assert.deepEqual(logged, [
    ['Could not handle a progress event from /s', 'no such element'],
    ['Could not handle the complete event from /s', 'no such element'],
  ]);
});

test('formatMatchScore renders logits and probabilities at their own precision', () => {
  const ctx = load([fn(inspector, 'formatMatchScore')]);
  assert.equal(ctx.formatMatchScore(null, 'logit'), '—');
  assert.equal(ctx.formatMatchScore(undefined), '—');
  assert.equal(ctx.formatMatchScore(12.345, 'logit'), '12.3');
  assert.equal(ctx.formatMatchScore(0.12345, 'probability'), '0.123');
  assert.equal(ctx.formatMatchScore('0.5'), '0.500');
  assert.equal(ctx.formatMatchScore(0, 'logit'), '0.0');
});

test('matchRunVerdict names superseded runs and never invents a verdict', () => {
  const ctx = load([decl(inspector, 'MATCH_RUN_VERDICTS'), fn(inspector, 'matchRunVerdict')]);
  const verdict = row => ctx.matchRunVerdict(row).label;
  assert.equal(verdict({assessment: {state: 'listed'}}), 'match');
  assert.equal(verdict({assessment: {state: 'unlisted'}}), 'no match');
  assert.equal(verdict({assessment: {state: 'uncalibrated'}}), 'not judged');
  // A superseded run is history, whatever it once scored.
  assert.equal(verdict({is_current: 0, assessment: {state: 'listed'}}), 'superseded');
  assert.equal(verdict({is_current: false, assessment: {state: 'listed'}}), 'superseded');
  assert.equal(verdict({is_current: 1, assessment: {state: 'listed'}}), 'match');
  // Missing or unknown states read as "not recorded", not as a pass.
  assert.equal(verdict({}), 'not recorded');
  assert.equal(verdict({assessment: {state: 'something-new'}}), 'not recorded');
});

test('_parseFolderHealthVersion accepts only non-negative safe integers', () => {
  const ctx = load([fn(banners, '_parseFolderHealthVersion')]);
  assert.equal(ctx._parseFolderHealthVersion('7'), 7);
  assert.equal(ctx._parseFolderHealthVersion(0), 0);
  assert.equal(ctx._parseFolderHealthVersion('-1'), null);
  assert.equal(ctx._parseFolderHealthVersion('1.5'), null);
  assert.equal(ctx._parseFolderHealthVersion('abc'), null);
  assert.equal(ctx._parseFolderHealthVersion(2 ** 53), null);
});

test('_missingFolderIdsDiffer compares ordered id snapshots', () => {
  const ctx = load([fn(banners, '_missingFolderIdsDiffer')]);
  assert.equal(ctx._missingFolderIdsDiffer([], []), false);
  assert.equal(ctx._missingFolderIdsDiffer([1, 2], [1, 2]), false);
  assert.equal(ctx._missingFolderIdsDiffer([1, 2], [2, 1]), true);
  assert.equal(ctx._missingFolderIdsDiffer([1], [1, 2]), true);
  assert.equal(ctx._missingFolderIdsDiffer([1, 2], [1]), true);
});

test('_offlineRootsPhrase factors out the shared parent and caps the list', () => {
  const ctx = load([
    decl(banners, 'OFFLINE_ROOTS_MAX_LISTED'),
    fn(banners, '_commonParentDepth'),
    fn(banners, '_offlineRootsPhrase'),
  ]);
  const phrase = roots => ctx._offlineRootsPhrase(roots);
  assert.equal(phrase(['/Volumes/NAS/Photos']), '/Volumes/NAS/Photos is');
  assert.equal(
    phrase(['/Volumes/NAS/Photos/2024', '/Volumes/NAS/Photos/2023']),
    '2 folders in /Volumes/NAS/Photos (2023, 2024) are',
  );
  // Only the filesystem root in common: nothing worth naming as a parent.
  assert.equal(phrase(['/b/y', '/a/x']), '2 folders (/a/x, /b/y) are');
  // Windows paths keep their own separator.
  assert.equal(
    phrase(['D:\\Photos\\2024', 'D:\\Photos\\2023']),
    '2 folders in D:\\Photos (2023, 2024) are',
  );
  const eight = [8, 7, 6, 5, 4, 3, 2, 1].map(n => '/v/r/f' + n);
  assert.equal(phrase(eight), '8 folders in /v/r (f1, f2, f3, f4, f5, f6 and 2 more) are');
  // The caller's array is not reordered.
  assert.equal(eight[0], '/v/r/f8');
});

test('keptSidecarMessage names a sidecar the Trash refused and says where it is listed', () => {
  const ctx = load([fn(banners, 'keptSidecarMessage')]);
  const kept = {path: '/photos/ghost.xmp', error: 'Trash unavailable'};
  assert.equal(ctx.keptSidecarMessage({sidecars_failed: [], sidecars_failed_total: 0}), '');
  assert.equal(ctx.keptSidecarMessage({}), '');
  assert.equal(ctx.keptSidecarMessage(null), '');
  assert.equal(
    ctx.keptSidecarMessage({sidecars_failed: [kept], sidecars_failed_total: 1}),
    '1 XMP sidecar could not be moved to the Trash and was left on disk. ' +
      '/photos/ghost.xmp: Trash unavailable. The Audit page lists it under stray sidecars.',
  );
  // The response lists the first of many; the total is the real count.
  assert.equal(
    ctx.keptSidecarMessage({sidecars_failed: [kept], sidecars_failed_total: 3}),
    '3 XMP sidecars could not be moved to the Trash and were left on disk. ' +
      '/photos/ghost.xmp: Trash unavailable. 2 more were kept the same way. ' +
      'The Audit page lists them under stray sidecars.',
  );
});

test('_offlineRootsKey is order-independent and does not mutate its input', () => {
  const ctx = load([fn(banners, '_offlineRootsKey')]);
  const roots = ['/b', '/a'];
  assert.equal(ctx._offlineRootsKey(roots), '/a\n/b');
  assert.equal(ctx._offlineRootsKey(['/a', '/b']), ctx._offlineRootsKey(roots));
  assert.deepEqual(roots, ['/b', '/a']);
});

test('formatBytes (vireo-utils.js) picks the unit at each 1024 boundary', () => {
  const ctx = load([fn('vireo-utils.js', 'formatBytes')]);
  assert.equal(ctx.formatBytes(null), '');
  assert.equal(ctx.formatBytes(undefined), '');
  assert.equal(ctx.formatBytes('not a size'), '');
  assert.equal(ctx.formatBytes(0), '0 B');
  assert.equal(ctx.formatBytes('512'), '512 B');
  assert.equal(ctx.formatBytes(1023), '1023 B');
  assert.equal(ctx.formatBytes(1024), '1.0 KB');
  assert.equal(ctx.formatBytes(1536), '1.5 KB');
  assert.equal(ctx.formatBytes(1024 * 1024), '1.0 MB');
  assert.equal(ctx.formatBytes(5 * 1024 ** 3), '5.00 GB');
  assert.equal(ctx.formatBytes(3 * 1024 ** 4), '3.00 TB');
});

test('_lbNextAfterDelete picks the nearest surviving photo, after the deleted one first', () => {
  const ctx = load([fn('lightbox/delete.js', '_lbNextAfterDelete')]);
  const order = [1, 2, 3, 4, 5].map(id => ({id}));
  const next = (deletedIndex, remainingIds) => {
    const found = ctx._lbNextAfterDelete(order, deletedIndex, remainingIds.map(id => ({id})));
    return found && found.id;
  };
  assert.equal(next(2, [1, 2, 4, 5]), 4);
  // The row before the deleted photo left too (its companion): the photo
  // after it is still the next one, not the one an old index would name.
  assert.equal(next(2, [1, 4, 5]), 4);
  // So did the row after it.
  assert.equal(next(2, [1, 2, 5]), 5);
  // Nothing after it survives: step back.
  assert.equal(next(4, [1, 2, 3]), 3);
  assert.equal(next(4, [1, 2]), 2);
  assert.equal(next(0, []), null);
});

test('exposureSummaryParts (vireo-utils.js) lists focal length, aperture, shutter and ISO', () => {
  const ctx = load([fn('vireo-utils.js', 'exposureSummaryParts')]);
  const parts = exif => Array.from(ctx.exposureSummaryParts({EXIF: exif}));
  assert.deepEqual(
    parts({FocalLength: 600, FNumber: 6.3, ExposureTime: 0.003125, ISO: 64}),
    ['600mm', 'f/6.3', '1/320s', 'ISO 64']);
  // A slow shutter reads in seconds; 0.6s is not "1/2s".
  assert.deepEqual(parts({ExposureTime: 0.6}), ['0.6s']);
  assert.deepEqual(parts({ExposureTime: 2}), ['2s']);
  assert.deepEqual(parts({ExposureTime: 0.25}), ['1/4s']);
  assert.deepEqual(parts({FocalLength: 104.6, ISO: '400'}), ['105mm', 'ISO 400']);
  // Missing, zero and unreadable values are left out.
  assert.deepEqual(parts({FocalLength: 0, FNumber: 'n/a', ISO: null}), []);
  assert.deepEqual(Array.from(ctx.exposureSummaryParts(null)), []);
  assert.deepEqual(Array.from(ctx.exposureSummaryParts({EXIF: 'x'})), []);
  assert.deepEqual(Array.from(ctx.exposureSummaryParts({Composite: {Aperture: 4}})), []);
});

test('escapeHtml and escapeAttr (vireo-utils.js) encode the same five characters', () => {
  const ctx = load([fn('vireo-utils.js', 'escapeHtml'), fn('vireo-utils.js', 'escapeAttr')]);
  assert.equal(ctx.escapeHtml(null), '');
  assert.equal(ctx.escapeHtml(undefined), '');
  assert.equal(ctx.escapeHtml(0), '0');
  assert.equal(ctx.escapeHtml(`<a href="x" title='y'>&</a>`),
    '&lt;a href=&quot;x&quot; title=&#39;y&#39;&gt;&amp;&lt;/a&gt;');
  assert.equal(ctx.escapeAttr(`"'<>&`), ctx.escapeHtml(`"'<>&`));
});

test('job predicates agree on which jobs are live, waiting and badge-worthy', () => {
  const ctx = load(['isLiveJob', 'countsForBadge', 'isAttentionJob', 'isWaitingJob']
    .map(name => fn(helpers, name)));
  for (const status of ['running', 'pausing', 'paused', 'queued', 'pending']) {
    assert.equal(ctx.isLiveJob({status}), true, status);
  }
  for (const status of ['completed', 'failed', 'cancelled', undefined]) {
    assert.equal(ctx.isLiveJob({status}), false, String(status));
  }
  assert.equal(ctx.isLiveJob(null), false);

  assert.equal(ctx.countsForBadge({}), true);
  assert.equal(ctx.countsForBadge({counts_for_badge: false}), false);
  assert.equal(ctx.isAttentionJob({status: 'running'}), true);
  assert.equal(ctx.isAttentionJob({status: 'running', counts_for_badge: false}), false);
  assert.equal(ctx.isAttentionJob({status: 'completed'}), false);

  assert.equal(ctx.isWaitingJob({status: 'queued'}), true);
  assert.equal(ctx.isWaitingJob({status: 'pending'}), true);
  assert.equal(ctx.isWaitingJob({status: 'running'}), false);
  assert.equal(ctx.isWaitingJob(null), false);
});

test('revealFeedbackMessage reports failures and names the file manager', () => {
  const ctx = load([fn(helpers, 'revealFeedbackMessage')], {window: {}});
  assert.equal(ctx.revealFeedbackMessage({ok: false, reason: 'not found'}), 'Reveal failed: not found');
  assert.equal(ctx.revealFeedbackMessage({ok: false}), 'Reveal failed: unknown error');
  assert.equal(ctx.revealFeedbackMessage({ok: true}), 'Revealed in file manager');
  ctx.window.VIREO_FILE_MANAGER_NAME = 'Finder';
  assert.equal(ctx.revealFeedbackMessage(null), 'Revealed in Finder');
});

test('_vireoUrlWithQueryParam appends before the fragment and encodes', () => {
  const ctx = load([fn(lightbox, '_vireoUrlWithQueryParam')]);
  const add = (...args) => ctx._vireoUrlWithQueryParam(...args);
  assert.equal(add('/photos/1/full', 'rv', 'abc'), '/photos/1/full?rv=abc');
  assert.equal(add('/x?a=1#frag', 'rv', 'abc'), '/x?a=1&rv=abc#frag');
  assert.equal(add('/x', 'a b', 'c&d'), '/x?a%20b=c%26d');
  assert.equal(add('/x', 'rv', ''), '/x');
  assert.equal(add('/x', 'rv', null), '/x');
  assert.equal(add('', 'rv', 'abc'), '');
});

test('_vireoUrlWithPhotoSource replaces rather than duplicates the source param', () => {
  const ctx = load([fn(lightbox, '_vireoUrlWithQueryParam'), fn(lightbox, '_vireoUrlWithPhotoSource')]);
  const withSource = (...args) => ctx._vireoUrlWithPhotoSource(...args);
  assert.equal(withSource('/p/1/full', 'raw'), '/p/1/full?source=raw');
  assert.equal(withSource('/p/1/full?source=raw&v=2', 'jpeg'), '/p/1/full?v=2&source=jpeg');
  assert.equal(withSource('/p/1/full?v=2&source=raw', 'raw'), '/p/1/full?v=2&source=raw');
  assert.equal(withSource('/p/1/full?source=raw', ''), '/p/1/full');
});

test('_vireoCleanRenderSearch drops only the cache-busting params', () => {
  const ctx = load([fn(lightbox, '_vireoCleanRenderSearch')], {URLSearchParams});
  assert.equal(ctx._vireoCleanRenderSearch(''), '');
  assert.equal(ctx._vireoCleanRenderSearch('?rv=1'), '');
  assert.equal(ctx._vireoCleanRenderSearch('?rv=1&er=2&editv=3&v=4&source=raw'), '?source=raw');
  assert.equal(ctx._vireoCleanRenderSearch('?size=1024&v=9'), '?size=1024');
});

test('_vireoUrlWithRenderVersion applies only a known per-photo version', () => {
  const ctx = load(
    [fn(lightbox, '_vireoUrlWithQueryParam'), fn(lightbox, '_vireoUrlWithRenderVersion')],
    {_lbRenderVersionByPhoto: {'5': 'v1'}},
  );
  assert.equal(ctx._vireoUrlWithRenderVersion('/p/5/full', 5), '/p/5/full?rv=v1');
  assert.equal(ctx._vireoUrlWithRenderVersion('/p/5/full', '5'), '/p/5/full?rv=v1');
  assert.equal(ctx._vireoUrlWithRenderVersion('/p/6/full', 6), '/p/6/full');
  assert.equal(ctx._vireoUrlWithRenderVersion('/p/5/full', null), '/p/5/full');
});

// handleDeleteJobComplete with its permanent-delete question. `answer` is what
// the in-page question resolves to; a native confirm() must never be consulted,
// because the desktop app's returns a promise that is always truthy.
function deleteFallback(answer, retryResult) {
  const calls = {toasts: [], questions: [], requests: [], callback: null};
  const ctx = load(
    [fn(lightbox, 'confirmPermanentDelete'), fn(lightbox, 'handleDeleteJobComplete')],
    {
      hideDeleteModal: () => {},
      showToast: (msg, kind) => { calls.toasts.push([msg, kind]); },
      confirm: () => { throw new Error('native confirm() must not gate a delete'); },
      Vireo: {confirm: async options => { calls.questions.push(options); return answer; }},
      safeFetch: async (url, init) => {
        calls.requests.push([url, JSON.parse(init.body)]);
        return retryResult;
      },
    },
  );
  const partlyFailed = () => ({
    status: 'failed',
    errors: ['/a/2.jpg: SMB Trash unavailable'],
    result: {deleted: 1, trashed: 1, failed_photo_ids: [2],
             trash_failed: [{path: '/a/2.jpg', error: 'SMB Trash unavailable', photo_id: 2}]},
  });
  const run = () => ctx.handleDeleteJobComplete(
    partlyFailed(), data => { calls.callback = data; }, 'disk', true);
  return {calls, run};
}

test('a partly failed delete job keeps its retained photos and reports both counts', async () => {
  const {calls, run} = deleteFallback(false);
  await run();
  // The permanent-delete fallback is offered for the retained file, naming it...
  assert.equal(calls.questions.length, 1);
  assert.deepEqual(Array.from(calls.questions[0].details), ['/a/2.jpg \u2014 SMB Trash unavailable']);
  assert.match(calls.questions[0].message, /^1 photo could not be moved to the Trash and was kept\./);
  assert.match(calls.questions[0].message, /companion files included/);
  assert.equal(calls.questions[0].confirmLabel, 'Delete permanently');
  assert.equal(calls.questions[0].danger, true);
  // ...and declining it deletes nothing more.
  assert.deepEqual(calls.requests, []);
  // The grid callback still runs, so the deleted photo leaves the grid.
  assert.deepEqual(Array.from(calls.callback.failed_photo_ids), [2]);
  assert.deepEqual(calls.toasts, [['1 photo moved to Trash; 1 retained after file errors', 'error']]);
});

test('files the Trash refused are deleted permanently only after the user agrees', async () => {
  const {calls, run} = deleteFallback(
    true, {deleted: 1, trashed: 1, trash_failed: [], failed_photo_ids: []});
  await run();
  assert.equal(calls.questions.length, 1);
  assert.deepEqual(calls.requests, [['/api/batch/delete', {
    photo_ids: [2], mode: 'disk_permanent', confirm_permanent: true, include_companions: true,
  }]]);
  // The summary says which photos went to the Trash and which are gone for good.
  assert.deepEqual(calls.toasts, [['1 photo moved to Trash; 1 deleted permanently', 'success']]);
  assert.deepEqual(Array.from(calls.callback.failed_photo_ids), []);
});

test('the permanent-delete question lists five files and counts the rest', () => {
  const asked = [];
  const ctx = load([fn(lightbox, 'confirmPermanentDelete')], {
    Vireo: {confirm: options => { asked.push(options); return Promise.resolve(false); }},
  });
  const failures = [1, 2, 3, 4, 5, 6, 7].map(n => ({path: '/a/' + n + '.jpg'}));
  ctx.confirmPermanentDelete(failures, 4, false);
  assert.equal(asked[0].details.length, 6);
  assert.equal(asked[0].details[0], '/a/1.jpg');
  assert.equal(asked[0].details[5], '\u2026 and 2 more');
  assert.match(asked[0].message, /^4 photos could not be moved to the Trash and were kept\./);
  assert.match(asked[0].message, /removes their files from disk now\. They will not be in the Trash and cannot be recovered\./);
  assert.equal(asked[0].cancelLabel, 'Keep the photos');
});

test('a delete job that failed outright reports the failure and runs no callback', () => {
  const calls = {toasts: [], callback: null};
  const ctx = load([fn(lightbox, 'handleDeleteJobComplete')], {
    hideDeleteModal: () => {},
    showToast: (msg, kind) => { calls.toasts.push([msg, kind]); },
    Vireo: {confirm: () => { throw new Error('no prompt expected'); }},
  });
  ctx.handleDeleteJobComplete(
    {status: 'failed', errors: ['database is locked'], result: null},
    data => { calls.callback = data; }, 'disk', false,
  );
  assert.equal(calls.callback, null);
  assert.deepEqual(calls.toasts, [['Delete failed: database is locked', 'error']]);
});

// A fake clock and document for vireo-visible-poll.js: timers fire only when
// the test advances time, and visibility flips dispatch visibilitychange.
function visiblePollHarness() {
  const env = {now: 0, timers: [], nextId: 1, listeners: [], hidden: false};
  env.document = {
    get hidden() { return env.hidden; },
    addEventListener(type, fn) { if (type === 'visibilitychange') env.listeners.push(fn); },
    removeEventListener(type, fn) { env.listeners = env.listeners.filter(l => l !== fn); },
  };
  const ctx = load([source('vireo-visible-poll.js')], {
    window: {document: env.document},
    Date: {now: () => env.now},
    setTimeout(fn, ms) { const id = env.nextId++; env.timers.push({id, at: env.now + ms, fn}); return id; },
    clearTimeout(id) { env.timers = env.timers.filter(t => t.id !== id); },
  });
  env.poll = (...args) => ctx.window.Vireo.pollWhileVisible(...args);
  env.advance = (ms) => {
    const end = env.now + ms;
    for (;;) {
      env.timers.sort((a, b) => a.at - b.at);
      const next = env.timers[0];
      if (!next || next.at > end) break;
      env.timers.shift();
      env.now = next.at;
      next.fn();
    }
    env.now = end;
  };
  env.setHidden = (hidden) => { env.hidden = hidden; env.listeners.slice().forEach(l => l()); };
  return env;
}

test('pollWhileVisible ticks on its interval while visible', () => {
  const env = visiblePollHarness();
  const runs = [];
  env.poll(() => runs.push(env.now), 1000);
  env.advance(3500);
  assert.deepEqual(runs, [1000, 2000, 3000]);
});

test('pollWhileVisible schedules nothing while hidden and catches up on return', () => {
  const env = visiblePollHarness();
  const runs = [];
  env.poll(() => runs.push(env.now), 1000);
  env.advance(1000);
  env.setHidden(true);
  env.advance(60000);
  assert.deepEqual(runs, [1000]);
  assert.equal(env.timers.length, 0);
  // The overdue tick runs at once, then the normal cadence resumes.
  env.setHidden(false);
  env.advance(0);
  assert.deepEqual(runs, [1000, 61000]);
  env.advance(1000);
  assert.deepEqual(runs, [1000, 61000, 62000]);
});

test('pollWhileVisible keeps an undue tick on schedule across a brief hide', () => {
  const env = visiblePollHarness();
  const runs = [];
  env.poll(() => runs.push(env.now), 1000, {initialDelayMs: 5000});
  env.advance(1000);
  env.setHidden(true);
  env.setHidden(false);
  env.advance(3999);
  assert.deepEqual(runs, []);
  env.advance(1);
  assert.deepEqual(runs, [5000]);
});

test('pollWhileVisible runWhileHidden keeps ticking while its predicate holds', () => {
  const env = visiblePollHarness();
  const runs = [];
  let busy = true;
  env.poll(() => runs.push(env.now), 1000, {runWhileHidden: () => busy});
  env.setHidden(true);
  env.advance(2000);
  busy = false;
  env.advance(5000);
  assert.deepEqual(runs, [1000, 2000]);
});

test('pollWhileVisible stop cancels the poll and its visibility listener', () => {
  const env = visiblePollHarness();
  const runs = [];
  const handle = env.poll(() => runs.push(env.now), 1000);
  env.setHidden(true);
  env.advance(2000);
  handle.stop();
  env.setHidden(false);
  env.advance(5000);
  assert.deepEqual(runs, []);
  assert.equal(env.listeners.length, 0);
});


test('a timed-out NAS check explains both a zero and a partial new-image count', () => {
  const msg = {};
  const cta = {style: {}};
  const banner = {dataset: {}, style: {}, querySelector: () => cta};
  const ctx = load([fn(banners, '_renderNewImagesBanner'), fn(banners, '_offlineRootsPhrase')], {
    document: {getElementById: id => id === 'newImagesBanner' ? banner : msg},
    _isNewImagesDismissed: () => false, _offlineRootsKey: roots => roots.join('\n'),
    _applyOfflineBannerDetail: () => {}, _appendBannerTitlePaths: () => {},
    _localCopiesSentence: () => '',
  });
  for (const count of [0, 2]) {
    ctx._renderNewImagesBanner({
      workspace_id: 1, new_count: count, unreachable_roots: ['/nas/photos'],
      ssh_unchecked: ['/nas/photos'], ssh_timed_out: ['/nas/photos'],
    });
    assert.equal(banner.style.display, 'flex');
    assert.match(msg.textContent, /\/nas\/photos is unchecked\. A NAS check timed out\./);
    assert.doesNotMatch(msg.textContent, /offline|Check the NAS connection/);
    assert.equal(cta.style.display, count ? '' : 'none');
  }
});

test('checkNewImages shows zero-count local-copy exclusions and allows dismissal', async () => {
  const msg = {textContent: '', title: ''};
  const cta = {style: {}};
  const banner = {dataset: {}, style: {}, querySelector: () => cta};
  const removed = [];
  let dismissed = false;
  let localOnly = true;
  const ctx = load([
    fn(banners, 'checkNewImages'),
    fn(banners, '_renderNewImagesBanner'),
    fn(banners, '_finishNewImagesRecheck'),
    fn(banners, '_localCopiesSentence'),
    fn(banners, '_appendBannerTitlePaths'),
  ], {
    _newImagesInFlight: false, _newImagesForcedRerun: false,
    _newImagesInvalidatedToken: 0, _newImagesPendingTimer: null,
    _newImagesRecheckToken: 0,
    document: {getElementById: id => id === 'newImagesBanner' ? banner : msg},
    fetch: async () => ({ok: true, json: async () => ({
      workspace_id: 1, new_count: 0,
      unreachable_roots: localOnly ? [] : ['/nas/photos'],
      local_copy_excluded: localOnly ? ['/nas/photos'] : [],
    })}),
    sessionStorage: {removeItem: key => removed.push(key)},
    _newImagesDismissKey: () => 'count', _newImagesOfflineDismissKey: () => 'roots',
    _offlineRootsKey: roots => roots.join('\n'),
    _offlineRootsPhrase: roots => roots[0] + ' is',
    _isNewImagesDismissed: (_ws, count, roots) => {
      assert.equal(count, 0);
      assert.equal(roots[0], (localOnly ? 'local:' : 'offline:') + '/nas/photos');
      return dismissed && roots[0] === 'local:/nas/photos';
    },
    _applyOfflineBannerDetail: () => {msg.title = '';},
    _newImagesAnswersRecheck: () => true, _setNewImagesRecheckBusy: () => {},
    _failNewImagesRecheck: () => assert.fail('banner rendering failed'),
  });
  await ctx.checkNewImages();
  assert.equal(banner.style.display, 'flex');
  assert.equal(cta.style.display, 'none');
  assert.match(msg.textContent, /working locally and not checked/);
  assert.equal(msg.title, '/nas/photos');
  assert.equal(banner.dataset.offline, 'local:/nas/photos');
  assert.deepEqual(removed, []); // an excluded root is not a fully checked zero
  dismissed = true;
  await ctx.checkNewImages();
  assert.equal(banner.style.display, 'none');
  localOnly = false;
  await ctx.checkNewImages();
  assert.equal(banner.style.display, 'flex');
  assert.match(msg.textContent, /offline/);
});

(async () => {
let failed = 0;
for (const [name, body] of tests) {
  try {
    await body();
  } catch (err) {
    failed++;
    console.error('FAIL ' + name + '\n' + (err && err.stack || err));
  }
}
if (failed) {
  console.error(failed + ' of ' + tests.length + ' navbar tests failed');
  process.exitCode = 1;
} else {
  console.log(tests.length + ' navbar tests passed');
}

})();
