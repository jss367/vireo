import {readFileSync} from 'node:fs';
import js from '@eslint/js';
import globals from 'globals';

// Pages whose scripts are ES modules (see docs/architecture/frontend.md and
// vireo/tests/test_module_pages.py). Their files share nothing through
// globals: every name is imported, declared, or a browser global. The page
// hands the navbar and lightbox its hooks through Vireo.registerPageHooks
// (vireo-page-hooks.js), not window, so the only window writes allowed are
// the shared-script latches the list names (`sharedWrites`), made from the
// page's shared.js.
const modulePages = JSON.parse(readFileSync(new URL('./frontend-module-pages.json', import.meta.url), 'utf8'));
const GLOBAL_OBJECTS = '/^(window|globalThis|self)$/';
// Markup a script builds binds its events with addEventListener: no inline
// on*= handlers in HTML strings and no setAttribute('on…').
const inlineMarkupRestrictions = [
  {
    selector: 'Literal[value=/\\bon[a-z]+\\s*=/i]',
    message: 'Bind events with addEventListener, not inline on*= markup.',
  },
  {
    selector: 'TemplateElement[value.raw=/\\bon[a-z]+\\s*=/i]',
    message: 'Bind events with addEventListener, not inline on*= markup.',
  },
  {
    selector: "CallExpression[callee.property.name='setAttribute'][arguments.0.value=/^on[a-z]+$/i]",
    message: 'Bind events with addEventListener, not on* attributes.',
  },
];
const inlineHandlerRestrictions = [
  {
    selector: 'Literal[value=/\\bon[a-z]+\\s*=/i]',
    message: 'Module pages bind events with addEventListener, not inline on*= markup.',
  },
  {
    selector: 'TemplateElement[value.raw=/\\bon[a-z]+\\s*=/i]',
    message: 'Module pages bind events with addEventListener, not inline on*= markup.',
  },
  {
    selector: 'AssignmentExpression > MemberExpression.left[property.name=/^on[a-z]+$/i]',
    message: 'Module pages bind events with addEventListener, not on* properties.',
  },
  {
    selector: 'AssignmentExpression > MemberExpression.left[computed=true][property.value=/^on[a-z]+$/i]',
    message: 'Module pages bind events with addEventListener, not on* properties.',
  },
  {
    selector: `UpdateExpression > MemberExpression.argument[object.name=${GLOBAL_OBJECTS}], UnaryExpression[operator='delete'] > MemberExpression.argument[object.name=${GLOBAL_OBJECTS}]`,
    message: 'Module pages own no globals: export the value instead.',
  },
  {
    selector: `CallExpression[callee.object.name='Reflect'][callee.property.name=/^(set|defineProperty|deleteProperty)$/][arguments.0.name=${GLOBAL_OBJECTS}]`,
    message: 'Module pages own no globals: export the value instead.',
  },
  {
    selector: "CallExpression[callee.property.name='setAttribute'][arguments.0.value=/^on[a-z]+$/i]",
    message: 'Module pages bind events with addEventListener, not on* attributes.',
  },
  {
    selector: `CallExpression[callee.object.name='Object'][callee.property.name=/^(assign|defineProperty|defineProperties)$/][arguments.0.name=${GLOBAL_OBJECTS}]`,
    message: 'Module pages own no globals: export the value instead.',
  },
];

// `promise.catch(() => {})` with no comment in the empty body.
const explainEmptyCatch = {
  meta: {
    type: 'problem',
    messages: {empty: 'Show the failure, or say in a comment why it can be ignored.'},
  },
  create(context) {
    return {
      'CallExpression[callee.property.name="catch"] > :function.arguments > BlockStatement.body'(node) {
        if (!node.body.length && !context.sourceCode.getCommentsInside(node).length) {
          context.report({node, messageId: 'empty'});
        }
      },
    };
  },
};

/** @param {string} page @param {{pageHooks: string[], sharedWrites: string[]}} contract */
function modulePageConfig(page, contract) {
  const allowed = contract.sharedWrites.join('|');
  const sharedWriteSelector = `AssignmentExpression > MemberExpression.left[object.name=${GLOBAL_OBJECTS}]`
    + (allowed ? `:not([computed=false][property.name=/^(${allowed})$/])` : '');
  const pageFiles = `vireo/static/${page}/**/*.js`;
  const shim = `vireo/static/${page}/shared.js`;
  const rules = {
    'no-undef': 'error',
    'no-unused-vars': ['error', {caughtErrors: 'none'}],
  };
  return [
    {
      files: [pageFiles],
      languageOptions: {sourceType: 'module', globals: globals.browser},
      rules: {
        ...rules,
        'no-restricted-syntax': ['error', ...inlineHandlerRestrictions, {
          selector: `AssignmentExpression > MemberExpression.left[object.name=${GLOBAL_OBJECTS}]`,
          message: 'Module pages own no globals: export the value, or register a page hook from shared.js '
            + 'with Vireo.registerPageHooks (listed in frontend-module-pages.json).',
        }],
      },
    },
    {
      files: [shim],
      rules: {
        'no-restricted-syntax': ['error', ...inlineHandlerRestrictions, {
          selector: sharedWriteSelector,
          message: `${shim} may only write the shared latches listed for "${page}" (sharedWrites) `
            + 'in frontend-module-pages.json; register page hooks with Vireo.registerPageHooks.',
        }],
      },
    },
  ];
}

// The shared navbar and lightbox (see navbar-boot.js and
// docs/architecture/frontend.md): ES modules that import each other's
// functions and reach page code only through
// the page-hook registry. The globals below are the classic shared scripts
// they still call, which load before them. navbar-globals.js is the only file
// here that may write to window: it publishes what classic pages still use.
const navbarModules = ['vireo/static/navbar-*.js', 'vireo/static/lightbox/*.js'];
const navbarBridge = 'vireo/static/navbar-globals.js';
const classicSharedGlobals = {
  // vireo-api.js, vireo-utils.js, vireo-page-hooks.js, vireo-visible-poll.js
  Vireo: 'readonly',
  escapeHtml: 'readonly',
  escapeAttr: 'readonly',
  formatBytes: 'readonly',
  exposureSummaryParts: 'readonly',
  VireoViewPreferences: 'readonly',
  VireoTextSearch: 'readonly',
  Keymap: 'readonly',
  VireoColorLabels: 'readonly',
  openHelpModal: 'readonly',
  // tauri-bridge.js
  isVireoDesktop: 'readonly',
  openExternal: 'readonly',
  openExternalWithRecovery: 'readonly',
  copyExternalUrl: 'readonly',
  pickDirectory: 'readonly',
  showExternalOpenFailure: 'readonly',
  // vendor/fuse.min.js
  Fuse: 'readonly',
};
const globalWrite = `AssignmentExpression > MemberExpression.left[object.name=${GLOBAL_OBJECTS}]`;

// What each classic script reads from other scripts, under the script that
// defines it (navbar-globals.js publishes the navbar modules' functions). A
// script gets the names it uses and no others, so a misspelled call is still
// an undefined name; tests/frontend/checks.test.mjs fails on a name listed
// here that its script does not use. `Vireo` is listed under each script
// whose part of the namespace the file calls.
const SYNC = 'sync-panel/';
const classicScriptGlobals = {
  'help.js': {'vireo-utils.js': ['VireoTextSearch'], 'vendor/fuse.min.js': ['Fuse']},
  'keywords-link-place-url.js': {'navbar-globals.js': ['showToast']},
  [SYNC + 'boot.js']: {
    [SYNC + 'state.js']: ['_syncActiveFilters', '_syncModalOpen', '_syncPreviewData'],
    [SYNC + 'run.js']: ['runSync'],
    [SYNC + 'preview-load.js']: ['openSyncPreview', 'updateSyncThumbSize', '_syncStartPreviewLoad'],
    [SYNC + 'preview-actions.js']: ['closeSyncPreview', 'discardAllChanges', 'runVisibleSync'],
    [SYNC + 'lightbox-panel.js']: ['_syncDestroyLightboxPanel', '_syncRenderLightboxPanel'],
    'vireo-page-hooks.js': ['Vireo'],
    'navbar-globals.js': ['openLightbox'],
  },
  [SYNC + 'lightbox-panel.js']: {
    [SYNC + 'state.js']: ['_syncActiveFilters', '_syncModalOpen', '_syncPreviewComplete', '_syncPreviewData'],
    [SYNC + 'preview-render.js']: ['_syncChangePresentation', '_syncChangeStyle', 'renderSyncPreview'],
    [SYNC + 'preview-actions.js']: ['_syncRefreshPreviewAfterDiscard', '_syncReviewGuard'],
    'vireo-utils.js': ['escapeHtml'],
    'navbar-globals.js': ['closeLightbox', 'openLightbox', 'vireoLightboxSession'],
    'vireo-api.js': ['safeFetch'],
  },
  [SYNC + 'preview-actions.js']: {
    [SYNC + 'state.js']: ['_syncPreviewComplete', '_syncPreviewData'],
    [SYNC + 'status.js']: ['checkPendingSync'],
    [SYNC + 'run.js']: ['runSync'],
    [SYNC + 'preview-load.js']: ['_syncStartPreviewLoad', '_syncStopPreviewLoad'],
    [SYNC + 'preview-render.js']: ['renderSyncPreview'],
    [SYNC + 'lightbox-panel.js']: ['_syncDestroyLightboxPanel'],
    'vireo-utils.js': ['Vireo'],
    'keymap.js': ['Keymap'],
    'vireo-api.js': ['safeFetch'],
  },
  [SYNC + 'preview-load.js']: {
    [SYNC + 'status.js']: ['_syncShowActiveJob', 'checkPendingSync'],
    [SYNC + 'preview-render.js']: ['renderSyncPreview'],
    [SYNC + 'preview-actions.js']: ['closeSyncPreview'],
    'vireo-utils.js': ['VireoViewPreferences'],
    'keymap.js': ['Keymap'],
    'vireo-api.js': ['safeFetch'],
  },
  [SYNC + 'preview-render.js']: {
    [SYNC + 'state.js']: [
      '_syncLightboxPanelEl', '_syncPreviewComplete', '_syncPreviewData', '_syncPreviewLoading', '_syncThumbSize',
    ],
    [SYNC + 'preview-load.js']: ['_syncSetPreviewActionsEnabled'],
    [SYNC + 'lightbox-panel.js']: ['_syncRenderLightboxPanel'],
    'vireo-utils.js': ['escapeAttr', 'escapeHtml'],
    'navbar-globals.js': ['vireoLightboxSession'],
  },
  [SYNC + 'run.js']: {
    [SYNC + 'state.js']: ['_syncActiveJob'],
    [SYNC + 'status.js']: ['_syncProgressText', '_syncShowActiveJob', 'checkPendingSync'],
    'navbar-globals.js': ['safeEventSource', 'showToast'],
    'vireo-api.js': ['safeFetch'],
  },
  [SYNC + 'status.js']: {
    [SYNC + 'state.js']: ['_syncModalOpen'],
    [SYNC + 'preview-load.js']: ['_syncSetPreviewActionsEnabled', '_syncStartPreviewLoad', '_syncStopPreviewLoad'],
    'vireo-api.js': ['safeFetch'],
  },
  'tauri-bridge.js': {'navbar-globals.js': ['showToast']},
  'vireo-batch-edits.js': {'vireo-api.js': ['safeFetch']},
  'vireo-export-collisions.js': {'vireo-page-hooks.js': ['Vireo'], 'vireo-api.js': ['safeFetch']},
  'vireo-export-job.js': {'navbar-globals.js': ['safeEventSource', 'showToast']},
  'vireo-export-presets.js': {
    'vireo-utils.js': ['VireoViewPreferences'],
    'vireo-page-hooks.js': ['Vireo'],
    'navbar-globals.js': ['showToast'],
    'vireo-api.js': ['safeFetch'],
  },
  'vireo-filter.js': {'vireo-utils.js': ['escapeHtml']},
  'vireo-folder-browser.js': {
    'vireo-utils.js': ['escapeHtml'],
    'tauri-bridge.js': ['isVireoDesktop', 'pickDirectory', 'logWarn'],
  },
  'vireo-panorama.js': {'navbar-globals.js': ['safeEventSource', 'showToast'], 'vireo-api.js': ['safeFetch']},
  'vireo-pending-archives.js': {'vireo-utils.js': ['Vireo', 'VireoViewPreferences']},
  'vireo-release-originals.js': {
    'vireo-utils.js': ['Vireo', 'formatBytes'],
    'vireo-page-hooks.js': ['Vireo'],
    'navbar-globals.js': ['safeEventSource', 'showToast'],
    'vireo-api.js': ['safeFetch'],
  },
  'vireo-rsync-help.js': {'tauri-bridge.js': ['isVireoDesktop']},
  // A Node test loads this file with require(), so it also fills in
  // CommonJS's module.exports when there is one.
  'vireo-search.js': {node: ['module']},
  'vireo-utils.js': {'vireo-api.js': ['safeFetch']},
  'vireo-work-locally.js': {
    'vireo-api.js': ['Vireo'],
    'vireo-utils.js': ['Vireo', 'escapeAttr', 'escapeHtml', 'formatBytes'],
    'vireo-page-hooks.js': ['Vireo'],
    'navbar-globals.js': ['safeEventSource', 'showToast'],
  },
};
// The state.js variables each sync panel script assigns as well as reads.
const syncPanelStateWrites = {
  [SYNC + 'lightbox-panel.js']: ['_syncLightboxPanelEl'],
  [SYNC + 'preview-actions.js']: [
    '_syncActiveFilters', '_syncEscToken', '_syncModalOpen', '_syncPreviewDisplayLimit', '_syncReviewWaiting',
  ],
  [SYNC + 'preview-load.js']: [
    '_syncActiveFilters', '_syncEscToken', '_syncModalOpen', '_syncPreviewAbortController',
    '_syncPreviewComplete', '_syncPreviewData', '_syncPreviewDisplayLimit', '_syncPreviewElapsedTimer',
    '_syncPreviewLoadToken', '_syncPreviewLoading', '_syncPreviewStartedAt', '_syncReviewWaiting',
    '_syncThumbSize',
  ],
  [SYNC + 'preview-render.js']: ['_syncActiveFilters', '_syncPreviewDisplayLimit'],
  [SYNC + 'status.js']: [
    '_syncActiveJob', '_syncPreviewData', '_syncReviewWaiting', '_syncStatusRequest', '_syncStatusTimer',
  ],
};
/** @param {string} file @param {string[]} names @param {'readonly' | 'writable'} access */
function classicGlobalsConfig(file, names, access) {
  return {
    files: ['vireo/static/' + file],
    languageOptions: {globals: Object.fromEntries(names.map(name => [name, access]))},
  };
}

export default [
  {ignores: ['vireo/static/vendor/**', '**/*.min.js']},
  {
    files: ['vireo/static/**/*.js'],
    plugins: {vireo: {rules: {'explain-empty-catch': explainEmptyCatch}}},
    languageOptions: {
      sourceType: 'script',
      globals: globals.browser,
    },
    rules: {
      ...js.configs.recommended.rules,
      // A classic script shares globals with other scripts, and both
      // directions are written down. A name it defines only for other code
      // (another script, a page's shared.js, inline markup, a test) is
      // listed in its `exported` directive, and the names it reads from
      // other scripts are declared for it in classicScriptGlobals.
      'no-undef': 'error',
      'no-unused-vars': ['error', {caughtErrors: 'none'}],
      // An error handler that does nothing hides the failure from the user.
      // Show it, or say in a comment why nobody needs to know. `no-empty`
      // covers catch blocks and the local rule covers promise `.catch()`.
      'no-empty': 'error',
      'vireo/explain-empty-catch': 'error',
      // The desktop app's webview replaces window.confirm() with an async
      // function, so `if (!confirm(...)) return;` sees a promise (always
      // truthy) and the action runs unasked; window.alert() shows nothing
      // and window.prompt() returns null. Ask in the page instead:
      // Vireo.confirm, Vireo.prompt and Vireo.alert (vireo-utils.js).
      'no-alert': 'error',
    },
  },
  ...Object.entries(classicScriptGlobals).map(
    ([file, sources]) => classicGlobalsConfig(file, Object.values(sources).flat(), 'readonly')),
  ...Object.entries(syncPanelStateWrites).map(([file, names]) => classicGlobalsConfig(file, names, 'writable')),
  {
    files: navbarModules,
    languageOptions: {sourceType: 'module', globals: {...globals.browser, ...classicSharedGlobals}},
    rules: {
      'no-undef': 'error',
      'no-unused-vars': ['error', {caughtErrors: 'none'}],
      'no-restricted-syntax': ['error', ...inlineMarkupRestrictions, {
        selector: `${globalWrite}, UpdateExpression > MemberExpression.argument[object.name=${GLOBAL_OBJECTS}]`,
        message: 'Navbar modules own no globals: export the value, and publish it from navbar-globals.js '
          + 'only if a classic page still needs it.',
      }],
    },
  },
  {
    files: [navbarBridge],
    rules: {'no-restricted-syntax': ['error', ...inlineMarkupRestrictions]},
  },
  ...modulePageConfig('burst-review', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('google-photos', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('export-history', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('photo-viewer', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('photo-pins', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('life-export', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('videos', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('process-settings', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('collection-rules', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('species-evidence', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('library-sidebar', {pageHooks: [], sharedWrites: []}),
  ...modulePageConfig('inat-comparison', {pageHooks: [], sharedWrites: []}),
  ...Object.entries(modulePages).flatMap(([page, contract]) => modulePageConfig(page, contract)),
];
