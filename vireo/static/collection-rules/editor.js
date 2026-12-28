// One rule editor for Library and the detailed grid. Each page owns its
// collection list, refresh and focus restoration after the dialog closes.
import {escapeAttr,escapeHtml} from './shared.js';

/** @type {ReturnType<typeof window.VireoDialog.create>} */ let dialog;
/** @type {((saved:boolean)=>void)|undefined} */ let finish;
let session = 0;
/** @type {{id:number,name:string,rules:string,visual_json:string|null}|undefined} */ let expected;
let initialRules = '';
/** @type {{prompt:string,strength:string}|null} */ let originalVisual = null;

function visualEnabled() {
  return /** @type {HTMLInputElement} */ (document.getElementById('collectionVisualEnabled'));
}

function visualFields() {
  return {
    prompt: /** @type {HTMLInputElement} */ (document.getElementById('collectionPrompt')),
    strength: /** @type {HTMLSelectElement} */ (document.getElementById('collectionStrength')),
  };
}

function setVisualVisibility() {
  const fields = /** @type {HTMLElement} */ (document.getElementById('collectionVisualFields'));
  fields.hidden = !visualEnabled().checked;
}

/** @param {BrowseCollection|null} collection */
function showVisual(collection) {
  const {prompt,strength} = visualFields();
  originalVisual = null;
  prompt.value = '';
  strength.value = 'balanced';
  visualEnabled().checked = !!(collection?.has_visual || collection?.visual_json != null);
  setVisualVisibility();
  if (!visualEnabled().checked) return;
  const visual = JSON.parse(collection?.visual_json || 'null');
  if (!visual || typeof visual.prompt !== 'string' || !visual.prompt.trim() ||
      !['broad','balanced','strict'].includes(visual.strength ?? 'balanced')) {
    throw new Error('Invalid visual search');
  }
  prompt.value = visual.prompt;
  strength.value = visual.strength ?? 'balanced';
  originalVisual = {prompt:prompt.value,strength:strength.value};
}

/** @param {HTMLElement} overlay */
function bindEditor(overlay) {
  overlay.addEventListener('click',event => {
    if (!(event.target instanceof Element)) return;
    const action = event.target.closest('[data-rule-action]');
    if (!(action instanceof HTMLElement)) return;
    const path = action.dataset.rulePath;
    switch (action.dataset.ruleAction) {
      case 'addRuleRow': addRuleRow(path); break;
      case 'addRuleGroup': addRuleGroup(path); break;
      case 'removeRule': removeRule(path || ''); break;
      case 'saveCollection': void saveCollection(); break;
      case 'hideCollectionModal': hideCollectionModal(); break;
    }
  });
  overlay.addEventListener('change',event => {
    const el = event.target;
    if (!(el instanceof HTMLInputElement || el instanceof HTMLSelectElement)) return;
    if (el === visualEnabled()) {
      setVisualVisibility();
      resetPreviewState();
      schedulePreviewUpdate();
    } else if (el.dataset.ruleKey) {
      updateRule(el.dataset.rulePath || '', /** @type {Parameters<typeof updateRule>[1]} */ (el.dataset.ruleKey), el.value);
    }
  });
  overlay.addEventListener('keydown',event => {
    if (event.target instanceof HTMLInputElement && event.target.dataset.ruleKey) commitRuleOnEnter(event);
  });
}

/** @type {BrowseRuleGroup} */ var collectionEditorRoot = {mode: 'all', rules: []};
/** @type {number | null} */ export var collectionEditingId = null;
// Cached dropdown sources for the rule editor. Filled on first modal open
// and reused across rule rows so toggling field=Extension or field=Folder
// doesn't refetch on every render. Re-fetched each time the modal opens
// so newly-imported folders/extensions show up without a page reload.
/** @type {string[]} */ var collectionExtensions = [];
/** @type {{path:string}[]} */ var collectionFolders = [];

/* Fields whose rule value is a number: they get a number input, default to
   0, and are parsed with parseFloat on save. One list rather than three
   copies — the copies had already drifted, and a field missing from any of
   them silently degrades to a text input or a NaN value on save. */
var NUMERIC_RULE_FIELDS = ['rating', 'quality_score', 'sharpness',
  'subject_sharpness', 'noise_estimate', 'crop_complete',
  'prediction_confidence', 'species_count'];

/* Ops every numeric field accepts. Must be a superset of what the
   registry (vireo/filter_fields.py) advertises for number/rating fields,
   or a rule saved from the filter bar reopens here showing a different
   operator than the one it runs with — and `between`, whose value is a
   [low, high] pair, would be flattened to a single scalar on save. */
var NUMERIC_OPS = ['is', 'is not', '>=', '<=', '>', '<', 'between'];

/* Valid ops per field — must mirror vireo/db.py::_build_collection_query.
   The UI only shows ops the backend handles; a non-matching combo would
   silently produce zero matches. */
/** @type {Record<string, string[]>} */ var FIELD_OPS = {
  all:         ['equals'],
  metadata:    ['contains', 'not_contains'],
  keyword:     ['is', 'is not', 'contains', 'not_contains'],
  species_count: NUMERIC_OPS,
  rating:      NUMERIC_OPS,
  flag:        ['is', 'is not'],
  color_label: ['is', 'is not'],
  extension:   ['is', 'is not'],
  folder:      ['under', 'not_under'],
  timestamp:   ['between', 'recent_days'],
  quality_score: NUMERIC_OPS,
  sharpness: NUMERIC_OPS,
  subject_sharpness: NUMERIC_OPS,
  noise_estimate: NUMERIC_OPS,
  crop_complete: NUMERIC_OPS,
  has_mask: ['equals'],
  has_jpeg_companion: ['equals'],
  active_mask_variant: ['is', 'is not', 'contains'],
  has_gps: ['equals'],
  has_location_keyword: ['equals'],
  wildlife_excluded: ['equals'],
  location_keyword_missing: ['equals'],
  inat_submitted: ['equals'],
  is_duplicate: ['equals'],
  prediction_confidence: NUMERIC_OPS,
  classifier_model: ['is', 'is not', 'contains'],
  prediction_status: ['is', 'is not'],
  needs_review: ['equals'],
};
/** @type {Record<string, string>} */ var FIELD_LABELS = {
  all: 'All Photos',
  metadata: 'All metadata',
  keyword: 'Keyword',
  species_count: 'Species Count',
  rating: 'Rating',
  flag: 'Flag',
  color_label: 'Color Label',
  extension: 'Extension',
  folder: 'Folder',
  timestamp: 'Date',
  quality_score: 'Quality Score',
  sharpness: 'Sharpness',
  subject_sharpness: 'Subject Sharpness',
  noise_estimate: 'Noise',
  crop_complete: 'Crop Complete',
  has_mask: 'Has Mask',
  has_jpeg_companion: 'Has JPEG Companion',
  active_mask_variant: 'Mask Variant',
  has_gps: 'Has GPS',
  has_location_keyword: 'Has Location Keyword',
  wildlife_excluded: 'Not Wildlife',
  location_keyword_missing: 'GPS Without Location Keyword',
  inat_submitted: 'iNaturalist Submitted',
  is_duplicate: 'Duplicate',
  prediction_confidence: 'Relative species score (0–1)',
  classifier_model: 'Classifier Model',
  prediction_status: 'Prediction Status',
  needs_review: 'Needs Review',
};
/** @type {Record<string, string>} */ var OP_LABELS = {
  'equals':       'is',
  'is':           'is',
  'is not':       'is not',
  'contains':     'contains',
  'not_contains': 'does not contain',
  '>=':           '>=',
  '<=':           '<=',
  '>':            '>',
  '<':            '<',
  'under':        'under',
  'not_under':    'not under',
  'between':      'between',
  'recent_days':  'in the last',
};

function defaultValueForRule(/** @type {string} */ field, /** @type {string | undefined} */ op) {
  if (field === 'all') return 1;
  if (field === 'color_label') return 'red';
  if (field === 'flag') return 'flagged';
  if (field === 'rating') return op === 'between' ? [0, 0] : 0;
  if (NUMERIC_RULE_FIELDS.indexOf(field) !== -1) {
    return op === 'between' ? [0, 0] : 0;
  }
  if (field === 'extension') return collectionExtensions[0] || '';
  if (field === 'folder') return (collectionFolders[0] && collectionFolders[0].path) || '';
  if (field === 'timestamp') {
    if (op === 'between') return ['', ''];
    if (op === 'recent_days') return 7;
  }
  if (field === 'active_mask_variant') return 'sam2-large';
  if (field === 'prediction_status') return 'pending';
  if (field === 'wildlife_excluded') return 0;
  if (['has_mask', 'has_jpeg_companion', 'has_gps', 'has_location_keyword', 'location_keyword_missing',
       'inat_submitted', 'is_duplicate', 'needs_review'].indexOf(field) !== -1) return 1;
  return '';
}

/** @returns {BrowseRuleGroup} */
function normalizeCollectionRules(/** @type {string | BrowseRule | BrowseRule[] | null | undefined} */ rawRules) {
  var parsed = rawRules;
  if (typeof parsed === 'string') {
    try { parsed = JSON.parse(parsed); } catch (e) { parsed = []; }
  }
  if (Array.isArray(parsed)) return {mode: 'all', rules: parsed};
  if (parsed && typeof parsed === 'object' && Array.isArray(parsed.rules)) {
    return {
      ...parsed,
      mode: (['all', 'any', 'none'].indexOf(parsed.mode || '') !== -1) ? parsed.mode || 'all' : 'all',
      rules: parsed.rules,
    };
  }
  return {mode: 'all', rules: []};
}

function walkRuleTree(/** @type {BrowseRule | BrowseRule[] | null | undefined} */ node, /** @type {(rule: BrowseRule) => void} */ fn) {
  if (!node) return;
  if (Array.isArray(node)) {
    node.forEach(function(child) { walkRuleTree(child, fn); });
    return;
  }
  if (node.rules && !node.field) {
    node.rules.forEach(function(child) { walkRuleTree(child, fn); });
  } else {
    fn(node);
  }
}

async function loadCollectionEditorSources() {
  try {
    var [exts, folders] = await Promise.all([
      window.safeFetch('/api/photos/extensions'),
      window.safeFetch('/api/folders'),
    ]);
    collectionExtensions = Array.isArray(exts) ? exts : [];
    collectionFolders = Array.isArray(folders) ? folders : [];
  } catch (e) {
    collectionExtensions = [];
    collectionFolders = [];
  }
}

/** @param {BrowseCollection | null} collection @param {HTMLElement|null|undefined} returnFocus
 * @param {(saved:boolean)=>void} onClose */
export async function openRuleEditor(collection,returnFocus,onClose) {
  const opening = ++session;
  finish = onClose;
  const overlay = /** @type {HTMLElement} */ (document.getElementById('collectionModal'));
  if (!dialog) {
    dialog = window.VireoDialog.create(overlay, {
      initialFocus:document.getElementById('collectionName'), onDismiss:() => hideCollectionModal(),
    });
    bindEditor(overlay);
  }
  const message = /** @type {HTMLElement} */ (document.getElementById('collectionWarning'));
  message.textContent = '';
  const save = /** @type {HTMLButtonElement} */ (document.getElementById('collectionSaveBtn'));
  save.disabled = false;
  expected = collection && typeof collection.rules === 'string' ? {
    id:collection.id, name:collection.name, rules:collection.rules, visual_json:collection.visual_json ?? null,
  } : undefined;
  collectionEditorRoot = {mode:'all',rules:[]};
  try {
    showVisual(collection);
    const raw = typeof collection?.rules === 'string' ? JSON.parse(collection.rules) : structuredClone(collection?.rules ?? []);
    if (!Array.isArray(raw) && !Array.isArray(raw?.rules) && !raw?.field) throw new Error('Invalid rule group');
    collectionEditorRoot = normalizeCollectionRules(raw?.field ? [raw] : raw);
    walkRuleTree(collectionEditorRoot,rule=>{
      if (typeof rule.field !== 'string') throw new Error('Invalid rule');
    });
  } catch {
    collectionEditorRoot = {mode:'all',rules:[]};
    message.textContent = 'These saved criteria could not be read. Editing is disabled to protect the collection.';
    save.disabled = true;
  }
  // Cancel any pending/in-flight preview from a previous session before
  // resetting state — otherwise a stale response can land on the DOM and
  // briefly show the previous rule set's count in the freshly opened modal.
  resetPreviewState();
  collectionEditingId = collection && collection.id ? collection.id : null;
  initialRules = JSON.stringify(collectionEditorRoot);
  /** @type {HTMLElement} */ (document.getElementById('collectionModalTitle')).textContent =
    collectionEditingId ? 'Edit Smart Collection' : 'New Smart Collection';
  /** @type {HTMLButtonElement} */ (document.getElementById('collectionSaveBtn')).textContent =
    collectionEditingId ? 'Update' : 'Save';
  /** @type {HTMLElement} */ (document.getElementById('rulePreview')).textContent = '';
  /** @type {HTMLInputElement} */ (document.getElementById('collectionName')).value = collection ? (collection.name || '') : '';
  // Clear the rule-row DOM before awaiting the dropdown fetches. Without
  // this, a slow/failed fetch leaves the previous session's <select>s
  // visible and interactive while editor state is already reset, so
  // changing one fires updateRule(idx, ...) against an undefined row and
  // throws.
  renderRules();
  dialog.open(returnFocus);
  await loadCollectionEditorSources();
  if (session !== opening) return;
  // Backfill any extension/folder rules added during the await: they got
  // value '' from defaultValueForRule because the source lists were empty.
  // After fetch, the <select> visually picks the first option but state
  // still holds '', so save/preview would run with an empty filter.
  walkRuleTree(collectionEditorRoot, function(r) {
    if (r.field === 'extension' && !r.value) {
      r.value = collectionExtensions[0] || '';
    } else if (r.field === 'folder' && !r.value) {
      r.value = (collectionFolders[0] && collectionFolders[0].path) || '';
    }
  });
  // Only seed the initial row if the user hasn't already added one (or
  // dismissed the modal) during the await. Without this guard, a user who
  // clicks "+ Add Rule" while the fetch is in flight gets a phantom
  // keyword/contains/"" row tacked on when fetches resolve, silently
  // changing the saved collection's semantics.
  if (!collection && collectionEditorRoot.rules.length === 0 &&
      /** @type {HTMLElement} */ (document.getElementById('collectionModal')).classList.contains('open')) {
    addRuleRow();
  } else {
    // Re-render so any rows added during the await (which were drawn with
    // empty extension/folder dropdowns) pick up the freshly-fetched data.
    renderRules();
  }
}

export function hideCollectionModal(saved = false) {
  resetPreviewState();
  collectionEditingId = null;
  dialog.close();
  session++;
  const done = finish;
  finish = undefined;
  done?.(saved);
}

function getRuleContainer(/** @type {string} */ path) {
  if (!path) return collectionEditorRoot;
  var parts = path.split('.').filter(Boolean).map(function(p) { return parseInt(p, 10); });
  /** @type {BrowseRule | undefined} */ var node = collectionEditorRoot;
  parts.forEach(function(/** @type {number} */ idx) { node = node?.rules?.[idx]; });
  return node;
}

function getRuleParent(/** @type {string} */ path) {
  var parts = path.split('.').filter(Boolean);
  var idx = parseInt(parts.pop() || '', 10);
  var parent = parts.length ? getRuleContainer(parts.join('.')) : collectionEditorRoot;
  return {parent: parent, index: idx};
}

function addRuleRow(/** @type {string | undefined} */ groupPath = undefined) {
  var group = getRuleContainer(groupPath || ''); if (!group) return;
  if (!group.rules) group.rules = [];
  group.rules.push({field: 'keyword', op: 'contains', value: ''});
  renderRules();
}

function addRuleGroup(/** @type {string | undefined} */ groupPath = undefined) {
  var group = getRuleContainer(groupPath || ''); if (!group) return;
  if (!group.rules) group.rules = [];
  group.rules.push({mode: 'all', rules: [
    {field: 'keyword', op: 'contains', value: ''}
  ]});
  renderRules();
}

function removeRule(/** @type {string} */ path) {
  var ref = getRuleParent(path);
  ref.parent?.rules?.splice(ref.index, 1);
  renderRules();
}

function updateRule(/** @type {string} */ path, /** @type {'mode' | 'field' | 'op' | 'value' | 'value_from' | 'value_to'} */ key, /** @type {string} */ val) {
  var r = getRuleContainer(path);
  if (!r) return;
  if (key === 'mode') {
    r.mode = val;
    renderRules();
    return;
  }
  if (key === 'field') {
    r.field = val;
    delete r.rules;
    delete r.mode;
    var ops = FIELD_OPS[val] || [];
    // If current op isn't valid for the new field, default to the field's
    // first listed op. Otherwise keep the user's selection.
    if (ops.indexOf(r.op || '') === -1) {
      r.op = ops[0] || '';
    }
    r.value = defaultValueForRule(val, r.op);
    renderRules();
    return;
  }
  if (key === 'op') {
    var wasPair = r.op === 'between';
    r.op = val;
    // The value shape depends on the op: timestamp switches between a date
    // pair and a day count, and every numeric field switches between a
    // [low, high] pair and a scalar. Reset when the shape changes, or the
    // stale shape reaches the backend (a scalar under `between` hit
    // value[0] in _numeric_condition and 500'd).
    if (r.field === 'timestamp' || wasPair !== (val === 'between')) {
      r.value = defaultValueForRule(r.field || '', val);
    }
    renderRules();
    return;
  }
  if (key === 'value_from' && r.op === 'between') {
    // `|| ''` would rewrite a legitimate 0 bound to blank on a numeric
    // pair, so keep the other end verbatim unless it's actually missing.
    if (!Array.isArray(r.value)) r.value = ['', ''];
    r.value = [val, r.value[1] == null ? '' : r.value[1]];
    schedulePreviewUpdate();
    return;
  }
  if (key === 'value_to' && r.op === 'between') {
    if (!Array.isArray(r.value)) r.value = ['', ''];
    r.value = [r.value[0] == null ? '' : r.value[0], val];
    schedulePreviewUpdate();
    return;
  }
  if (key === 'value') r.value = val;
  schedulePreviewUpdate();
}

/* ---------- Live match-count preview ---------- */
/** @type {number | null} */ export var _previewTimer = null;
var _previewSeq = 0;

function schedulePreviewUpdate() {
  if (_previewTimer) clearTimeout(_previewTimer);
  _previewTimer = setTimeout(updatePreviewNow, 250);
}

function resetPreviewState() {
  // Bump the sequence so any in-flight fetch's response is discarded as
  // stale, and cancel any pending debounced call. Used when the modal
  // opens or closes so a previous session can't write into a new one.
  if (_previewTimer) {
    clearTimeout(_previewTimer);
    _previewTimer = null;
  }
  _previewSeq++;
}

async function updatePreviewNow() {
  _previewTimer = null;
  var el = /** @type {HTMLElement} */ (document.getElementById('rulePreview'));
  if (!el) return;
  var rules = serializeCollectionRules();
  var seq = ++_previewSeq;
  try {
    /** @type {{count:number}} */ var data = await window.safeFetch('/api/collections/preview', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({rules: rules}),
    }, {toast: false});
    if (seq !== _previewSeq) return;  // stale response
    if (data && typeof data.count === 'number') {
      el.textContent = (visualEnabled().checked ? 'Before visual search: ' : 'Matches: ') + data.count + ' photo' + (data.count === 1 ? '' : 's');
    } else {
      el.textContent = '';
    }
  } catch (e) {
    if (seq === _previewSeq) el.textContent = 'Count unavailable. Check the rules and try again.';
  }
}

function commitRuleOnEnter(/** @type {KeyboardEvent} */ e) {
  if (e.key !== 'Enter' || e.isComposing || e.keyCode === 229) return;
  const t = e.target; if (!(t instanceof HTMLInputElement)) return;
  if (t && t.type === 'date') {
    // Native date pickers use Enter to commit the highlighted date;
    // cancelling it would close the picker without applying the selection.
    // Defer the blur so the picker's own Enter handler runs first.
    setTimeout(function() { t.blur(); }, 0);
    return;
  }
  e.preventDefault();
  t.blur();
}

function renderRuleValueInput(/** @type {BrowseRule} */ r, /** @type {string} */ i) {
  var p = escapeAttr(i);
  if (r.field === 'all') {
    return '<span style="flex:1;color:var(--text-ghost);font-size:12px;">Matches every photo in this library</span>';
  }
  if (['has_mask', 'has_jpeg_companion', 'has_gps', 'has_location_keyword', 'wildlife_excluded',
       'location_keyword_missing', 'inat_submitted', 'is_duplicate',
       'needs_review'].indexOf(r.field || '') !== -1) {
    var boolVal = (r.value === true || r.value === 1 || r.value === '1' || r.value === 'true') ? '1' : '0';
    return '<select data-rule-path="' + p + '" data-rule-key="value" style="flex:1;">' +
        '<option value="1"' + (boolVal==='1'?' selected':'') + '>Yes</option>' +
        '<option value="0"' + (boolVal==='0'?' selected':'') + '>No</option>' +
      '</select>';
  }
  if (r.field === 'color_label') {
    return '<select data-rule-path="' + p + '" data-rule-key="value" style="flex:1;">' +
        '<option value="red"' + (r.value==='red'?' selected':'') + '>Red</option>' +
        '<option value="yellow"' + (r.value==='yellow'?' selected':'') + '>Yellow</option>' +
        '<option value="green"' + (r.value==='green'?' selected':'') + '>Green</option>' +
        '<option value="blue"' + (r.value==='blue'?' selected':'') + '>Blue</option>' +
        '<option value="purple"' + (r.value==='purple'?' selected':'') + '>Purple</option>' +
      '</select>';
  }
  if (r.field === 'flag') {
    return '<select data-rule-path="' + p + '" data-rule-key="value" style="flex:1;">' +
        '<option value="flagged"' + (r.value==='flagged'?' selected':'') + '>Pick</option>' +
        '<option value="rejected"' + (r.value==='rejected'?' selected':'') + '>Reject</option>' +
        '<option value="none"' + (r.value==='none'?' selected':'') + '>No flag</option>' +
      '</select>';
  }
  if (r.field === 'prediction_status') {
    return '<select data-rule-path="' + p + '" data-rule-key="value" style="flex:1;">' +
        '<option value="pending"' + (r.value==='pending'?' selected':'') + '>Pending</option>' +
        '<option value="accepted"' + (r.value==='accepted'?' selected':'') + '>Accepted</option>' +
        '<option value="rejected"' + (r.value==='rejected'?' selected':'') + '>Rejected</option>' +
      '</select>';
  }
  if (r.field === 'extension') return ruleExtensionSelect(r, p);
  if (r.field === 'folder') return ruleFolderSelect(r, p);
  if (r.field === 'timestamp') {
    if (r.op === 'between') {
      var from = Array.isArray(r.value) ? (r.value[0] || '') : '';
      var to   = Array.isArray(r.value) ? (r.value[1] || '') : '';
      return '<div style="flex:1;display:flex;gap:6px;align-items:center;">' +
          '<input type="date" value="' + escapeAttr(from) + '" data-rule-path="' + p + '" data-rule-key="value_from"  style="flex:1;">' +
          '<span style="color:var(--text-ghost);font-size:11px;">and</span>' +
          '<input type="date" value="' + escapeAttr(to) + '" data-rule-path="' + p + '" data-rule-key="value_to"  style="flex:1;">' +
        '</div>';
    }
    if (r.op === 'recent_days') {
      var n = (typeof r.value === 'number' || (typeof r.value === 'string' && r.value !== '')) ? r.value : 7;
      return '<div style="flex:1;display:flex;gap:6px;align-items:center;">' +
          '<input type="number" min="1" value="' + escapeAttr(String(n)) + '" data-rule-path="' + p + '" data-rule-key="value"  style="width:80px;">' +
          '<span style="color:var(--text-ghost);font-size:11px;">days</span>' +
        '</div>';
    }
  }
  var numeric = NUMERIC_RULE_FIELDS.indexOf(r.field || '') !== -1;
  if (numeric && r.op === 'between') {
    // Two inputs, matching the [low, high] pair the backend expects. A
    // single input here dropped the upper bound on save.
    var lo = Array.isArray(r.value) ? (r.value[0] == null ? '' : r.value[0]) : '';
    var hi = Array.isArray(r.value) ? (r.value[1] == null ? '' : r.value[1]) : '';
    return '<div style="flex:1;display:flex;gap:6px;align-items:center;">' +
        '<input type="number" step="any" value="' + escapeAttr(String(lo)) + '" data-rule-path="' + p + '" data-rule-key="value_from"  style="flex:1;">' +
        '<span style="color:var(--text-ghost);font-size:11px;">and</span>' +
        '<input type="number" step="any" value="' + escapeAttr(String(hi)) + '" data-rule-path="' + p + '" data-rule-key="value_to"  style="flex:1;">' +
      '</div>';
  }
  return '<input type="' + (numeric ? 'number' : 'text') + '" value="' +
    escapeAttr(String(r.value == null ? '' : r.value)) +
    '" data-rule-path="' + p + '" data-rule-key="value" ' +
    ' placeholder="value" style="flex:1;">';
}

function ruleExtensionSelect(/** @type {BrowseRule} */ r, /** @type {string} */ p) {
  // Extension dropdown is sourced from /api/photos/extensions for the
  // library. If the current rule value isn't in that list
  // (legacy rule, freshly switched field), include it as a sticky
  // option so the user can see+keep it instead of having it silently
  // snap to the first known extension on next render.
  return '<select data-rule-path="' + p + '" data-rule-key="value" style="flex:1;">' +
      (collectionExtensions.length === 0
        ? '<option value="">(no extensions yet — scan a folder)</option>'
        : '') +
      (r.value && !collectionExtensions.some(function(ext) { return ext === r.value; })
        ? '<option value="' + escapeAttr(String(r.value)) + '" selected>' + escapeHtml(String(r.value)) + '</option>'
        : '') +
      collectionExtensions.map(function(ext) {
        return '<option value="' + escapeAttr(ext) + '"' + (r.value===ext?' selected':'') + '>' + escapeHtml(ext) + '</option>';
      }).join('') +
    '</select>';
}

function ruleFolderSelect(/** @type {BrowseRule} */ r, /** @type {string} */ p) {
  // Folder dropdown shows the path (full path is the value the
  // backend matches with f.path LIKE ?). Display is the path too —
  // basenames collide across folders and a smart-collection author
  // can't disambiguate "January" between /2023/January and /2024.
  var paths = collectionFolders.map(function(f){ return f.path; });
  var stickyFolder = (r.value && !paths.some(function(path) { return path === r.value; }))
    ? '<option value="' + escapeAttr(String(r.value)) + '" selected>' + escapeHtml(String(r.value)) + '</option>'
    : '';
  return '<select data-rule-path="' + p + '" data-rule-key="value" style="flex:1;">' +
      (collectionFolders.length === 0
        ? '<option value="">(no folders in this library)</option>'
        : '') +
      stickyFolder +
      collectionFolders.map(function(f) {
        return '<option value="' + escapeAttr(f.path) + '"' + (r.value===f.path?' selected':'') + '>' + escapeHtml(f.path) + '</option>';
      }).join('') +
    '</select>';
}

function renderFieldOptions(/** @type {string | undefined} */ selected) {
  return Object.keys(FIELD_LABELS).map(function(field) {
    return '<option value="' + escapeAttr(field) + '"' + (selected === field ? ' selected' : '') + '>' +
      escapeHtml(FIELD_LABELS[field] || field) + '</option>';
  }).join('');
}

function renderRuleNode(/** @type {BrowseRule} */ node, /** @type {string} */ path, /** @type {number} */ depth) {
  var p = escapeAttr(path);
  var indent = Math.min(depth, 4) * 12;
  if (node.rules && !node.field) {
    var groupHtml = '<div style="margin-left:' + indent + 'px;margin-bottom:8px;padding:8px;border:1px solid var(--border-subtle);border-radius:4px;">' +
      '<div class="rule-row" style="margin-bottom:6px;">' +
      '<span style="font-size:12px;color:var(--text-dim);">Match</span>' +
      '<select data-rule-path="' + p + '" data-rule-key="mode">' +
        '<option value="all"' + (node.mode==='all'?' selected':'') + '>all</option>' +
        '<option value="any"' + (node.mode==='any'?' selected':'') + '>any</option>' +
        '<option value="none"' + (node.mode==='none'?' selected':'') + '>none</option>' +
      '</select>' +
      '<span style="font-size:12px;color:var(--text-dim);flex:1;">of these rules</span>';
    if (path) {
      groupHtml += '<button type="button" class="remove-rule" aria-label="Remove rule" data-rule-path="' + p + '" data-rule-action="removeRule">&times;</button>';
    }
    groupHtml += '</div>';
    (node.rules || []).forEach(function(child, /** @type {number} */ idx) {
      groupHtml += renderRuleNode(child, path ? path + '.' + idx : String(idx), depth + 1);
    });
    groupHtml += '<button data-rule-path="' + p + '" data-rule-action="addRuleRow" style="background:var(--bg-tertiary);color:var(--info);border:none;border-radius:4px;padding:3px 8px;font-size:11px;cursor:pointer;margin-right:4px;">+ Rule</button>' +
      '<button data-rule-path="' + p + '" data-rule-action="addRuleGroup" style="background:var(--bg-tertiary);color:var(--info);border:none;border-radius:4px;padding:3px 8px;font-size:11px;cursor:pointer;">+ Group</button>' +
      '</div>';
    return groupHtml;
  }
  var ops = FIELD_OPS[node.field || ''] || [];
  // Preserve newer filter-bar expressions instead of presenting a text
  // input that flattens a value list on edit, or a misleading field/op.
  if (!FIELD_OPS[node.field || ''] || ops.indexOf(node.op || '') === -1) {
    var description = window.VireoFilter
      ? window.VireoFilter.describeRule(/** @type {Parameters<typeof window.VireoFilter.describeRule>[0]} */ (node))
      : [node.field,node.op,node.value_label || JSON.stringify(node.value)].join(' ');
    return '<div class="rule-row" style="margin-left:' + indent + 'px;">' +
      '<span class="collection-preserved-rule" style="flex:1;">' + escapeHtml(description) + '</span>' +
      '<button type="button" class="remove-rule" aria-label="Remove rule" data-rule-path="' + p + '" data-rule-action="removeRule">&times;</button></div>';
  }
  var opOptions = ops.map(function(op) {
    var label = OP_LABELS[op] || op;
    return '<option value="' + escapeAttr(op) + '"' + (node.op===op?' selected':'') + '>' + escapeHtml(label) + '</option>';
  }).join('');
  return '<div class="rule-row" style="margin-left:' + indent + 'px;">' +
    '<select data-rule-path="' + p + '" data-rule-key="field">' +
      renderFieldOptions(node.field) +
    '</select>' +
    '<select data-rule-path="' + p + '" data-rule-key="op">' +
      opOptions +
    '</select>' +
    renderRuleValueInput(node, path) +
    '<button type="button" class="remove-rule" aria-label="Remove rule" data-rule-path="' + p + '" data-rule-action="removeRule">&times;</button>' +
  '</div>';
}

function renderRules() {
  var ruleRows = /** @type {HTMLElement} */ (document.getElementById('ruleRows'));
  ruleRows.innerHTML = renderRuleNode(collectionEditorRoot, '', 0);
  schedulePreviewUpdate();
}

/** @returns {BrowseRule} */
function coerceRuleForSave(/** @type {BrowseRule} */ node) {
  function num(/** @type {BrowseRuleValue | undefined} */ v) {
    var n = parseFloat(String(v));
    return isNaN(n) ? 0 : n;
  }
  if (node.rules && !node.field) {
    return {
      ...node,
      mode: (['all', 'any', 'none'].indexOf(node.mode || '') !== -1) ? node.mode : 'all',
      rules: (node.rules || []).map(coerceRuleForSave),
    };
  }
  var val = node.value;
  if (NUMERIC_RULE_FIELDS.indexOf(node.field || '') !== -1) {
    if (node.op === 'between') {
      var pair = Array.isArray(val) ? val : [val, val];
      val = [num(pair[0]), num(pair[1])];
    } else {
      val = num(val);
    }
  } else if (['has_mask', 'has_jpeg_companion', 'has_gps', 'has_location_keyword',
              'location_keyword_missing', 'inat_submitted', 'is_duplicate',
              'needs_review', 'all'].indexOf(node.field || '') !== -1) {
    val = (val === true || val === 1 || val === '1' || val === 'true') ? 1 : 0;
  } else if (node.field === 'timestamp' && node.op === 'recent_days') {
    val = parseInt(String(val), 10) || 0;
  } else if (node.field === 'timestamp' && node.op === 'between') {
      var from = Array.isArray(val) ? (val[0] || '') : '';
      var to   = Array.isArray(val) ? (val[1] || '') : '';
      val = [from, to];
  }
  return {...node,value:val};
}

export function serializeCollectionRules() {
  return coerceRuleForSave(collectionEditorRoot);
}

async function saveCollection() {
  const save = /** @type {HTMLButtonElement} */ (document.getElementById('collectionSaveBtn'));
  if (save.disabled) return;
  const name = /** @type {HTMLInputElement} */ (document.getElementById('collectionName')).value.trim();
  const message = /** @type {HTMLElement} */ (document.getElementById('collectionWarning'));
  const {prompt,strength} = visualFields();
  if (!name || (visualEnabled().checked && !prompt.value.trim())) {
    message.textContent = !name ? 'Enter a collection name.' : 'Enter a visual search or turn it off.';
    return;
  }
  const visual = visualEnabled().checked ? {prompt:prompt.value.trim(),strength:strength.value} : null;
  // Omitting an unchanged clause preserves its stored definition. Only an
  // explicit uncheck may clear it. An empty rule group is valid for visual-only searches.
  const changed = visual?.prompt !== originalVisual?.prompt || visual?.strength !== originalVisual?.strength;
  const rulesChanged = !collectionEditingId || JSON.stringify(collectionEditorRoot) !== initialRules;
  const body = {name,expected,...(rulesChanged ? {rules:serializeCollectionRules()} : {}),...(changed ? {visual} : {})};
  const url = collectionEditingId ? '/api/collections/' + collectionEditingId : '/api/collections';
  const opening = session;
  save.disabled = true;
  try {
    await window.safeFetch(url, {
      method: collectionEditingId ? 'PUT' : 'POST',
      headers: {'Content-Type':'application/json'}, body:JSON.stringify(body),
    });
    if (opening === session) hideCollectionModal(true);
  } catch (error) {
    if (opening === session) {
      message.textContent = error instanceof Error ? error.message : 'Could not save collection.';
      save.disabled = false;
    }
  }
}
