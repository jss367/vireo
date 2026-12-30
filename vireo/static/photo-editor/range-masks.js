// Named tone and detail adjustments sharing the photo's editable subject snapshot.
import { cancelPointColorPicker, togglePointColorPicker } from './color.js';
import { markChanged } from './crop.js';
import { ensureLocalMask, rebuildLocalSection, refreshMaskOverlay, showOverlay } from './local-adjustments.js';
import { cancelMaskBrush, maskBrush, setMaskBrushMode, syncRangeBrush } from './mask-brush.js';
import { recipeKey } from './recipe.js';
import { safeFetch, showToast } from './shared.js';
import { editorErrorMessage, state } from './state.js';
import { toggleBeforePreview } from './zoom.js';

const MAX_RANGES = 8;
/** @type {{load: number, update: number}|null} */
let pendingEye = null;

/** @param {string} id */
function button(id) {
  return /** @type {HTMLButtonElement} */ (document.getElementById(id));
}

/** @param {string} id */
function input(id) {
  return /** @type {HTMLInputElement} */ (document.getElementById(id));
}

/** @param {string} id */
function select(id) {
  return /** @type {HTMLSelectElement} */ (document.getElementById(id));
}

function selectedRange() {
  return state.recipe.local?.ranges?.[state.rangeIndex];
}

/** @typedef {'low'|'high'|'softness'|'hue'|'width'} SelectionKey */
/** @typedef {'exposure'|'shadows'|'highlights'|'contrast'|'saturation'|'sharpen'|'noise_reduction'} AdjustmentKey */
/** @type {[SelectionKey|AdjustmentKey,string,number,number,number,string][]} */
const controls = [
  ['low', 'Minimum', 0, 100, 1, '%'],
  ['high', 'Maximum', 0, 100, 1, '%'],
  ['softness', 'Softness', 0, 50, 1, '%'],
  ['hue', 'Hue', 0, 359, 1, '°'],
  ['width', 'Hue range', 1, 180, 1, '°'],
  ['exposure', 'Exposure', -5, 5, 0.05, ''],
  ['shadows', 'Shadows', -100, 100, 1, ''],
  ['highlights', 'Highlights', -100, 100, 1, ''],
  ['contrast', 'Contrast', -100, 100, 1, ''],
  ['saturation', 'Saturation', -100, 100, 1, ''],
  ['sharpen', 'Sharpen', -100, 100, 1, ''],
  ['noise_reduction', 'Denoise', -100, 100, 1, ''],
];

/** @param {string} key */
function controlId(key) {
  if (key === 'noise_reduction') return 'rangeNoiseReduction';
  return 'range' + key.charAt(0).toUpperCase() + key.slice(1);
}

/** @param {SelectionKey|AdjustmentKey} key @returns {key is SelectionKey} */
function isSelection(key) {
  return ['low', 'high', 'softness', 'hue', 'width'].includes(key);
}

/** @param {EditorRangeMask} range */
function syncSliders(range) {
  /** @type {HTMLElement} */ (document.getElementById('rangeHueControls')).hidden = range.hue == null;
  input('rangeUseHue').checked = range.hue != null;
  for (const [key, , , , step, unit] of controls) {
    const id = controlId(key);
    const value = (isSelection(key) ? range[key] : range.adjustments[key]) ?? 0;
    input(id).value = String(value);
    /** @type {HTMLElement} */ (document.getElementById(id + 'Value')).textContent =
      value.toFixed(step === 1 ? 0 : 2) + unit;
  }
}

export function syncRangeOverlayButton() {
  const toggle = button('rangeOverlayBtn');
  toggle.setAttribute('aria-pressed', String(state.rangeOverlay));
  toggle.classList.toggle('active', state.rangeOverlay);
  toggle.textContent = state.rangeOverlay ? 'Hide Range' : 'Show Range';
}

export function syncRangeControls() {
  const ranges = state.recipe.local?.ranges || [];
  state.rangeIndex = Math.max(0, Math.min(state.rangeIndex, ranges.length - 1));
  const current = selectedRange();
  const list = select('rangeSelect');
  list.replaceChildren();
  ranges.forEach((item, i) => list.add(new Option(item.name, String(i))));
  list.value = String(state.rangeIndex);
  syncAddButtons();
  /** @type {HTMLElement} */ (document.getElementById('rangeFields')).hidden = !current;
  if (!current && state.rangeOverlay) showOverlay(null);
  syncRangeBrush();
  syncRangeOverlayButton();
  if (!current) return;
  input('rangeName').value = current.name;
  select('rangeRegion').value = current.region;
  select('rangeMode').value = current.mode;
  syncSliders(current);
}

function syncAddButtons() {
  const busy = pendingEye?.load === state.loadSeq && pendingEye.update === state.localMaskUpdateSeq;
  const full = (state.recipe.local?.ranges?.length || 0) >= MAX_RANGES;
  button('addRange').disabled = full || busy;
  button('selectEye').disabled = full || busy;
  button('selectEye').textContent = busy ? 'Selecting…' : 'Select Eye';
}

async function selectEye() {
  if (state.loading || maskBrush.busy || button('selectEye').disabled) return;
  cancelMaskBrush();
  cancelPointColorPicker();
  const token = {load: state.loadSeq, update: state.localMaskUpdateSeq};
  const sequence = maskBrush.sequence;
  const saved = state.savedRecipeSeq;
  const key = recipeKey(state.recipe);
  const mask = state.localMask;
  const current = () => pendingEye === token && token.load === state.loadSeq &&
    token.update === state.localMaskUpdateSeq && sequence === maskBrush.sequence &&
    !state.loading && saved === state.savedRecipeSeq && mask === state.localMask && key === recipeKey(state.recipe);
  pendingEye = token;
  syncAddButtons();
  try {
    /** @type {{mask: EditorMask, brush: NonNullable<EditorRangeMask['brush']>}} */
    const data = await safeFetch('/api/photos/' + state.photoId + '/local-mask/eye', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({mask}),
    }, {toast: false});
    if (!current()) return;
    state.localMask = data.mask;
    appendRange(data.brush);
  } catch (error) {
    if (current()) showToast(editorErrorMessage(error) || 'Could not select an eye.', 'error');
  } finally {
    if (pendingEye === token) {
      pendingEye = null;
      syncAddButtons();
    }
  }
}

async function addRange() {
  if (state.loading || maskBrush.busy || (state.recipe.local?.ranges?.length || 0) >= MAX_RANGES) return;
  cancelMaskBrush();
  cancelPointColorPicker();
  const seq = state.localMaskUpdateSeq;
  button('addRange').disabled = true;
  button('selectEye').disabled = true;
  // ensureLocalMask reports snapshot failures and updates availability.
  const snapshot = await ensureLocalMask().catch(() => null);
  if (seq !== state.localMaskUpdateSeq || state.loading) return;
  if (!snapshot || snapshot !== state.localMask) {
    syncRangeControls();
    return;
  }
  appendRange();
}

/** @param {EditorRangeMask['brush']} [brush] */
function appendRange(brush) {
  const ranges = (state.recipe.local?.ranges || []).slice();
  state.rangeIndex = ranges.length;
  const label = brush ? 'Eye' : 'Range';
  let number = brush ? 1 : ranges.length + 1;
  let name = brush ? label : label + ' ' + number;
  while (ranges.some(item => item.name === name)) name = label + ' ' + (++number);
  ranges.push({
    name, ...(brush && {brush}), region: 'subject', mode: 'intersect',
    low: 0, high: 100, softness: 10, adjustments: {},
  });
  rebuildLocalSection(ranges);
  syncRangeControls();
  markChanged(true);
  if (state.showBefore) toggleBeforePreview();
  showOverlay('range');
  document.getElementById('rangeFields')?.scrollIntoView({block: 'nearest'});
}

function removeRange() {
  if (state.loading || !selectedRange()) return;
  cancelPointColorPicker();
  cancelMaskBrush();
  const ranges = state.recipe.local?.ranges?.slice() || [];
  ranges.splice(state.rangeIndex, 1);
  rebuildLocalSection(ranges);
  syncRangeControls();
  markChanged(true);
}

/** @param {SelectionKey|AdjustmentKey} key @param {number} value */
function moveSlider(key, value) {
  const range = selectedRange();
  if (!range || state.loading) return;
  if (isSelection(key)) {
    range[key] = value;
    if (key === 'low') range.high = Math.max(range.high, value);
    if (key === 'high') range.low = Math.min(range.low, value);
  } else if (value) {
    range.adjustments[key] = value;
  } else {
    delete range.adjustments[key];
  }
  syncSliders(range);
  markChanged(true);
}

/** @param {number|null} hue */
function setHue(hue) {
  const range = selectedRange();
  if (!range || state.loading) return;
  if (hue === null) {
    delete range.hue;
    delete range.width;
  } else {
    range.hue = Math.round(hue) % 360;
    range.width ??= 30;
  }
  syncSliders(range);
  markChanged(true);
}

export function bindRangeMasks() {
  for (const [key, label, min, max, step] of controls) {
    const host = key === 'hue' || key === 'width' ? 'rangeHueControls' :
      (isSelection(key) ? 'rangeBrightnessControls' : 'rangeToneControls');
    const id = controlId(key);
    const row = document.createElement('div');
    row.className = 'control-row';
    row.innerHTML = '<label for="' + id + '">' + label + '</label>' +
      '<input type="range" id="' + id + '" min="' + min + '" max="' + max + '" step="' + step + '">' +
      '<span class="control-value" id="' + id + 'Value"></span>';
    document.getElementById(host)?.appendChild(row);
    input(id).addEventListener('input', () => moveSlider(key, Number(input(id).value)));
  }
  button('addRange').addEventListener('click', addRange);
  button('selectEye').addEventListener('click', selectEye);
  button('removeRange').addEventListener('click', removeRange);
  button('rangeBrushAdd').addEventListener('click', () => setMaskBrushMode('add', true));
  button('rangeBrushSubtract').addEventListener('click', () => setMaskBrushMode('subtract', true));
  button('rangeBrushDone').addEventListener('click', cancelMaskBrush);
  button('rangeBrushReset').addEventListener('click', () => {
    const range = selectedRange();
    if (!range?.brush || state.loading || maskBrush.busy) return;
    cancelMaskBrush();
    if (range.brush.eye) range.brush.ref = range.brush.eye.ref;
    else delete range.brush;
    syncRangeBrush();
    markChanged(true);
    showOverlay('range');
  });
  select('rangeSelect').addEventListener('change', () => {
    cancelPointColorPicker();
    cancelMaskBrush();
    state.rangeIndex = Number(select('rangeSelect').value);
    syncRangeControls();
    refreshMaskOverlay();
  });
  input('rangeName').addEventListener('change', () => {
    const range = selectedRange();
    if (!range || state.loading) return;
    range.name = input('rangeName').value.trim() || range.name;
    syncRangeControls();
    markChanged(false);
  });
  for (const id of ['rangeRegion', 'rangeMode']) {
    select(id).addEventListener('change', () => {
      const range = selectedRange();
      if (!range || state.loading) return;
      range.region = /** @type {EditorRangeMask['region']} */ (select('rangeRegion').value);
      range.mode = /** @type {EditorRangeMask['mode']} */ (select('rangeMode').value);
      markChanged(true);
    });
  }
  button('rangeOverlayBtn').addEventListener('click', () => {
    if (maskBrush.busy) return;
    cancelMaskBrush();
    if (state.showBefore) toggleBeforePreview();
    showOverlay(state.rangeOverlay ? null : 'range');
  });
  input('rangeUseHue').addEventListener('change', () => {
    cancelPointColorPicker();
    setHue(input('rangeUseHue').checked ? 0 : null);
  });
  button('rangePick').addEventListener('click', () => togglePointColorPicker(setHue));
}
