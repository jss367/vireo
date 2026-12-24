// Each eye owns one complete group of settings. The working recipe keeps
// their values in place for the controls, even when the group is off.
import { cancelPointColorPicker } from './color.js';
import { recordEditorHistory } from './history.js';
import { refreshMaskOverlay, showOverlay } from './local-adjustments.js';
import { cancelMaskBrush, maskBrush } from './mask-brush.js';
import { syncLensProfileControls } from './optics.js';
import { updatePreview } from './preview.js';
import { recipeForSave, updateDirtyState } from './recipe.js';
import { cloneRecipe, state } from './state.js';

/** @typedef {{name:string, keys:(keyof EditorAdjustments)[], button:HTMLButtonElement, controls:HTMLElement}} Section */
/** @type {Section[]} */
const sections = [];
/** @type {{section:Section, pointerId:number, start:number, recipe:EditorRecipe}|null} */
let comparison = null;
const HOLD_MS = 300;

/** @param {Section} section @param {EditorSettings} settings */
function hasSettings(section, settings) {
  if (section.name === 'local') return !!settings.local;
  return section.keys.some(key => settings.adjustments?.[key] !== undefined);
}

/** @param {EditorRecipe} recipe */
export function recipeForEditing(recipe) {
  const out = cloneRecipe(recipe);
  const disabled = out.disabled;
  if (disabled) {
    delete out.disabled;
    if (disabled.adjustments) out.adjustments = {...out.adjustments, ...disabled.adjustments};
    if (disabled.local) out.local = disabled.local;
    out.disabledSections = sections.filter(section => hasSettings(section, disabled)).map(section => section.name);
  }
  return out;
}

// Only canonical, non-neutral settings reach storage. Keep them separate
// from the active values read by the renderer and by older clients.
/** @param {EditorRecipe} out */
export function separateDisabledSettings(out) {
  const names = out.disabledSections;
  delete out.disabledSections;
  if (!names?.length) return;
  /** @type {EditorSettings} */
  const disabled = {};
  if (names.includes('local') && out.local) {
    disabled.local = out.local;
    delete out.local;
  }
  const adj = out.adjustments;
  if (adj) {
    for (const section of sections) {
      if (!names.includes(section.name)) continue;
      for (const key of section.keys) {
        if (adj[key] === undefined) continue;
        Object.assign(disabled.adjustments ??= {}, {[key]: adj[key]});
        delete adj[key];
      }
    }
    if (!Object.keys(adj).length) delete out.adjustments;
  }
  if (disabled.local || disabled.adjustments) out.disabled = disabled;
}

/** @param {EditorRecipe} recipe @param {string} name */
function toggle(recipe, name) {
  const off = recipe.disabledSections || [];
  recipe.disabledSections = off.includes(name) ? off.filter(key => key !== name) : [...off, name];
  if (!recipe.disabledSections.length) delete recipe.disabledSections;
}

/** @param {EditorRecipe} recipe */
export function recipeDuringComparison(recipe) {
  if (!comparison || comparison.recipe !== recipe || state.showBefore) return recipe;
  const preview = {...recipe};
  toggle(preview, comparison.section.name);
  return preview;
}

/** @param {EditorRecipe} [saved] */
export function syncSectionControls(saved = recipeForSave(state.recipe)) {
  const off = recipeDuringComparison(state.recipe).disabledSections || [];
  if (!comparison && off.includes('local')) {
    // Reverting to a saved edit can turn the panel off while a tool is active.
    if (maskBrush.mode) cancelMaskBrush();
    if (state.maskOverlay) showOverlay(null);
  }
  for (const section of sections) {
    const {button, controls, name} = section;
    const enabled = !off.includes(name);
    const empty = !hasSettings(section, saved) && !hasSettings(section, saved.disabled || {});
    const disabled = empty || state.showBefore || state.loading;
    const title = state.showBefore ? 'Return to current edits to compare sections' :
      empty ? 'No adjustments to compare' : 'Click to turn ' + (enabled ? 'off' : 'on') + '. Hold to compare.';
    if (button.disabled !== disabled) button.disabled = disabled;
    if (button.title !== title) button.title = title;
    if (button.getAttribute('aria-pressed') !== String(enabled)) {
      controls.inert = !enabled;
      button.setAttribute('aria-pressed', String(enabled));
    }
  }
}

/** @param {Section} section */
function commitToggle(section) {
  toggle(state.recipe, section.name);
  if (section.name === 'local') state.localMaskUpdateSeq++;
  if (section.name === 'point_color' || section.name === 'local') cancelPointColorPicker();
  recordEditorHistory();
  updateDirtyState();
}

function showComparison() {
  syncSectionControls();
  syncLensProfileControls();
  refreshMaskOverlay();
  updatePreview({comparison: true});
}

/** @param {PointerEvent} [event] */
export function finishSectionComparison(event) {
  if (!comparison || (event && event.pointerId !== comparison.pointerId)) return;
  const {section, start, recipe} = comparison;
  comparison = null;
  if (recipe !== state.recipe || state.loading) return;
  if (event?.type === 'pointerup' && event.timeStamp - start < HOLD_MS && !section.button.disabled) {
    commitToggle(section);
    return; // The press already requested this exact preview.
  }
  showComparison();
}

/** @param {Section} section */
function bindEye(section) {
  const {button} = section;
  // Render on press so a hold never waits for a long-press timer. Only a
  // short release changes the recipe, dirty flag or undo history.
  button.addEventListener('pointerdown', event => {
    if (event.button !== 0 || !event.isPrimary || comparison || button.disabled ||
        state.loading || maskBrush.busy || maskBrush.stroke) return;
    button.setPointerCapture(event.pointerId);
    comparison = {section, pointerId: event.pointerId, start: event.timeStamp, recipe: state.recipe};
    showComparison();
  });
  button.addEventListener('pointerup', finishSectionComparison);
  button.addEventListener('pointercancel', finishSectionComparison);
  button.addEventListener('lostpointercapture', finishSectionComparison);
  button.addEventListener('contextmenu', event => {
    event.preventDefault();
    event.stopPropagation();
  });
  button.addEventListener('click', event => {
    // Pointer releases were handled above. Keep native keyboard and
    // assistive-technology activation without toggling a second time.
    if (event.detail || button.disabled || comparison || state.loading || maskBrush.busy || maskBrush.stroke) return;
    commitToggle(section);
    showComparison();
  });
}

export function bindSectionToggles() {
  const template = /** @type {HTMLTemplateElement} */ (document.getElementById('sectionEye'));
  document.querySelectorAll('.panel-title[data-section]').forEach(node => {
    const heading = /** @type {HTMLElement} */ (node);
    const button = /** @type {HTMLButtonElement} */ (template.content.querySelector('button')?.cloneNode(true));
    button.setAttribute('aria-label', heading.textContent.trim() + ' enabled');
    heading.appendChild(button);
    // A single inert container covers the SVG curve editor and controls
    // created later, without changing any control's own disabled state.
    const controls = document.createElement('div');
    while (heading.nextSibling) controls.appendChild(heading.nextSibling);
    heading.after(controls);
    const keys = /** @type {(keyof EditorAdjustments)[]} */ ((heading.dataset.keys || '').split(' ').filter(Boolean));
    const section = {name: heading.dataset.section || '', keys, button, controls};
    sections.push(section);
    bindEye(section);
  });
  window.addEventListener('blur', () => finishSectionComparison());
}
