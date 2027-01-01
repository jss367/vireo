// The shortcuts editor: rendering each context's bindings, conflict and
// bare-key checks, resets, saving, and the first load from /api/config.
// ES module.

import { FIXED } from './commands.js';
import { state } from './state.js';
import { collision, SCOPE_LABELS, scopes, RAPID_SHARED, SHORTCUT_DEFAULTS, SHORTCUT_LABELS, defaultsFor, effectiveRapidBindings } from './labels.js';
import { escapeHtml, formatShortcut, safeFetch } from './shared.js';

const RESET_ALL_STYLE = 'background:none;border:1px solid var(--text-ghost);color:var(--text-dim);'
  + 'border-radius:4px;padding:2px 10px;font-size:11px;cursor:pointer;';

/** @param {ShortcutConfig} shortcuts @param {string} ctx */
function contextHtml(shortcuts, ctx) {
  var labels = SHORTCUT_LABELS[ctx] || {};
  var values = shortcuts[ctx] || {};
  var defaults = SHORTCUT_DEFAULTS[ctx] || {};
  var html = '<section><div class="shortcut-context-title">' + labels._title +
    '<button type="button" data-shortcut-reset-context="' + ctx + '" style="' + RESET_ALL_STYLE + '">Reset All</button></div>';
  for (var action in labels) {
    if (action === '_title') continue;
    const override = ctx === 'pipeline_rapid_review' && action in RAPID_SHARED;
    // Presence-checked so an explicit '' (e.g. server-side migration
    // resolved a conflicting default) renders as "Unassigned" instead of
    // silently falling through to the default key. Otherwise the button
    // shows the default keycap but the binding does nothing.
    var current = (action in values) ? values[action] : (override ? effectiveRapidBindings(shortcuts)[action] : defaults[action] || '');
    const inherited = override && !(action in values);
    const isDefault = override ? inherited : current === defaults[action];
    const context = ctx === 'browse' ? scopes(ctx, action).map(scope => SCOPE_LABELS[scope]).join(', ') : '';
    const hint = inherited ? 'Shared photo key' : isDefault ? '' : override ? 'Queue override' : 'Default ' + formatShortcut(defaults[action]);
    var conflict = findConflict(ctx, action, current);
    const label = escapeHtml(labels[action] || action);
    html += '<div class="shortcut-row" role="group" aria-label="' + label + '">';
    html += '<span class="shortcut-action">' + label + (context ? '<small>' + context + '</small>' : '') + '</span>';
    html += '<button type="button" class="shortcut-key-btn" data-ctx="' + ctx + '" data-action="' + action + '">' +
      escapeHtml(formatShortcut(current) || 'Unassigned') + '</button>';
    html += '<span class="shortcut-default-hint">' + escapeHtml(hint) + '</span>';
    if (current) html += '<button type="button" class="shortcut-clear" data-ctx="' + ctx + '" data-action="' + action + '">Clear</button>';
    if (!isDefault) {
      html += '<button type="button" class="shortcut-reset-btn" data-ctx="' + ctx + '" data-action="' + action + '" title="Reset to default">Reset</button>';
    }
    const saved = confirmed[ctx]?.[action];
    if (values[action] !== saved) {
      const previous = override && saved === undefined ? 'shared photo shortcut' : formatShortcut(saved || '');
      html += '<span class="shortcut-conflict">' + (saving ? 'Saving…' : 'Unsaved') +
        ' · Last saved ' + escapeHtml(previous) + '</span>';
    }
    if (conflict) {
      html += '<span class="shortcut-conflict">Conflict: ' + escapeHtml(conflict) + '</span>';
    }
    html += '</div>';
  }
  return html + '</section>';
}

export function renderShortcutsEditor() {
  var shortcuts = state.currentShortcuts;
  if (!shortcuts) return;
  let html = '';
  for (const ctx of ['browse', 'review', 'pipeline_rapid_review', 'navigation']) html += contextHtml(shortcuts, ctx);
  html += '<section><div class="shortcut-context-title">Fixed shortcuts</div>';
  for (const [views, keys, label] of FIXED) {
    html += '<div class="shortcut-row"><span class="shortcut-action">' + label + '<small>' +
      views.split(' ').map(view => SCOPE_LABELS[view]).join(', ') + '</small></span><kbd>' +
      escapeHtml(keys.split(' ').map(formatShortcut).join(' / ')) + '</kbd></div>';
  }
  const editor = /** @type {HTMLElement} */ (document.getElementById('shortcutsEditor'));
  const focused = document.activeElement;
  const restore = focused instanceof HTMLButtonElement && editor.contains(focused) ? focused.dataset : null;
  editor.innerHTML = html + '</section>';
  filterEditor();
  if (restore?.action && restore.ctx) {
    const button = editor.querySelector('.shortcut-key-btn[data-ctx="' + restore.ctx + '"][data-action="' + restore.action + '"]');
    if (button instanceof HTMLButtonElement) button.focus({preventScroll:true});
  }
  renderSuggestions();
}

export function filterEditor() {
  const input = /** @type {HTMLInputElement} */ (document.getElementById('shortcutFilter'));
  const query = input.value.trim().toLowerCase();
  let matches = 0;
  for (const section of document.querySelectorAll('#shortcutsEditor section')) {
    const heading = section.querySelector('.shortcut-context-title')?.textContent;
    let visible = false;
    for (const row of section.querySelectorAll('.shortcut-row')) {
      const keys = row.querySelector('kbd, .shortcut-key-btn')?.textContent || '';
      const show = query.length === 1 ? keys.toLowerCase().split(' / ').includes(query) :
        [heading, row.textContent].join(' ').toLowerCase().includes(query);
      row.toggleAttribute('hidden', !show);
      if (show) { visible = true; matches++; }
    }
    section.toggleAttribute('hidden', !visible);
  }
  const empty = document.getElementById('noShortcutMatches');
  if (empty) empty.hidden = !!matches;
}

/** @param {string} ctx @param {string} action @param {string | undefined} keyStr @param {ShortcutConfig | null} [config] */
export function findConflict(ctx, action, keyStr, config = state.currentShortcuts) {
  return keyStr && config ? collision(ctx, action, keyStr, config) : null;
}

/** Offer a single atomic move only if clearing one editable owner resolves
 * every overlapping conflict. Fixed and system commands cannot be moved.
 * @param {string} ctx @param {string} action @param {string} key */
export function showConflict(ctx, action, key) {
  const config = state.currentShortcuts;
  const holder = document.getElementById('shortcutConflict');
  if (!config || !holder) return;
  holder.replaceChildren();
  const message = document.createElement('span');
  const cancel = document.createElement('button');
  cancel.textContent = 'Cancel';
  cancel.addEventListener('click', () => {
    holder.replaceChildren();
    const button = document.querySelector('.shortcut-key-btn[data-ctx="' + ctx + '"][data-action="' + action + '"]');
    if (button instanceof HTMLButtonElement) button.focus();
  });
  const original = JSON.stringify(config);
  const conflict = collision(ctx, action, key, config, (other, owner) => {
    const draft = structuredClone(config);
    (draft[other] ||= {})[owner] = '';
    if (collision(ctx, action, key, draft)) return;
    (draft[ctx] ||= {})[action] = key;
    const move = document.createElement('button');
    move.textContent = 'Move key and clear ' + SHORTCUT_LABELS[other]?.[owner];
    move.addEventListener('click', () => {
      holder.replaceChildren();
      if (original !== JSON.stringify(state.currentShortcuts)) return;
      state.currentShortcuts = draft;
      saveShortcuts();
    });
    holder.append(move);
  });
  message.textContent = (SHORTCUT_LABELS[ctx]?.[action] || action) + ' · ' + formatShortcut(key) + ' conflicts with ' + conflict + '. ';
  holder.prepend(message);
  holder.append(cancel);
  cancel.focus();
}

/** @param {string} ctx @param {string} action */
export function clearShortcut(ctx, action) {
  commitReset(ctx, {...state.currentShortcuts?.[ctx], [action]: ''}, [action]);
}

// Suggestions only replace known old assignments and never a user's other keys.
// Keep the original values per action, even across reloads or a lost reply.
const suggestions = [
  ['review', 'reject', 'x', 'r'],
  ['navigation', 'review', 'shift+d', ''],
  ['browse', 'clear_grid', '0', ''],
];
const backupKey = 'vireo.keyboard.previousBindings.v1';

function readBackup() {
  try {
    return /** @type {ShortcutConfig} */ (JSON.parse(localStorage.getItem(backupKey) || '{}'));
  } catch { return {}; }
}

function renderSuggestions() {
  const holder = document.getElementById('shortcutSuggestions');
  if (!holder) return;
  holder.replaceChildren();
  const backup = readBackup();
  for (const [ctx = '', action = '', before = '', after = ''] of suggestions) {
    const key = confirmed[ctx]?.[action];
    const restore = key === after && backup[ctx]?.[action] === before;
    if (key !== before && !restore) continue;
    const next = restore ? before : after;
    const button = document.createElement('button');
    button.textContent = (restore ? 'Restore ' : 'Change ') + SHORTCUT_LABELS[ctx]?.[action] +
      ' · ' + (formatShortcut(key) || 'Unassigned') + ' → ' + (formatShortcut(next) || 'Unassigned');
    button.disabled = saving || state.currentShortcuts?.[ctx]?.[action] !== key;
    button.addEventListener('click', () => {
      if (!restore) {
        try {
          (backup[ctx] ||= {})[action] = before;
          localStorage.setItem(backupKey, JSON.stringify(backup));
        } catch {
          window.showToast?.('Cannot save a backup on this device. No changes made.', 'error');
          return;
        }
      }
      commitReset(ctx, {...state.currentShortcuts?.[ctx], [action]: next}, [action]);
    });
    holder.append(button);
  }
  holder.parentElement?.toggleAttribute('hidden', !holder.childElementCount);
}

// Validate the candidate before changing the live editor state or saving.
/** @param {string} ctx @param {Record<string,string | undefined>} values @param {string[]} actions */
function commitReset(ctx, values, actions) {
  if (!state.currentShortcuts) return;
  const candidate = {...state.currentShortcuts, [ctx]: values};
  const bindings = ctx === 'pipeline_rapid_review' ? effectiveRapidBindings(candidate) : values;
  for (const action of actions) {
    const conflict = findConflict(ctx, action, bindings[action], candidate);
    if (conflict) {
      window.showToast?.('Cannot reset shortcut: conflicts with ' + conflict + '.', 'error');
      return;
    }
  }
  state.currentShortcuts = candidate;
  renderShortcutsEditor();
  saveShortcuts();
}

/** @param {string} ctx @param {string} action */
export function resetShortcut(ctx, action) {
  if (!state.currentShortcuts) return;
  const values = {...state.currentShortcuts[ctx]};
  if (ctx === 'pipeline_rapid_review' && action in RAPID_SHARED) delete values[action];
  else values[action] = SHORTCUT_DEFAULTS[ctx]?.[action] || '';
  commitReset(ctx, values, [action]);
}

/** @param {string} ctx */
export function resetContext(ctx) {
  const values = defaultsFor(ctx);
  const actions = Object.keys(ctx === 'pipeline_rapid_review' ? SHORTCUT_LABELS.pipeline_rapid_review || {} : values);
  commitReset(ctx, values, actions);
}

/** @type {ShortcutConfig} */
let confirmed = {};
let saving = false;
let queued = false;

/** @param {string} message @param {boolean} failed */
function displaySaveState(message, failed) {
  const label = document.getElementById('shortcutSaveMessage');
  if (label) label.textContent = message;
  for (const id of ['shortcutRetry', 'shortcutRestore']) {
    const button = document.getElementById(id);
    if (button) button.hidden = !failed;
  }
  // Replacing a focused capture button would lose the next keystroke.
  if (!state.capturingBtn) renderShortcutsEditor();
}

export function bindSaveRecovery() {
  document.getElementById('shortcutRetry')?.addEventListener('click', saveShortcuts);
  document.getElementById('shortcutRestore')?.addEventListener('click', () => {
    state.currentShortcuts = structuredClone(confirmed);
    // Reassert the saved snapshot in case only the previous reply was lost.
    saveShortcuts();
  });
}

// Each POST replaces the entire map. Serialize writes and coalesce any
// intervening edits into one follow-up with the latest draft.
export async function saveShortcuts() {
  if (!state.currentShortcuts) return;
  document.getElementById('shortcutConflict')?.replaceChildren();
  if (saving) { queued = true; return; }
  saving = true;
  let error;
  do {
    queued = false;
    const snapshot = structuredClone(state.currentShortcuts);
    displaySaveState('Saving shortcuts…', false);
    try {
      /** @type {{ok: boolean, keyboard_shortcuts?: ShortcutConfig}} */
      const response = await safeFetch('/api/config', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({keyboard_shortcuts: snapshot}),
      }, {toast: false});
      if (!response?.ok) throw new Error('Save was not confirmed.');
      confirmed = response.keyboard_shortcuts || snapshot;
      if (!queued) state.currentShortcuts = structuredClone(confirmed);
      document.dispatchEvent(new CustomEvent('vireo:shortcuts-saved', {detail: structuredClone(confirmed)}));
      error = '';
    } catch (e) {
      error = e instanceof Error ? e.message : String(e);
    }
  } while (queued);
  saving = false;
  displaySaveState(error ? 'Shortcuts not saved. ' + error : 'Shortcuts saved.', !!error);
}

/** Load the bindings from /api/config and render the editor. */
export function loadShortcuts() {
  return /** @type {Promise<{keyboard_shortcuts?: ShortcutConfig} | null>} */ (safeFetch('/api/config', {}, { toast: false })).then(function(cfg) {
    if (!cfg?.keyboard_shortcuts) throw new Error('Shortcut settings unavailable');
    const current = cfg.keyboard_shortcuts;
    state.currentShortcuts = current;
    // Ensure all default keys exist (for newly added shortcuts). Presence
    // check on the action: if the server-side config already includes the
    // action with an explicit empty string (e.g. a conflict-resolution
    // migration blanked it), preserve that so we don't silently re-inject
    // the default and clobber the user's other binding on save.
    for (var ctx in SHORTCUT_DEFAULTS) {
      var bindings = current[ctx] = current[ctx] || {};
      var defaults = SHORTCUT_DEFAULTS[ctx] || {};
      for (var action in defaults) {
        if (!(action in bindings)) bindings[action] = defaults[action] || '';
      }
    }
    confirmed = structuredClone(current);
    renderShortcutsEditor();
  }).catch(function() {
    const editor = document.getElementById('shortcutsEditor');
    if (editor) {
      const retry = document.createElement('button');
      retry.textContent = 'Retry';
      retry.addEventListener('click', loadShortcuts);
      editor.replaceChildren('Could not load shortcuts. ', retry);
    }
  });
}
