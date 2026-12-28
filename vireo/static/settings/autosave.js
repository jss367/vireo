// Per-scope load state, changed-field baselines, serialized writes, failure links, and retries.
// ES module.

import { cssEscape, rerenderSettingRow } from './all-settings.js';
import { loadConfig, _readSecretFields, saveConfig } from './config.js';
import { goToSettings, renderOverrideLinks, settingsLabel } from './page.js';
import { formatTime } from './shared.js';
import { state } from './state.js';
import { loadWsOverrides, saveWsConfig } from './workspace.js';

/* ---------- Initial load readiness ----------
 * The curated forms are populated asynchronously from /api/config and
 * /api/catalog/config. Tests (and any code that interacts with
 * form fields on load) need a way to know both have finished, otherwise
 * they can edit a field before loadConfig() overwrites it, or trigger
 * saveWsConfig() before _wsOverridesLoaded flips on and get a silent
 * no-op. The body's data-settings-ready attribute flips to "true" after
 * both initial loads have settled (success OR handled failure). */
var _settingsInitialLoads = { config: false, ws: false };
/** @param {'config'|'ws'} kind */ export function _markSettingsInitialLoad(kind) {
  _settingsInitialLoads[kind] = true;
  renderSettingsIssues();
  if (_settingsInitialLoads.config && _settingsInitialLoads.ws) {
    document.body.setAttribute('data-settings-ready', 'true');
  }
}

// ---------- Autosave status ----------
// Each save path reports its lifecycle to state.saveStatus (state.js), which
// the pill at the top-right renders.
/** @type {ReturnType<typeof setTimeout>|null} */ var _saveStatusFlashTimer = null;
var _saveGenCounter = 0;

export function _nextSaveGen() { return ++_saveGenCounter; }

// Saves for the same path are serialized: the next POST starts only after
// the previous one has settled. Generation tokens order the UI
// bookkeeping, but they cannot order what the server sees — two
// overlapping requests can reach the backend out of order, and the older
// full-form snapshot could land last and silently revert the newer edit
// while the pill says "Saved". With one request in flight per path, the
// server applies snapshots in the order they were sent, and each snapshot
// is read from the form at send time so a queued save always carries the
// latest values.
/** @type {Record<string,Promise<unknown>>} */ var _saveChains = {};
/** @type {Record<string,number>} */ var _saveChainEpochs = {};
/** @template T @param {string} path @param {()=>Promise<T>} doSave */ export function _serializedSave(path, doSave) {
  var epoch = _saveChainEpochs[path] || 0;
  var prev = _saveChains[path] || Promise.resolve();
  var run = prev.catch(function() { /* The earlier save reported its own failure. */ }).then(function() {
    // A save queued behind an in-flight POST reads the form only when its
    // turn comes. If the chain was cancelled meanwhile (settings import
    // replaced the config), that stale snapshot must not be posted.
    if ((_saveChainEpochs[path] || 0) !== epoch) {
      throw new Error('autosave cancelled');
    }
    return doSave();
  });
  _saveChains[path] = run;
  return run;
}
// Drop every save queued for a path that has not started yet, and wait
// for the one in flight (if any) to settle. Used before replacing the
// whole config so no pre-import snapshot can land after the import.
/** @param {string} path */ export function _cancelQueuedSaves(path) {
  _saveChainEpochs[path] = (_saveChainEpochs[path] || 0) + 1;
  var chain = _saveChains[path] || Promise.resolve();
  _saveStatusMark(path, 'cancel', 0);
  return chain.catch(function() { /* That save reported its own failure. */ });
}

/** @param {string} path @param {'pending'|'inflight'|'ok'|'error'|'cancel'} phase @param {number} gen */ export function _saveStatusMark(path, phase, gen) {
  if (phase === 'pending') {
    // Debounced writes are singleton per path (clearTimeout drops any
    // older timer), so overwrite rather than accumulate — otherwise a
    // superseded pending gen would linger forever.
    state.saveStatus.pending[path] = gen;
  } else if (phase === 'inflight') {
    // A request reads all pending edits when its turn starts. This
    // matters for direct _saveConfigNow() callers (the NAS wizard clears
    // the debounce timer and flushes with a freshly minted gen): without
    // the <= the superseded pending gen would never clear and the pill
    // would read "Saving…" forever.
    if (state.saveStatus.pending[path] !== undefined && state.saveStatus.pending[path] <= gen) {
      delete state.saveStatus.pending[path];
    }
    if (!state.saveStatus.inflight[path]) state.saveStatus.inflight[path] = {};
    state.saveStatus.inflight[path][gen] = true;
  } else if (phase === 'ok' || phase === 'error') {
    if (state.saveStatus.inflight[path]) {
      delete state.saveStatus.inflight[path][gen];
      if (Object.keys(state.saveStatus.inflight[path]).length === 0) {
        delete state.saveStatus.inflight[path];
      }
    }
    // Only let the LATEST completion define the visible outcome. An older
    // 'ok' arriving after a newer 'error' must not overwrite the failure,
    // and vice versa. Ties (same gen) update in call order.
    var prev = state.saveStatus.lastResult[path];
    if (!prev || gen >= prev.gen) {
      state.saveStatus.lastResult[path] = { gen: gen, phase: phase };
    }
    if (phase === 'ok') state.saveStatus.lastSavedAt = new Date();
  } else if (phase === 'cancel') {
    // A queued write was dropped on purpose (settings import replaces the
    // whole config). Nothing was persisted, so don't claim a save happened.
    delete state.saveStatus.pending[path];
  }
  _renderSaveStatus();
}

function _renderSaveStatus() {
  var el = /** @type {HTMLElement} */ (document.getElementById('settingsSaveStatus'));
  if (!el) return;
  var busy = Object.keys(state.saveStatus.pending).length > 0 ||
             Object.keys(state.saveStatus.inflight).length > 0;
  var failed = Object.keys(state.saveStatus.lastResult).some(function(p) {
    return state.saveStatus.lastResult[p]?.phase === 'error';
  });
  clearTimeout(_saveStatusFlashTimer ?? undefined);
  el.classList.remove('flash');
  if (busy) {
    el.setAttribute('data-state', 'saving');
    el.textContent = String('Saving\u2026');
    el.title = 'Your change is being written to disk.';
  } else if (failed) {
    el.setAttribute('data-state', 'error');
    el.textContent = String('Save failed \u2014 changes not saved');
    el.title = 'Use Retry for the affected settings.';
  } else if (state.saveStatus.lastSavedAt) {
    var t = formatTime(state.saveStatus.lastSavedAt, {
      hour: '2-digit', minute: '2-digit', second: '2-digit'
    });
    el.setAttribute('data-state', 'saved');
    el.textContent = String('Saved \u2713 ' + t);
    el.title = 'All changes on this page are saved automatically. Last saved at ' + t + '.';
    el.classList.add('flash');
    _saveStatusFlashTimer = setTimeout(function() { el.classList.remove('flash'); }, 2000);
  } else {
    el.removeAttribute('data-state');
    el.textContent = String('');
    el.title = '';
  }
}

// The keys of failed changes that a reload replaced with stored values, per
// scope.
/** @type {Record<string,string[]>} */
var settingsDiscarded = {};

/** @param {SettingsSnapshot} values */
export function flattenSettings(values) {
  const {pipeline,...flat} = values;
  for (const [key,value] of Object.entries(pipeline || {})) flat['pipeline.'+key] = value;
  return flat;
}

/** @param {SettingsSnapshot} flat */
export function settingsPayload(flat) {
  /** @type {SettingsSnapshot} */ const payload = {};
  /** @type {SettingsSnapshot} */ const pipeline = {};
  for (const [key,value] of Object.entries(flat)) {
    if (key.startsWith('pipeline.')) pipeline[key.slice(9)] = value;
    else payload[key] = value;
  }
  if (Object.keys(pipeline).length) payload.pipeline = pipeline;
  return payload;
}

/** @param {string} scope @param {SettingsSnapshot} values */
export function settingsChanges(scope,values) {
  const baseline = state.baseline[scope];
  if (!baseline) throw new Error('Settings have not loaded.');
  return Object.fromEntries(Object.entries(values).filter(([key,value]) =>
    state.failures[scope]?.includes(key) || JSON.stringify(value) !== JSON.stringify(baseline[key])));
}

/** @param {string} scope @param {SettingsSnapshot} values */
export function recordSettingsFailure(scope,values) {
  // A lost POST response can hide a committed change from an in-flight Advanced read.
  if (Object.keys(values).length) state.allSettings.curatedRevision++;
  state.failures[scope] = Array.from(new Set([...(state.failures[scope] || []), ...Object.keys(values)]));
  delete settingsDiscarded[scope];
  renderSettingsIssues();
}

/** @param {string} scope @param {SettingsSnapshot} values @param {SettingsSnapshot} [formValues] */
export function commitSettingsChanges(scope,values,formValues = values) {
  Object.assign(state.baseline[scope] || {},formValues);
  const remaining = state.failures[scope]?.filter(key => !Object.hasOwn(values,key));
  if (remaining?.length) state.failures[scope] = remaining;
  else delete state.failures[scope];
  delete settingsDiscarded[scope];
  if (Object.keys(values).length) state.allSettings.curatedRevision++;
  const layers = state.allSettings.values;
  if (layers) {
    const layer = scope === 'workspace' ? layers.workspace : layers.global;
    for (const [key,value] of Object.entries(values)) {
      if (!state.allSettings.schema?.[key]) continue;
      const inherits = scope === 'workspace' ? value === null :
        JSON.stringify(value) === JSON.stringify(layers.default[key]);
      if (inherits) delete layer[key];
      else layer[key] = /** @type {SettingsValue} */ (value);
      rerenderSettingRow(key);
    }
    renderOverrideLinks();
  }
  renderSettingsIssues();
}

/** @param {string} scope @param {SettingsSnapshot|null} baseline @param {SettingsSnapshot} prior */
export function setSettingsBaseline(scope,baseline,prior = {}) {
  state.baseline[scope] = baseline;
  if (scope === 'config') {
    document.getElementById('resetPipeline')?.toggleAttribute('disabled', !baseline);
  }
  if (baseline && state.failures[scope]?.length) {
    const loaded = scope === 'config' ? {...baseline,..._readSecretFields()} : baseline;
    const replaced = (state.failures[scope] || []).filter(key =>
      JSON.stringify(prior[key]) !== JSON.stringify(loaded[key]));
    if (replaced.length) settingsDiscarded[scope] = replaced;
    else delete settingsDiscarded[scope];
    delete state.failures[scope];
    delete state.saveStatus.lastResult[scope];
    _renderSaveStatus();
  }
  const selector = scope === 'workspace' ? '[id^=wsOverride_],[id^=wsVal_]' : '[data-setting-keys]';
  for (const el of Array.from(document.querySelectorAll(/** @type {'div'} */ (selector)))) {
    const row = el.closest('.setting-row') || el.closest('.section');
    if (row instanceof HTMLElement) row.inert = !baseline;
  }
  renderSettingsIssues();
}

const reloadingSettingsScopes = new Set();

/** @param {string} scope */
export function settingsReloadButton(scope) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'btn-sm';
  button.textContent = scope === 'config' ? 'Reload global settings' : 'Reload library settings';
  button.dataset.reloadScope = scope;
  button.disabled = reloadingSettingsScopes.has(scope);
  button.addEventListener('click', async () => {
    if (reloadingSettingsScopes.has(scope)) return;
    reloadingSettingsScopes.add(scope);
    const buttons = () => document.querySelectorAll(/** @type {'button'} */ ('button[data-reload-scope="'+scope+'"]'));
    buttons().forEach(item => { item.disabled = true; });
    try {
      if (await (scope === 'config' ? loadConfig() : loadWsOverrides())) {
        buttons().forEach(item => item.remove());
      }
    } finally {
      reloadingSettingsScopes.delete(scope);
      buttons().forEach(item => { item.disabled = false; });
    }
  });
  return button;
}

export function renderSettingsIssues() {
  const container = document.getElementById('settingsSaveIssues');
  if (!container) return;
  container.replaceChildren();
  for (const scope of ['config','workspace']) {
    const name = scope === 'config' ? 'Global' : state.workspaceName;
    const group = document.createElement('div');
    if (!state.baseline[scope]) {
      if (!_settingsInitialLoads[scope === 'config' ? 'config' : 'ws']) continue;
      group.append(name+' settings could not be loaded. ',settingsReloadButton(scope));
    } else {
      const keys = state.failures[scope] || settingsDiscarded[scope];
      if (!keys) continue;
      group.append(name + (state.failures[scope] ? ' changes could not be saved.' : ' unsaved changes were replaced by stored values.'));
      for (const key of keys) {
        const el = document.querySelector(/** @type {'div'} */ ('[data-setting-keys~="'+cssEscape(key)+'"]'));
        const panel = el?.closest('section');
        if (!el || !panel) continue;
        const link = document.createElement('a');
        link.href = '?category='+panel.dataset.settingsCategory+'#'+(scope === 'workspace' ? 'wsOverride_'+key : el.id);
        link.textContent = settingsLabel(el);
        link.addEventListener('click', event => {event.preventDefault(); goToSettings(panel.dataset.settingsCategory || '',link.hash.slice(1));});
        group.append(link);
      }
      if (state.failures[scope]) {
        const retry = document.createElement('button');
        retry.className = 'btn-sm';
        retry.textContent = 'Retry';
        retry.setAttribute('aria-label','Retry '+name+' changes');
        retry.addEventListener('click', () => { if (scope === 'config') saveConfig(); else saveWsConfig(); });
        group.append(retry);
      }
    }
    container.append(group);
  }
}
