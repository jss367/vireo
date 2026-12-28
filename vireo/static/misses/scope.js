// Legacy ?collection_id= / ?folder_id= deep links: resolving them into filter
// rules, the fail-closed scope error, and the scope banner.
// ES module.

import { state } from './state.js';
import { VireoFilter, showToast } from './shared.js';
import { getSinceParam } from './helpers.js';
import { setMissTuningDisabled } from './tuning.js';

export function clearLegacyScopeError() {
  if (!state.legacyScopeError) return;
  state.legacyScopeError = null;
  // Keep the tuning controls (sliders, save-defaults, reset, Recompute)
  // disabled until the replacement expression has loaded. Re-enabling them
  // here would briefly let a slider nudge preview — or a fast Recompute
  // click — operate on the empty fail-closed snapshot, which the preview
  // endpoint would widen back to the whole library.
  state.legacyScopeRecoveryPending = true;
  renderMissScopeBanner();
}

/** @param {unknown} raw @returns {MissRuleRoot} */ function normalizedRuleRoot(raw) {
  if (Array.isArray(raw)) return { mode: 'all', rules: raw.filter(isMissRule) };
  if (raw && typeof raw === 'object' && 'rules' in raw && Array.isArray(raw.rules)) return {mode: 'mode' in raw && typeof raw.mode === 'string' ? raw.mode : 'all', rules: raw.rules.filter(isMissRule)};
  return { mode: 'all', rules: [] };
}

/** @param {MissRuleRoot} target @param {unknown} source */ function appendRuleRoot(target, source) {
  var root = normalizedRuleRoot(source);
  if (!root.rules.length) return;
  if ((root.mode || 'all') === 'all') {
    root.rules.forEach(function(rule) { target.rules.push(rule); });
  } else {
    target.rules.push(root);
  }
}

/**
 * Add a deep-linked collection's rules to the page's scope, or report why
 * they cannot be used, which shows no misses at all.
 * @param {MissRuleRoot} target @param {number} collectionId
 * @param {{name?: string; count_error?: string; rules?: string; visual_json?: string} | undefined} collection
 * @returns {any} the collection's visual search, if it has one
 */
function addCollectionScope(target, collection, collectionId) {
  if (!collection) {
    noteLegacyScopeError(
      'Collection #' + collectionId + ' is missing or was deleted. ' +
      'Showing no misses so bulk actions do not touch the whole library.'
    );
    return null;
  }
  var name = collection.name || ('#' + collectionId);
  if (collection.count_error) {
    noteLegacyScopeError(
      'Collection "' + name + '" is degraded (' + collection.count_error + '). ' +
      'Showing no misses so bulk actions do not touch the whole library.'
    );
    return null;
  }
  try {
    var visual = collection.visual_json ? JSON.parse(collection.visual_json) : null;
    appendRuleRoot(target, JSON.parse(collection.rules || '[]'));
    return visual;
  } catch (e) {
    noteLegacyScopeError(
      'The rules of collection "' + name + '" could not be read. ' +
      'Showing no misses so bulk actions do not touch the whole library.'
    );
    return null;
  }
}

/** @param {string} message */ export function noteLegacyScopeError(message) {
  // Append when multiple deep-link params fail (e.g. a link with both a
  // missing collection and a missing folder) so the banner surfaces both.
  state.legacyScopeError = state.legacyScopeError
    ? state.legacyScopeError + ' ' + message
    : message;
  showToast(message, 'error');
  renderMissScopeBanner();
  // Freeze the whole tuning group — not just Recompute. Preview and reset
  // still call /api/misses/preview with the current (empty) rules, which
  // widens results to every miss outside the unresolved scope; card and
  // selection handlers on that grid could then mutate photos the user
  // never scoped. Sliders re-enable once a replacement scope loads.
  setMissTuningDisabled(true);
}

export function renderMissScopeBanner() {
  var b = /** @type {HTMLElement} */ (document.getElementById('scopeBanner'));
  if (!b) return;
  var since = getSinceParam();
  var message = state.legacyScopeError || (since
    ? 'Showing only the current Process run.'
    : '');
  b.textContent = message ? message + ' ' : '';
  if (message) {
    // Build the link as a node so collection names and API errors remain text.
    var reset = document.createElement('a');
    reset.href = '/misses';
    reset.textContent = 'Show all misses';
    b.appendChild(reset);
  }
  b.hidden = !message;
}

/** @param {URLSearchParams} params @param {string} key */ function parseLegacyScopeParam(params, key) {
  if (!params.has(key)) return { present: false, valid: true, value: null };
  var raw = params.get(key);
  var normalized = String(raw == null ? '' : raw).trim();
  if (!/^[+-]?\d+$/.test(normalized)) {
    return { present: true, valid: false, value: null, raw: raw };
  }
  var value = Number(normalized);
  if (!Number.isSafeInteger(value)) {
    return { present: true, valid: false, value: null, raw: raw };
  }
  return { present: true, valid: true, value: value, raw: raw };
}

export async function applyLegacyMissScopes() {
  var current = new URL(window.location.href).searchParams;
  var collectionParam = parseLegacyScopeParam(current, 'collection_id');
  var folderParam = parseLegacyScopeParam(current, 'folder_id');
  if (!collectionParam.present && !folderParam.present) return;
  var collectionId = collectionParam.present && collectionParam.valid
    ? collectionParam.value ?? NaN : NaN;
  var folderId = folderParam.present && folderParam.valid
    ? folderParam.value ?? NaN : NaN;

  var legacyFilterKeys = [
    'rating_min', 'flag', 'color_label', 'date_from', 'date_to', 'keyword',
    'filters',
  ];
  var keepCompiledUrlRules = legacyFilterKeys.some(function(key) {
    return current.has(key);
  });
  /** @type {MissRuleRoot} */ var combined = { mode: 'all', rules: [] };
  if (keepCompiledUrlRules) appendRuleRoot(combined, VireoFilter.getUserRules());
  // A plain folder/collection deep link overrides restored page state. Keep a
  // visual clause only when it came from this URL's handoff payload; a visual
  // collection below supplies its own clause explicitly.
  var visual = keepCompiledUrlRules && VireoFilter.getVisual
    ? VireoFilter.getVisual()
    : null;

  if (!collectionParam.valid) {
    noteLegacyScopeError(
      'Invalid ?collection_id=' + collectionParam.raw + ' deep link. ' +
      'Showing no misses so bulk actions do not touch the wrong collection.'
    );
  }
  if (!folderParam.valid) {
    noteLegacyScopeError(
      'Invalid ?folder_id=' + folderParam.raw + ' deep link. ' +
      'Showing no misses so bulk actions do not touch the wrong folder.'
    );
  }

  // Track fetch failures separately from empty responses: a failed
  // /api/collections must fail closed instead of being treated as an
  // empty list (which would silently drop the collection rule and load
  // every miss in the library).
  var collectionsFetchFailed = false;
  var foldersFetchFailed = false;
  /** @type {Promise<{id:number;name?:string;path?:string;count_error?:string;rules?:string;visual_json?:string}[]>[]} */ var requests = [];
  requests.push(
    isNaN(collectionId)
      ? Promise.resolve([])
      : fetch('/api/collections').then(function(r) {
          if (!r.ok) { collectionsFetchFailed = true; return []; }
          return r.json();
        }).catch(function() { collectionsFetchFailed = true; return []; })
  );
  requests.push(
    isNaN(folderId)
      ? Promise.resolve([])
      : fetch('/api/folders').then(function(r) {
          if (!r.ok) { foldersFetchFailed = true; return []; }
          return r.json();
        }).catch(function() { foldersFetchFailed = true; return []; })
  );
  var results = await Promise.all(requests);

  if (!isNaN(collectionId)) {
    if (collectionsFetchFailed) {
      noteLegacyScopeError(
        'Could not load collections to resolve the ?collection_id=' +
        collectionId + ' deep link. Showing no misses to avoid ' +
        'bulk-rejecting the whole library.'
      );
    } else {
      var collection = (results[0] || []).find(function(c) { return c.id === collectionId; });
      visual = addCollectionScope(combined, collection, collectionId) || visual;
    }
  }
  if (!isNaN(folderId)) {
    if (foldersFetchFailed) {
      noteLegacyScopeError(
        'Could not load folders to resolve the ?folder_id=' + folderId +
        ' deep link. Showing no misses to avoid bulk-rejecting the whole library.'
      );
    } else {
      var folder = (results[1] || []).find(function(f) { return f.id === folderId; });
      if (folder) {
        combined.rules.push({
          field: 'folder', op: 'under', value: folder.path || folder.name || '',
        });
      } else {
        noteLegacyScopeError(
          'Folder #' + folderId + ' is missing or was removed. ' +
          'Showing no misses so bulk actions do not touch the whole library.'
        );
      }
    }
  }
  VireoFilter.loadExpression(combined, visual, { reason: 'legacyScopeLoaded' });
}

/** @param {unknown} value @returns {value is MissRule} */
function isMissRule(value) {
  if (!value || typeof value !== 'object') return false;
  if ('field' in value && typeof value.field !== 'string') return false;
  if ('op' in value && typeof value.op !== 'string') return false;
  if ('mode' in value && typeof value.mode !== 'string') return false;
  return !('rules' in value) || (Array.isArray(value.rules) && value.rules.every(isMissRule));
}
