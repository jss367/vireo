// The remembered crop ratio, its revisions, and cross-tab sync via localStorage.
// ES module.

import { updateAspectButtons } from './crop.js';
import { safeFetch, showToast, VireoViewPreferences } from './shared.js';
import { state } from './state.js';

// `preference` is the ratio new photos open with; `save` settles when every
// write issued so far has. Fields, because other modules replace the preference.
/** @type {{preference:EditorCropRatio;save:Promise<unknown>}} */ export var rememberedCropRatio = {
  preference: {enabled: false, aspect: null},
  save: Promise.resolve(),
};

export var COMMITTED_CROP_RATIO_KEY = 'vireo_committed_crop_ratio';
var MAX_CROP_RATIO_REVISION = Number.MAX_SAFE_INTEGER;

/** @param {unknown} value @returns {value is EditorPendingCropRatio} */ function isValidCropRatioPreference(value) {
  return !!value && typeof value === 'object' && 'enabled' in value && typeof value.enabled === 'boolean' &&
    'revision' in value && typeof value.revision === 'number' && Number.isSafeInteger(value.revision) && value.revision > 0 &&
    'aspect' in value && (value.aspect === null || (typeof value.aspect === 'number' && Number.isFinite(value.aspect) && value.aspect > 0));
}

/** @param {number|undefined} revision */ function cropRatioRevisionAtCeiling(revision) {
  // The server accepts a lower rollover write once the stored counter reaches
  // the safe-integer ceiling; the client's monotonic guards must match, or a
  // stale cached snapshot outranks the freshly saved rollover value and
  // reverts the preference on the next navigation.
  return Number(revision) >= MAX_CROP_RATIO_REVISION;
}

function pendingCropRatioRecords() {
  /** @type {{key:string;preference:EditorPendingCropRatio}[]} */ var records = [];
  try {
    Object.keys(localStorage).filter(function(key) {
      return key.indexOf('vireo_pending_crop_ratio:') === 0;
    }).forEach(function(key) {
      try {
        var pending = JSON.parse(VireoViewPreferences.read(key) || 'null');
        if (isValidCropRatioPreference(pending)) {
          records.push({key: key, preference: pending});
        }
      } catch (_) { /* A record that cannot be read holds no choice. */ }
    });
  } catch (_) { /* Storage can be disabled; there are then no records. */ }
  return records;
}

function readCommittedCropRatioPreference() {
  try {
    var raw = VireoViewPreferences.read(COMMITTED_CROP_RATIO_KEY);
    if (!raw) return null;
    var committed = JSON.parse(raw);
    return isValidCropRatioPreference(committed) ? committed : null;
  } catch (_) { return null; }
}

/** @param {EditorCropRatio} preference */ export function writeCommittedCropRatioPreference(preference) {
  if (!isValidCropRatioPreference(preference)) return;
  var existing = readCommittedCropRatioPreference();
  // Once the cached revision reaches the ceiling, any subsequent write is a
  // rollover the server has already accepted; the previous snapshot is stale
  // regardless of its numeric revision, so replace it.
  if (existing && existing.revision >= (preference.revision || 0) &&
      !cropRatioRevisionAtCeiling(existing.revision)) return;
  try {
    VireoViewPreferences.write(COMMITTED_CROP_RATIO_KEY, JSON.stringify({
      enabled: !!preference.enabled,
      aspect: preference.aspect === null ? null : Number(preference.aspect),
      revision: preference.revision,
    }));
  } catch (_) { /* Storage can be disabled; the choice still applies to this page. */ }
}

export function adoptCommittedCropRatioPreference() {
  // Another tab may have persisted a newer preference after this tab's last
  // PUT resolved; that write leaves no callback in this tab, so line-of-sight
  // navigation would otherwise keep applying the stale in-memory value.
  var committed = readCommittedCropRatioPreference();
  if (!committed) return false;
  var current = rememberedCropRatio.preference.revision || 0;
  // The server accepts a lower rollover revision once the counter hits the
  // ceiling. When the in-memory revision is at the ceiling, treat any valid
  // committed snapshot as authoritative so a sibling tab's rollover writes
  // — or a settings-import restoration — are not ignored as older.
  var accept = committed.revision > current || cropRatioRevisionAtCeiling(current);
  if (!accept) return false;
  rememberedCropRatio.preference = committed;
  updateAspectButtons();
  return true;
}

export function pendingCropRatioPreference() {
  return pendingCropRatioRecords().reduce(function(latest, record) {
    return !latest || record.preference.revision > latest.revision ? record.preference : latest;
  }, /** @type {EditorPendingCropRatio|null} */ (null));
}

/** @param {number} revision */ export function acknowledgeCropRatioPreference(revision) {
  // Each write owns an immutable key. Another tab can add a newer record
  // between this read and removal without having its pending value erased.
  pendingCropRatioRecords().forEach(function(record) {
    if (record.preference.revision <= revision) {
      try { localStorage.removeItem(record.key); } catch (_) { /* Storage can be disabled; there is then no record. */ }
    }
  });
}

/** @param {EditorCropRatio} preference */ export function saveCropRatioPreference(preference) {
  // Issue every write before teardown can discard JavaScript callbacks.
  // The server compares revisions so a slow older request cannot win.
  /** @type {Promise<EditorPendingCropRatio>} */ var response = safeFetch('/api/editor/crop-ratio', {
    method: 'PUT',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(preference),
    keepalive: true,
  }, {toast: false}); var request = response.then(function(saved) {
    // Another tab may have won with a newer (or tied) revision. Adopt the
    // persisted preference for future photos without recropping this one.
    if (saved.revision >= (rememberedCropRatio.preference.revision || 0)) {
      rememberedCropRatio.preference = saved;
      updateAspectButtons();
    }
    // Publish the accepted revision so other editor tabs adopt it via the
    // storage event instead of relying on their own PUT responses.
    writeCommittedCropRatioPreference(saved);
    acknowledgeCropRatioPreference(saved.revision);
  }).catch(function() {
    showToast('Could not remember the crop ratio. Please try again.', 'error');
  });
  rememberedCropRatio.save = Promise.all([rememberedCropRatio.save, request]);
}

/** @param {number|undefined} previous */ export function nextCropRatioRevision(previous) {
  // A previous revision at Number.MAX_SAFE_INTEGER has no safe successor.
  // Fall back to Date.now() so future writes stay within safe-integer
  // range; the server accepts this rollover instead of rejecting it as
  // stale.
  var current = Number(previous) || 0;
  // Sibling tabs starting from the same server revision in this Date.now()
  // tick would otherwise compute the same next revision. Their pending
  // records live in shared localStorage; take the max so this write
  // outranks whatever they queued instead of colliding on equal revisions.
  pendingCropRatioRecords().forEach(function(record) {
    if (record.preference.revision > current) current = record.preference.revision;
  });
  var candidate = current + 1;
  if (!Number.isSafeInteger(candidate)) candidate = Date.now();
  var next = Math.max(Date.now(), candidate);
  return Number.isSafeInteger(next) ? next : candidate;
}

/** @param {boolean=} force */ export function rememberCropRatio(force) {
  if (!rememberedCropRatio.preference.enabled && !force) return;
  rememberedCropRatio.preference.aspect = rememberedCropRatio.preference.enabled ? state.cropAspect : null;
  rememberedCropRatio.preference.revision = nextCropRatioRevision(rememberedCropRatio.preference.revision);
  // A reloaded page can issue its GET before this PUT reaches the server.
  // Keep the pending value synchronously until its revision is acknowledged.
  var writeId = window.crypto && typeof crypto.randomUUID === 'function'
    ? crypto.randomUUID() : Date.now() + ':' + Math.random().toString(36).slice(2);
  VireoViewPreferences.write('vireo_pending_crop_ratio:' + writeId,
    JSON.stringify(rememberedCropRatio.preference));
  saveCropRatioPreference(rememberedCropRatio.preference);
}

/** @param {boolean} enabled */ export function setRememberCropRatio(enabled) {
  rememberedCropRatio.preference.enabled = enabled;
  rememberCropRatio(true);
}
