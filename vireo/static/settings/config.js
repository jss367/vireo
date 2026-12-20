import { loadCatalogBackups } from './catalog-backups.js';
// Curated form loading and saving, secret-field tracking, and pipeline defaults.
// ES module.

import {
  commitSettingsChanges, flattenSettings, _markSettingsInitialLoad, _nextSaveGen, recordSettingsFailure,
  _saveStatusMark, _serializedSave, setSettingsBaseline, settingsChanges, settingsPayload,
} from './autosave.js';
import { collectExternalEditors, renderExternalEditors } from './external-editors.js';
import { loadPreviewCacheStatus } from './maintenance.js';
import { settingsErrorMessage } from './page.js';
import { collectFilterShortcuts, loadFilterShortcuts } from './quick-filters.js';
import { collectRemoteTargets, _genTargetId, renderRemoteTargets } from './remote-targets.js';
import {
  escapeHtml, invalidateEditorsCache, safeFetch, setNumberedNavigationMode, setTimeFormat, VireoPipelineConfig,
} from './shared.js';
import { state } from './state.js';
import { loadDarktableStatus } from './system-tools.js';

export async function loadConfig() {
  try {
    /** @type {SettingsConfig} */ var cfg = await safeFetch('/api/config', {}, { toast: false });
    const prior = state.failures.config ? {...flattenSettings(readConfigForm()), ..._readSecretFields()} : {};
    populateConfigForm(cfg);
    setSettingsBaseline('config', flattenSettings(readConfigForm()), prior);
  } catch (e) {
    console.warn('Could not load settings config:', e);
    setSettingsBaseline('config', null);
    _markSettingsInitialLoad('config');
    return false;
  }
  _markSettingsInitialLoad('config');
  return true;
}

/** @param {SettingsConfig} cfg */
function populateConfigForm(cfg) {
    loadDisplayConfig(cfg);
    var pct = Math.round((cfg.classification_threshold != null ? cfg.classification_threshold : 0.4) * 100);
    /** @type {HTMLInputElement} */ (document.getElementById('cfgThreshold')).value = String(pct);
    /** @type {HTMLElement} */ (document.getElementById('cfgThresholdVal')).textContent = String(pct + '%');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgGroupingWindow')).value = String(cfg.grouping_window_seconds != null ? cfg.grouping_window_seconds : 10);
    var simPct = Math.round((cfg.similarity_threshold != null ? cfg.similarity_threshold : 0.85) * 100);
    /** @type {HTMLInputElement} */ (document.getElementById('cfgSimilarity')).value = String(simPct);
    /** @type {HTMLElement} */ (document.getElementById('cfgSimilarityVal')).textContent = String(simPct + '%');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgHfToken')).value = String(cfg.hf_token || '');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgInatToken')).value = String(cfg.inat_token || '');
    if (cfg.inat_token) validateInatToken();
    /** @type {HTMLInputElement} */ (document.getElementById('cfgGoogleMapsApiKey')).value = String(cfg.google_maps_api_key || '');
    _rememberSavedSecrets(_readSecretFields());
    /** @type {HTMLInputElement} */ (document.getElementById('cfgGoogleMapsPreferEnglish')).checked = cfg.google_maps_prefer_english !== false;
    /** @type {HTMLSelectElement} */ (document.getElementById('cfgKeywordCase')).value = String(cfg.keyword_case || 'auto');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgMaxEditHistory')).value = String(cfg.max_edit_history != null ? cfg.max_edit_history : 1000);
    /** @type {HTMLInputElement} */ (document.getElementById('cfgBackupKeep')).value = String(cfg.catalog_backup_keep ?? 3);
    /** @type {HTMLInputElement} */ (document.getElementById('cfgUpgradeFolder')).value = cfg.catalog_backup_dir || '';
    // Load editor list. Synthesize from the legacy single string if the user
    // hasn't migrated yet — saving from the new UI completes the migration.
    // Defend against malformed entries (non-string path/name from hand-edited
    // config.json or any non-validating /api/config writer) so we don't crash
    // the settings page on load.
    var rawList = Array.isArray(cfg.external_editors) ? cfg.external_editors : [];
    state.editors = [];
    rawList.forEach(function(e) {
      if (!e || typeof e !== 'object') return;
      var path = typeof e.path === 'string' ? e.path : '';
      var name = typeof e.name === 'string' ? e.name : '';
      state.editors.push({ name: name, path: path });
    });
    if (state.editors.length === 0 && typeof cfg.external_editor === 'string'
        && cfg.external_editor.trim()) {
      state.editors = [{ name: 'Editor', path: cfg.external_editor.trim() }];
    }
    renderExternalEditors();
    // Remote (SSH) move targets. Coerce defensively against a hand-edited
    // config.json so a malformed entry can't crash the settings page.
    var rawTargets = Array.isArray(cfg.remote_targets) ? cfg.remote_targets : [];
    state.remoteTargets = [];
    rawTargets.forEach(function(t) {
      if (!t || typeof t !== 'object') return;
      // Adding a target field? Also update the row builder, addRemoteTarget,
      // and collectRemoteTargets — a miss HERE silently erases the field on
      // the next save after a page reload.
      state.remoteTargets.push({
        id: typeof t.id === 'string' && t.id ? t.id : _genTargetId(),
        name: typeof t.name === 'string' ? t.name : '',
        host: typeof t.host === 'string' ? t.host : '',
        user: typeof t.user === 'string' ? t.user : '',
        port: t.port == null ? 22 : t.port,
        ssh_key: typeof t.ssh_key === 'string' ? t.ssh_key : '',
        remote_path: typeof t.remote_path === 'string' ? t.remote_path : '',
        mount_path: typeof t.mount_path === 'string' ? t.mount_path : '',
        local_archive_root: typeof t.local_archive_root === 'string' ? t.local_archive_root : '',
        bwlimit_kbps: t.bwlimit_kbps == null ? 0 : t.bwlimit_kbps,
      });
    });
    renderRemoteTargets();
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableBin')).value = String(cfg.darktable_bin || '');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableStyle')).value = String(cfg.darktable_style || '');
    /** @type {HTMLSelectElement} */ (document.getElementById('cfgDarktableFormat')).value = String(cfg.darktable_output_format || 'jpg');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableOutputDir')).value = String(cfg.darktable_output_dir || '');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableAutoConvertDng')).checked = cfg.darktable_auto_convert_dng === true;
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDngConverterBin')).value = String(cfg.dng_converter_bin || '');
    loadDarktableStatus();
    // Load display settings
    /** @type {HTMLInputElement} */ (document.getElementById('cfgPhotosPerPage')).value = String(cfg.photos_per_page != null ? cfg.photos_per_page : 50);
    var bt = cfg.browse_thumb_default != null ? cfg.browse_thumb_default : 220;
    /** @type {HTMLInputElement} */ (document.getElementById('cfgBrowseThumbDefault')).value = String(bt);
    /** @type {HTMLElement} */ (document.getElementById('cfgBrowseThumbVal')).textContent = String(bt + 'px');
    /** @type {HTMLInputElement} */ (document.getElementById('cfgOpenInBrowser')).checked = cfg.open_in_browser === true;
    // Load browse card fields
    loadCardFieldCheckboxes(cfg.browse_card_fields || ["filename", "location_status", "rating", "flag", "sharpness"]);
    // Load the filter bar's quick-filter buttons
    loadFilterShortcuts(cfg.filter_shortcuts);
    // Load detection settings
    var dc = Math.round((cfg.detector_confidence != null ? cfg.detector_confidence : 0.20) * 100);
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDetectorConf')).value = String(dc);
    /** @type {HTMLElement} */ (document.getElementById('cfgDetectorConfVal')).textContent = String((dc / 100).toFixed(2));
    var dp = Math.round((cfg.detection_padding != null ? cfg.detection_padding : 0.20) * 100);
    /** @type {HTMLInputElement} */ (document.getElementById('cfgDetectionPadding')).value = String(dp);
    /** @type {HTMLElement} */ (document.getElementById('cfgDetectionPaddingVal')).textContent = String((dp / 100).toFixed(2));
    /** @type {HTMLInputElement} */ (document.getElementById('cfgTopK')).value = String(cfg.top_k_predictions != null ? cfg.top_k_predictions : 5);
    var rd = Math.round((cfg.redundancy_threshold != null ? cfg.redundancy_threshold : 0.88) * 100);
    /** @type {HTMLInputElement} */ (document.getElementById('cfgRedundancy')).value = String(rd);
    /** @type {HTMLElement} */ (document.getElementById('cfgRedundancyVal')).textContent = String((rd / 100).toFixed(2));
    /** @type {HTMLInputElement} */ (document.getElementById('cfgCullTimeWindow')).value = String(cfg.cull_time_window != null ? cfg.cull_time_window : 60);
    var cph = cfg.cull_phash_threshold != null ? cfg.cull_phash_threshold : 19;
    /** @type {HTMLInputElement} */ (document.getElementById('cfgCullPhash')).value = String(cph);
    /** @type {HTMLElement} */ (document.getElementById('cfgCullPhashVal')).textContent = String(cph);
    loadPipelineControls(cfg);
}

/** @param {SettingsConfig} cfg */
function loadPipelineControls(cfg) {
  var p = VireoPipelineConfig.pipelineFromConfig(cfg);
  var wf = VireoPipelineConfig.percent(p.w_focus, 'w_focus');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWFocus')).value = String(wf);
  /** @type {HTMLElement} */ (document.getElementById('cfgWFocusVal')).textContent = String(wf + '%');
  var we = VireoPipelineConfig.percent(p.w_exposure, 'w_exposure');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWExposure')).value = String(we);
  /** @type {HTMLElement} */ (document.getElementById('cfgWExposureVal')).textContent = String(we + '%');
  var wc = VireoPipelineConfig.percent(p.w_composition, 'w_composition');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWComposition')).value = String(wc);
  /** @type {HTMLElement} */ (document.getElementById('cfgWCompositionVal')).textContent = String(wc + '%');
  var wa = VireoPipelineConfig.percent(p.w_area, 'w_area');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWArea')).value = String(wa);
  /** @type {HTMLElement} */ (document.getElementById('cfgWAreaVal')).textContent = String(wa + '%');
  var wn = VireoPipelineConfig.percent(p.w_noise, 'w_noise');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWNoise')).value = String(wn);
  /** @type {HTMLElement} */ (document.getElementById('cfgWNoiseVal')).textContent = String(wn + '%');
  var rc = VireoPipelineConfig.percent(p.reject_crop_complete, 'reject_crop_complete');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgRejectCrop')).value = String(rc);
  /** @type {HTMLElement} */ (document.getElementById('cfgRejectCropVal')).textContent = String(rc + '%');
  var rf = VireoPipelineConfig.percent(p.reject_focus, 'reject_focus');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgRejectFocus')).value = String(rf);
  /** @type {HTMLElement} */ (document.getElementById('cfgRejectFocusVal')).textContent = String(rf + '%');
  var rcl = VireoPipelineConfig.percent(p.reject_clip_high, 'reject_clip_high');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgRejectClip')).value = String(rcl);
  /** @type {HTMLElement} */ (document.getElementById('cfgRejectClipVal')).textContent = String(rcl + '%');
  var rco = VireoPipelineConfig.percent(p.reject_composite, 'reject_composite');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgRejectComposite')).value = String(rco);
  /** @type {HTMLElement} */ (document.getElementById('cfgRejectCompositeVal')).textContent = String(rco + '%');

  // Miss detection tunables
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMissEnabled')).checked = p.miss_enabled !== false;
  var mdc = VireoPipelineConfig.percent(p.miss_det_confidence, 'miss_det_confidence');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMissDetConf')).value = String(mdc);
  /** @type {HTMLElement} */ (document.getElementById('cfgMissDetConfVal')).textContent = String(mdc + '%');
  var mbm = Math.round(VireoPipelineConfig.asNumber(p.miss_bbox_area_min, 'miss_bbox_area_min') * 1000);
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMissBboxMin')).value = String(mbm);
  /** @type {HTMLElement} */ (document.getElementById('cfgMissBboxMinVal')).textContent = String((mbm / 1000).toFixed(3));
  var mor = VireoPipelineConfig.percent(p.miss_oof_ratio, 'miss_oof_ratio');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMissOofRatio')).value = String(mor);
  /** @type {HTMLElement} */ (document.getElementById('cfgMissOofRatioVal')).textContent = String((mor / 100).toFixed(2));

  // Eye-focus detection tunables
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEyeDetectEnabled')).checked =
    p.eye_detect_enabled === true;  // default false
  var ecg = VireoPipelineConfig.percent(p.eye_classifier_conf_gate, 'eye_classifier_conf_gate');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEyeClassifierConfGate')).value = String(ecg);
  /** @type {HTMLElement} */ (document.getElementById('cfgEyeClassifierConfGateVal')).textContent = String(ecg + '%');
  var edg = VireoPipelineConfig.asNumber(p.eye_detection_conf_gate, 'eye_detection_conf_gate');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEyeDetectionConfGate')).value = String(edg);
  /** @type {HTMLElement} */ (document.getElementById('cfgEyeDetectionConfGateVal')).textContent = String(edg);
  var ewk = VireoPipelineConfig.percent(p.eye_window_k, 'eye_window_k');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEyeWindowK')).value = String(ewk);
  /** @type {HTMLElement} */ (document.getElementById('cfgEyeWindowKVal')).textContent = String((ewk / 100).toFixed(2));
  var rejectEye = VireoPipelineConfig.percent(p.reject_eye_focus, 'reject_eye_focus');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgRejectEyeFocus')).value = String(rejectEye);
  /** @type {HTMLElement} */ (document.getElementById('cfgRejectEyeFocusVal')).textContent = String(rejectEye + '%');
  var btg = VireoPipelineConfig.asNumber(p.burst_time_gap, 'burst_time_gap');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgBurstTimeGap')).value = String(btg);
  /** @type {HTMLElement} */ (document.getElementById('cfgBurstTimeGapVal')).textContent = String(btg + 's');
  var bemb = VireoPipelineConfig.embeddingThresholdToDistancePercent(
    p.burst_embedding_threshold
  );
  /** @type {HTMLInputElement} */ (document.getElementById('cfgBurstEmb')).value = String(bemb);
  /** @type {HTMLElement} */ (document.getElementById('cfgBurstEmbVal')).textContent = String(bemb + '%');
  var bl = VireoPipelineConfig.percent(p.burst_lambda, 'burst_lambda');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgBurstLambda')).value = String(bl);
  /** @type {HTMLElement} */ (document.getElementById('cfgBurstLambdaVal')).textContent = String(bl + '%');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgBurstMaxKeep')).value = String(VireoPipelineConfig.asNumber(p.burst_max_keep, 'burst_max_keep'));
  var el = VireoPipelineConfig.percent(p.encounter_lambda, 'encounter_lambda');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEncLambda')).value = String(el);
  /** @type {HTMLElement} */ (document.getElementById('cfgEncLambdaVal')).textContent = String(el + '%');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEncMaxKeep')).value = String(VireoPipelineConfig.asNumber(p.encounter_max_keep, 'encounter_max_keep'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWTime')).value = String(VireoPipelineConfig.percent(p.w_time, 'w_time'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWSubj')).value = String(VireoPipelineConfig.percent(p.w_subj, 'w_subj'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWGlobal')).value = String(VireoPipelineConfig.percent(p.w_global, 'w_global'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWSpecies')).value = String(VireoPipelineConfig.percent(p.w_species, 'w_species'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWMeta')).value = String(VireoPipelineConfig.percent(p.w_meta, 'w_meta'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgHardCutTime')).value = String(VireoPipelineConfig.asNumber(p.hard_cut_time, 'hard_cut_time'));
  var hcs = VireoPipelineConfig.percent(p.hard_cut_score, 'hard_cut_score');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgHardCutScore')).value = String(hcs);
  /** @type {HTMLElement} */ (document.getElementById('cfgHardCutScoreVal')).textContent = String(hcs + '%');
  var scs = VireoPipelineConfig.percent(p.soft_cut_score, 'soft_cut_score');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgSoftCutScore')).value = String(scs);
  /** @type {HTMLElement} */ (document.getElementById('cfgSoftCutScoreVal')).textContent = String(scs + '%');
  var ms = VireoPipelineConfig.percent(p.merge_score, 'merge_score');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMergeScore')).value = String(ms);
  /** @type {HTMLElement} */ (document.getElementById('cfgMergeScoreVal')).textContent = String(ms + '%');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMergeMaxGap')).value = String(VireoPipelineConfig.asNumber(p.merge_max_gap, 'merge_max_gap'));
}

var CARD_FIELD_OPTIONS = [
  { id: 'filename', label: 'Filename', desc: 'Photo filename' },
  { id: 'location_status', label: 'Coordinate source', desc: 'EXIF GPS, assigned map location, or no coordinates' },
  { id: 'rating', label: 'Rating', desc: 'Star rating' },
  { id: 'flag', label: 'Flag', desc: 'Flagged / rejected indicator' },
  { id: 'color_label', label: 'Color label dot', desc: 'Color-label dot with its description on hover (the card is tinted regardless)' },
  { id: 'sharpness', label: 'Sharpness', desc: 'Sharpness score' },
  { id: 'species', label: 'Species', desc: 'Species identification badges' },
  { id: 'dimensions', label: 'Dimensions', desc: 'Image width \u00d7 height' },
  { id: 'file_size', label: 'File size', desc: 'e.g. "4.2 MB"' },
  { id: 'capture_date', label: 'Capture date & time', desc: 'Date and time photo was taken (to the minute)' },
  { id: 'extension', label: 'Extension', desc: 'File type (JPG, RAW, etc.)' },
  { id: 'quality_score', label: 'Quality score', desc: 'Pipeline quality score' },
  { id: 'prediction_confidence', label: 'Relative species score', desc: 'Highest score among current, unrejected species predictions' },
];

// A change to one of these checkboxes saves through the container's delegated
// listener (events.js).
/** @param {string[]} activeFields */ function loadCardFieldCheckboxes(activeFields) {
  var container = /** @type {HTMLElement} */ (document.getElementById('cfgCardFieldsContainer'));
  container.innerHTML = '';
  CARD_FIELD_OPTIONS.forEach(function(opt) {
    var checked = activeFields.indexOf(opt.id) !== -1 ? ' checked' : '';
    container.innerHTML += '<label style="display:flex;align-items:center;gap:6px;font-size:13px;color:var(--text-primary);cursor:pointer;">' +
      '<input type="checkbox" id="cfgCardField_' + opt.id + '" value="' + opt.id + '"' + checked +
      ' style="accent-color:var(--accent);">' +
      '<span>' + opt.label + '</span>' +
      '<span style="color:var(--text-dim);font-size:11px;">' + opt.desc + '</span>' +
    '</label>';
  });
}

function getSelectedCardFields() {
  /** @type {string[]} */ var fields = [];
  CARD_FIELD_OPTIONS.forEach(function(opt) {
    var cb = /** @type {HTMLInputElement} */ (document.getElementById('cfgCardField_' + opt.id));
    if (cb && cb.checked) fields.push(opt.id);
  });
  return fields;
}

/** @param {number=} gen */ export function _saveConfigNow(gen) {
    // Direct callers (NAS wizard, etc.) don't hand us a generation, so mint
    // one here. Threading a fresh gen through inflight/ok/error keeps the
    // autosave pill honest when this call overlaps a debounced write.
    if (!state.baseline.config) return Promise.reject(new Error('Reload global settings before saving.'));
    if (gen === undefined) gen = _nextSaveGen();
    // Settings import is replacing the whole config; a direct flush would
    // post the pre-import form over it. Refuse so the caller reports a
    // failed save instead of the import being silently overwritten.
    if (state.autosaveSuspended) {
      return Promise.reject(new Error('Settings import in progress; try again in a moment.'));
    }
    return _serializedSave('config', function() { return _postConfigSnapshot(gen); });
}

// Track credentials separately so edits in another session survive unrelated saves.
/** @type {Record<string,string>} */ var _SECRET_FIELDS = {
  hf_token: 'cfgHfToken',
  inat_token: 'cfgInatToken',
  google_maps_api_key: 'cfgGoogleMapsApiKey',
};
/** @type {Record<string,string>} */ var _savedSecrets = {};

export function _readSecretFields() {
  /** @type {Record<string,string>} */ var values = {};
  Object.keys(_SECRET_FIELDS).forEach(function(key) {
    values[key] = /** @type {HTMLInputElement} */ (document.getElementById(_SECRET_FIELDS[key] || '')).value.trim();
  });
  return values;
}

function _editedSecrets() {
  var current = _readSecretFields();
  /** @type {Record<string,string>} */ var edited = {};
  Object.keys(current).forEach(function(key) {
    if (state.failures.config?.includes(key) || current[key] !== _savedSecrets[key]) edited[key] = current[key] || '';
  });
  return edited;
}

/** @param {Record<string,string>} values */ function _rememberSavedSecrets(values) {
  Object.keys(values).forEach(function(key) { _savedSecrets[key] = values[key] || ''; });
}

function readConfigForm() {
    var threshold = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgThreshold')).value, 10) / 100;
    var grouping = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgGroupingWindow')).value, 10);
    if (isNaN(grouping)) grouping = 10;
    var similarity = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgSimilarity')).value, 10) / 100;

    var keywordCase = /** @type {HTMLSelectElement} */ (document.getElementById('cfgKeywordCase')).value;
    var display = readDisplayConfig();
    var maxEditHistory = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgMaxEditHistory')).value, 10);
    if (isNaN(maxEditHistory)) maxEditHistory = 1000;
    return {
      classification_threshold: threshold,
      grouping_window_seconds: grouping,
      similarity_threshold: similarity,
      keyword_case: keywordCase,
      ...display,
      max_edit_history: maxEditHistory,
      catalog_backup_keep: /** @type {HTMLInputElement} */ (document.getElementById('cfgBackupKeep')).valueAsNumber,
      catalog_backup_dir: /** @type {HTMLInputElement} */ (document.getElementById('cfgUpgradeFolder')).value.trim(),
      google_maps_prefer_english: /** @type {HTMLInputElement} */ (document.getElementById('cfgGoogleMapsPreferEnglish')).checked,
      external_editors: collectExternalEditors(),
      remote_targets: collectRemoteTargets(),
      darktable_bin: /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableBin')).value.trim(),
      darktable_style: /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableStyle')).value.trim(),
      darktable_output_format: /** @type {HTMLSelectElement} */ (document.getElementById('cfgDarktableFormat')).value,
      darktable_output_dir: /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableOutputDir')).value.trim(),
      darktable_auto_convert_dng: /** @type {HTMLInputElement} */ (document.getElementById('cfgDarktableAutoConvertDng')).checked,
      dng_converter_bin: /** @type {HTMLInputElement} */ (document.getElementById('cfgDngConverterBin')).value.trim(),
      photos_per_page: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgPhotosPerPage')).value, 10) || 50,
      browse_thumb_default: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgBrowseThumbDefault')).value, 10) || 220,
      open_in_browser: /** @type {HTMLInputElement} */ (document.getElementById('cfgOpenInBrowser')).checked,
      browse_card_fields: getSelectedCardFields(),
      filter_shortcuts: collectFilterShortcuts(),
      detector_confidence: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgDetectorConf')).value, 10) / 100,
      detection_padding: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgDetectionPadding')).value, 10) / 100,
      top_k_predictions: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgTopK')).value, 10) || 5,
      redundancy_threshold: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgRedundancy')).value, 10) / 100,
      cull_time_window: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgCullTimeWindow')).value, 10) || 60,
      cull_phash_threshold: Number(/** @type {HTMLInputElement} */ (document.getElementById('cfgCullPhash')).value),
      pipeline: readPipelineControls(),
    };
}

function readPipelineControls() {
  return {
    w_focus: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWFocus')).value, 10) / 100,
    w_exposure: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWExposure')).value, 10) / 100,
    w_composition: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWComposition')).value, 10) / 100,
    w_area: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWArea')).value, 10) / 100,
    w_noise: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWNoise')).value, 10) / 100,
    reject_crop_complete: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgRejectCrop')).value, 10) / 100,
    reject_focus: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgRejectFocus')).value, 10) / 100,
    reject_clip_high: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgRejectClip')).value, 10) / 100,
    reject_composite: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgRejectComposite')).value, 10) / 100,
    miss_enabled: /** @type {HTMLInputElement} */ (document.getElementById('cfgMissEnabled')).checked,
    // Keep paired thresholds consistent: the UI exposes one slider
    // per pair, but classify_miss reads the sibling value (burst
    // vs singleton) independently. If we only save one side, the
    // other falls back to defaults, which can break the paired
    // relationship when the user picks a value below the paired
    // default. Derive the paired value from the same slider using
    // the default ratio. Burst context and singleton context
    // move in opposite numeric directions because they describe
    // different kinds of evidence:
    //   - det_conf: siblings confirm a subject, so a burst is
    //     forgiving of low confidence (lower threshold). Default
    //     det_conf=0.20 / det_conf_burst=0.12 -> burst = 0.60 * singleton.
    //   - bbox_min: siblings showing a larger subject make a tiny
    //     bbox look like lost framing, so a burst flags more
    //     aggressively (higher threshold). Default bbox_min=0.005 /
    //     bbox_min_singleton=0.002 → singleton = 0.40 * burst.
    ...(function() {
      var det = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgMissDetConf')).value, 10) / 100;
      var bbox = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgMissBboxMin')).value, 10) / 1000;
      return {
        miss_det_confidence: det,
        miss_det_confidence_burst: +(det * 0.60).toFixed(4),
        miss_bbox_area_min: bbox,
        miss_bbox_area_min_singleton: +(bbox * 0.40).toFixed(5),
      };
    })(),
    miss_oof_ratio: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgMissOofRatio')).value, 10) / 100,
    eye_detect_enabled: /** @type {HTMLInputElement} */ (document.getElementById('cfgEyeDetectEnabled')).checked,
    eye_classifier_conf_gate: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgEyeClassifierConfGate')).value, 10) / 100,
    eye_detection_conf_gate: parseFloat(/** @type {HTMLInputElement} */ (document.getElementById('cfgEyeDetectionConfGate')).value),
    eye_window_k: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgEyeWindowK')).value, 10) / 100,
    reject_eye_focus: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgRejectEyeFocus')).value, 10) / 100,
    burst_time_gap: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgBurstTimeGap')).value, 10) || 3,
    burst_embedding_threshold: VireoPipelineConfig.embeddingDistancePercentToThreshold(
      parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgBurstEmb')).value, 10)
    ),
    burst_lambda: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgBurstLambda')).value, 10) / 100,
    burst_max_keep: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgBurstMaxKeep')).value, 10) || 3,
    encounter_lambda: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgEncLambda')).value, 10) / 100,
    encounter_max_keep: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgEncMaxKeep')).value, 10) || 5,
    w_time: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWTime')).value, 10) / 100,
    w_subj: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWSubj')).value, 10) / 100,
    w_global: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWGlobal')).value, 10) / 100,
    w_species: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWSpecies')).value, 10) / 100,
    w_meta: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgWMeta')).value, 10) / 100,
    hard_cut_time: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgHardCutTime')).value, 10) || 180,
    hard_cut_score: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgHardCutScore')).value, 10) / 100,
    soft_cut_score: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgSoftCutScore')).value, 10) / 100,
    merge_score: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgMergeScore')).value, 10) / 100,
    merge_max_gap: parseInt(/** @type {HTMLInputElement} */ (document.getElementById('cfgMergeMaxGap')).value, 10) || 60,
  };
}

/** @param {number} gen */
async function _postConfigSnapshot(gen) {
    if (!state.baseline.config) throw new Error('Reload global settings before saving.');
    const form = readConfigForm();
    const changed = settingsChanges('config', flattenSettings(form));
    const secrets = _editedSecrets();
    Object.assign(changed, secrets);
    const payload = settingsPayload(changed);
    // Without this clear the legacy editor would reappear after deleting the last editor.
    if ('external_editors' in changed) payload.external_editor = '';
    _saveStatusMark('config', 'inflight', gen);
    try {
      if (Object.keys(payload).length) {
        await safeFetch('/api/config', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
      }
    } catch (e) {
      recordSettingsFailure('config', changed);
      _saveStatusMark('config', 'error', gen);
      throw e;
    }
    _rememberSavedSecrets(secrets);
    commitSettingsChanges('config', changed);
    if ('catalog_backup_keep' in changed) loadCatalogBackups();
    applyDisplayConfig(form);
    _saveStatusMark('config', 'ok', gen);
    loadPreviewCacheStatus();
    // Drop the cached editor list so the next "Open in Editor" action
    // sees changes to the editors list without a page reload.
    invalidateEditorsCache();
}

/** @param {SettingsConfig} cfg */
function loadDisplayConfig(cfg) {
  var navigation = /** @type {HTMLSelectElement} */ (document.getElementById('cfgNumberedNavigationMode'));
  var clock = /** @type {HTMLSelectElement} */ (document.getElementById('cfgTimeFormat'));
  navigation.value = cfg.numbered_navigation_mode === 'fixed_pages' ? 'fixed_pages' : 'tab_order';
  clock.value = cfg.time_format === '12h' || cfg.time_format === '24h' ? cfg.time_format : 'system';
  applyDisplayConfig(readDisplayConfig());
}

function readDisplayConfig() {
  return {
    numbered_navigation_mode: /** @type {HTMLSelectElement} */ (document.getElementById('cfgNumberedNavigationMode')).value,
    time_format: /** @type {HTMLSelectElement} */ (document.getElementById('cfgTimeFormat')).value,
  };
}

/** @param {{numbered_navigation_mode: string; time_format: string}} display */
function applyDisplayConfig(display) {
  setNumberedNavigationMode(display.numbered_navigation_mode);
  setTimeFormat(display.time_format);
}

export function saveConfig() {
  if (!state.baseline.config) return;
  // Debounced fire-and-forget for the settings-page controls. The
  // outcome is reported through the autosave pill (_saveStatusMark) and the
  // network layer toasts on failure; the next change re-tries. Callers that
  // need to KNOW the write landed (e.g. the NAS wizard, before it tears down
  // its modal) must call _saveConfigNow() directly and await it.
  if (state.autosaveSuspended) {
    // Settings import is replacing the config. Remember that an edit was
    // made so it can be saved if the import does not go through.
    state.editedWhileSuspended = true;
    return;
  }
  clearTimeout(state.saveTimer ?? undefined);
  var gen = _nextSaveGen();
  _saveStatusMark('config', 'pending', gen);
  state.saveTimer = setTimeout(function() {
    _saveConfigNow(gen).catch(function() {});
  }, 500);
}

export function resetPipelineDefaults() {
  var p = VireoPipelineConfig.defaultPipeline();
  /** @param {string} id @param {string} key */ function setPercent(id, key) {
    setValue(id, VireoPipelineConfig.percent(p[key], key), '%');
  }
  /** @param {string} id @param {number} val @param {string} suffix */ function setValue(id, val, suffix) {
    /** @type {HTMLInputElement} */ (document.getElementById(id)).value = String(val);
    var span = /** @type {HTMLElement} */ (document.getElementById(id + 'Val'));
    if (span) span.textContent = String(val + suffix);
  }
  setPercent('cfgWFocus', 'w_focus');
  setPercent('cfgWExposure', 'w_exposure');
  setPercent('cfgWComposition', 'w_composition');
  setPercent('cfgWArea', 'w_area');
  setPercent('cfgWNoise', 'w_noise');
  setPercent('cfgRejectCrop', 'reject_crop_complete');
  setPercent('cfgRejectFocus', 'reject_focus');
  setPercent('cfgRejectClip', 'reject_clip_high');
  setPercent('cfgRejectComposite', 'reject_composite');
  setPercent('cfgEyeClassifierConfGate', 'eye_classifier_conf_gate');
  setValue('cfgEyeDetectionConfGate', Number(p.eye_detection_conf_gate), '');
  setPercent('cfgRejectEyeFocus', 'reject_eye_focus');
  setValue('cfgBurstTimeGap', Number(p.burst_time_gap), 's');
  setValue(
    'cfgBurstEmb',
    VireoPipelineConfig.embeddingThresholdToDistancePercent(
      p.burst_embedding_threshold
    ),
    '%'
  );
  setPercent('cfgBurstLambda', 'burst_lambda');
  setPercent('cfgEncLambda', 'encounter_lambda');
  setPercent('cfgHardCutScore', 'hard_cut_score');
  setPercent('cfgSoftCutScore', 'soft_cut_score');
  setPercent('cfgMergeScore', 'merge_score');
  var eyeWindow = VireoPipelineConfig.percent(p.eye_window_k, 'eye_window_k');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEyeWindowK')).value = String(eyeWindow);
  /** @type {HTMLElement} */ (document.getElementById('cfgEyeWindowKVal')).textContent =
    String((eyeWindow / 100).toFixed(2));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEyeDetectEnabled')).checked = p.eye_detect_enabled === true;
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMissEnabled')).checked = p.miss_enabled !== false;
  setPercent('cfgMissDetConf', 'miss_det_confidence');
  var bboxMin = Math.round(
    VireoPipelineConfig.asNumber(p.miss_bbox_area_min, 'miss_bbox_area_min') * 1000
  );
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMissBboxMin')).value = String(bboxMin);
  /** @type {HTMLElement} */ (document.getElementById('cfgMissBboxMinVal')).textContent =
    String((bboxMin / 1000).toFixed(3));
  var missOofRatio = VireoPipelineConfig.percent(p.miss_oof_ratio, 'miss_oof_ratio');
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMissOofRatio')).value = String(missOofRatio);
  /** @type {HTMLElement} */ (document.getElementById('cfgMissOofRatioVal')).textContent =
    String((missOofRatio / 100).toFixed(2));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgBurstMaxKeep')).value = String(p.burst_max_keep);
  /** @type {HTMLInputElement} */ (document.getElementById('cfgEncMaxKeep')).value = String(p.encounter_max_keep);
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWTime')).value =
    String(VireoPipelineConfig.percent(p.w_time, 'w_time'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWSubj')).value =
    String(VireoPipelineConfig.percent(p.w_subj, 'w_subj'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWGlobal')).value =
    String(VireoPipelineConfig.percent(p.w_global, 'w_global'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWSpecies')).value =
    String(VireoPipelineConfig.percent(p.w_species, 'w_species'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgWMeta')).value =
    String(VireoPipelineConfig.percent(p.w_meta, 'w_meta'));
  /** @type {HTMLInputElement} */ (document.getElementById('cfgHardCutTime')).value = String(p.hard_cut_time);
  /** @type {HTMLInputElement} */ (document.getElementById('cfgMergeMaxGap')).value = String(p.merge_max_gap);
  saveConfig();
}

export function toggleInatTokenVisibility() {
  var inp = /** @type {HTMLInputElement} */ (document.getElementById('cfgInatToken'));
  inp.type = inp.type === 'password' ? 'text' : 'password';
}

export function toggleGoogleMapsKeyVisibility() {
  var inp = /** @type {HTMLInputElement} */ (document.getElementById('cfgGoogleMapsApiKey'));
  inp.type = inp.type === 'password' ? 'text' : 'password';
}

export async function validateInatToken() {
  var token = /** @type {HTMLInputElement} */ (document.getElementById('cfgInatToken')).value.trim();
  var status = /** @type {HTMLElement} */ (document.getElementById('inatTokenStatus'));
  if (!token) { status.innerHTML = ''; return; }
  status.innerHTML = '<span style="color:var(--text-dim);">Validating...</span>';
  try {
    var data = await safeFetch('/api/inat/validate-token', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({token: token}),
    }, { toast: false });
    if (data.error) {
      status.innerHTML = '<span style="color:var(--danger);">&#10007; Invalid or expired token</span>';
    } else {
      status.innerHTML = '<span style="color:var(--accent);">&#10003; Logged in as <strong>' + escapeHtml(data.login) + '</strong></span>';
    }
  } catch(e) {
    status.innerHTML = '<span style="color:var(--danger);">&#10007; ' + escapeHtml(settingsErrorMessage(e)) + '</span>';
  }
}
