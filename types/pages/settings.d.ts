/// <reference path="../time.d.ts" />
// Settings page values, schema controls, the state its modules share, and the shared globals its shared.js reads.
type SettingsValue = null | boolean | number | string | SettingsValue[] | {[key:string]:SettingsValue};
interface SettingsSpec {type:string;scope?:string;label:string;desc?:string;category?:string;enum?:string[];enum_labels?:Record<string,string>;nullable?:boolean;null_label?:string;step?:number;min?:number;max?:number;items_enum?:string[]}
interface SettingsValues {workspace_id?:number|null;workspace:Record<string,SettingsValue>;global:Record<string,SettingsValue>;default:Record<string,SettingsValue>}
interface SettingsRule {field?:string;op?:string;value?:SettingsValue;mode?:string;rules?:SettingsRule[]}
interface SettingsShortcut {id:string;label:string;group:string;rules:SettingsRule}
interface SettingsFieldSpec {key:string;label?:string;type:string;ops:string[];values?:(string|number)[];labels?:Record<string,string>;category?:string;enum?:string[];pages?:string[];min?:number;max?:number;step?:number}
interface SettingsEditor {name:string;path:string}
interface SettingsRemoteTarget {id:string;name:string;host:string;user:string;port:number|string;ssh_key:string;remote_path:string;mount_path:string;local_archive_root:string;bwlimit_kbps:number|string}
interface SettingsModel {id:string;name:string;description?:string;role?:string;status?:string;state?:string;disk_bytes?:number|null;size_estimate?:string;downloaded?:boolean;missing_optional_files?:string[];label_descriptions_error?:string;architecture?:string;model_str?:string;parameters?:string;size_mb?:number;verify_skipped_reason?:string;weights_path?:string;source?:string}
interface SettingsMount {mount_point:string;host:string;user?:string;display_name?:string;remote_path?:string;fstype?:string;share?:string}
interface SettingsNasWizard {step:string;mounts:SettingsMount[];mount:SettingsMount|null;host:string;user:string;port:number;keyAuthOk:boolean;pubKeyLine:string;remotePath:string;archiveRoot:string;browsePath:string;remoteBrowsePath:string;keyPath?:string;sshKey?:string;sshInfo?:unknown;name?:string}
interface SettingsJobProgress {job_eta?: {seconds:number} | null;phase?:string;percent?:number;current?:number;total?:number;current_file?:string;message?:string}
interface SettingsJobComplete {status:string;result?:SettingsJobResult;failure?:{message?:string};errors?:string[]}
interface SettingsQuotaError {requested_working_copy_quota_mb?:number;current_working_copy_usage_bytes?:number}
// A stored-value snapshot of one curated form, keyed by setting.
type SettingsSnapshot = Record<string,unknown>;
// The state the page's modules share (vireo/static/settings/state.js).
interface SettingsState {
  saveStatus: {pending: Record<string,number>; inflight: Record<string,Record<number,boolean>>; lastResult: Record<string,{gen: number; phase: string}>; lastSavedAt: Date | null};
  saveTimer: ReturnType<typeof setTimeout> | null;
  autosaveSuspended: boolean;
  editedWhileSuspended: boolean;
  baseline: Record<string,SettingsSnapshot | null>;
  failures: Record<string,string[]>;
  workspaceName: string;
  editors: SettingsEditor[];
  remoteTargets: SettingsRemoteTarget[];
  allSettings: {schema: Record<string,SettingsSpec> | null; categories: string[] | null; values: SettingsValues | null; curatedRevision: number};
}
// What a job stream reports to the page (the navbar's safeEventSource).
interface SettingsStreamCallbacks {onProgress?(progress: SettingsJobProgress): void; onComplete?(result: SettingsJobComplete): void; onError?(): void;}
// The filter bar's rule helpers (vireo-filter.js).
interface SettingsFilterBar {describeRule(rule: SettingsRule, fields: Record<string,SettingsFieldSpec>): string; opLabels(): Record<string,string>;}
// The shared folder browser (vireo-folder-browser.js).
interface SettingsFolderBrowserOptions {overlayId: string; modes: Record<string,{title: string | (() => string); startPath: () => string; onSelect: (path: string) => void}>;}
declare class VireoFolderBrowser {constructor(options: SettingsFolderBrowserOptions); sequence: number; open(mode: string, options?: {skipInitialBrowse: boolean}): void;}
// The pipeline defaults and their slider conversions (vireo-utils.js).
interface SettingsPipelineConfig {pipelineFromConfig(config: SettingsConfig): Record<string,number|boolean>; percent(value: unknown, key: string): number; asNumber(value: unknown, key: string): number; embeddingThresholdToDistancePercent(value: unknown): number; embeddingDistancePercentToThreshold(value: number): number; buildSliderDefaults(): {grouping: {burst_embedding_distance: number}}; defaultPipeline(): Record<string,number|boolean>;}
// The shared globals the page's shared.js reads, and the page-hook registry
// from vireo-page-hooks.js (types/page-hooks.d.ts).
interface UninstallPlan {sizes: Record<string,number>; blocked: Record<string,string>; stamp: string; catalog: string}
interface Window {VireoTextSearch: {matchesFields(fields: unknown, query: string): boolean}}
interface Window {
  __TAURI_INTERNALS__?: {invoke<T = unknown>(command: string, args?: Record<string, unknown>): Promise<T>};
  safeFetch<T>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
  safeEventSource(url: string, callbacks: SettingsStreamCallbacks): unknown;
  showToast?(message: string, kind?: string): void;
  escapeHtml(value: unknown): string;
  escapeAttr(value: unknown): string;
  formatBytes(value: number): string;
  preferredScrollBehavior(): ScrollBehavior;
  openExternalLink(event: Event, url: string): boolean;
  getThemeList?(): {id: string; name: string; description?: string; color?: string; icon?: string}[];
  setTheme(themeId: string): void;
  invalidateEditorsCache?(): void;
  vireoSetNumberedNavigationMode(mode: string): void;
  VIREO_EDITOR_PATH_PLACEHOLDER: string;
  VireoFilter?: SettingsFilterBar;
  VireoFolderBrowser: typeof VireoFolderBrowser;
  VireoPipelineConfig: SettingsPipelineConfig;
  appendRsyncInstallCommands(container: HTMLElement | null, commands: unknown): void;
  checkPendingSync?(): void;
  isVireoDesktop?(): boolean;
  pickFile(options: {title: string}): Promise<string | null>;
  pickDirectory(title: string, options?: {defaultPath?: string}): Promise<string | null>;
  Vireo: VireoPageHookRegistry & VireoInPageDialogs;
}

interface SettingsConfig {
  move_keep_visible_in_other_workspaces?: boolean;
  classification_threshold?: number;
  match_thresholds?: Record<string,SettingsValue>;
  grouping_window_seconds?: number;
  similarity_threshold?: number;
  preview_max_size?: number;
  keyword_case?: string;
  sync_flags_to_xmp?: boolean;
  write_assigned_location_to_xmp?: boolean;
  write_location_keywords_to_xmp?: boolean;
  max_edit_history?: number;
  catalog_backup_keep?:number;
  catalog_backup_dir?:string;
  grouping_history_max_mb?: number;
  retained_cache_max_mb?: number;
  retained_cache_max_age_days?: number;
  inat_token?: string;
  hf_token?: string;
  google_maps_api_key?: string;
  google_maps_prefer_english?: boolean;
  scan_roots?: string[];
  scan_workers?: number;
  setup_complete?: boolean;
  rsync_bin?: string;
  ssh_bin?: string;
  remote_targets?: SettingsRemoteTarget[];
  darktable_bin?: string;
  external_editor?: string;
  external_editors?: SettingsEditor[];
  export_presets?: SettingsValue[];
  darktable_style?: string;
  darktable_output_format?: string;
  darktable_output_dir?: string;
  darktable_auto_convert_dng?: boolean;
  dng_converter_bin?: string;
  open_in_browser?: boolean;
  subject_types?: SettingsValue[];
  browse_card_fields?: string[];
  filter_shortcuts?: SettingsShortcut[];
  photos_per_page?: number;
  thumbnail_size?: number;
  thumbnail_quality?: number;
  working_copy_max_size?: number;
  working_copy_quality?: number;
  working_copy_cache_max_mb?: number;
  preview_quality?: number;
  preview_cache_max_mb?: number;
  browse_thumb_default?: number;
  browse_stack_time_gap?: number;
  browse_stack_split_mode?: string;
  detector_confidence?: number;
  detection_padding?: number;
  top_k_predictions?: number;
  redundancy_threshold?: number;
  cull_time_window?: number;
  cull_phash_threshold?: number;
  pipeline?: Record<string,SettingsValue>;
  ingest?: Record<string,SettingsValue>;
  numbered_navigation_mode?: string;
  time_format?: string;
  keyboard_shortcuts?: Record<string,SettingsValue>;
}
interface SettingsLabel {labels_file:string;name:string;taxon_groups?:string[];usable_count?:number;species_count?:number;ambiguous_count?:number;hybrid_cross_count?:number}
interface SettingsEmbeddingPrecompute {job_id?:string;queued?:boolean;status?:string;model_id?:string;labels_file?:string;model_name?:string}
interface SettingsJobResult {error?:string;summary?:string;removed?:number;downloaded?:number;species_count?:number;embedding_precompute?:SettingsEmbeddingPrecompute;ok?:string[];failed?:string[];verified?:boolean;config_written?:boolean;bin_path?:string;downloaded_to?:string;quarantined?:boolean}
interface SettingsPlatformReadiness {platform?:string;support_tier?:string;windows_release?:string;architecture?:string;webview2_version?:string;long_paths?:{enabled:boolean};dependencies?:Record<string,{state:string;required?:boolean;path?:string;hint?:string;install_commands?:string[]}>}
interface SettingsDarktableAsset {platform?:string;version?:string;name?:string;size?:number;digest?:string;url?:string}

interface ModelRemovalResponse {ok?:boolean;kept_path?:string|null;cache_cleanup?:{freed:number;failed:Array<{error:string}>};}
/** GET/POST/DELETE /api/system/claude-desktop: what Claude Desktop's settings file says about Vireo. */
interface SettingsClaudeDesktopStatus {state:'added'|'not_added'|'different'|'not_found'|'unreadable'|'unsupported';config_path?:string|null;backup_path?:string|null;entry?:{command?:string;args?:string[]}|null;message?:string;changed?:boolean;backed_up?:boolean}
