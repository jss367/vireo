/// <reference path="../eta.d.ts" />
// Import endpoint payloads, the page's state object, and the shared globals
// shared.js reads.
interface ImportRemoteTarget { id: string; name: string; user: string; host: string; remote_path: string; mount_path?: string; local_archive_root?: string; local_archive_root_present?: boolean; local_archive_root_accessible?: boolean; local_archive_root_volume_offline?: boolean; }
interface ImportRemoteTargets { targets?: ImportRemoteTarget[]; rsync_available?: boolean; ssh_available?: boolean; }
interface ImportRemoteResponse { seq: number; data: ImportRemoteTargets; }
interface ImportPreviewFile { path: string; filename?: string; capture_date?: string; subfolder?: string; thumb_url?: string; available?: boolean; }
interface ImportDestinationFile { path: string; folder?: string; }
interface ImportDayEntry { file: ImportPreviewFile; isDuplicate: boolean | undefined; }
interface ImportGridRender { files: ImportPreviewFile[]; duplicatePaths: string[] | undefined; destinationFiles: ImportDestinationFile[] | null | undefined; }
interface ImportSourceCount { status: string; position?: number; total?: number; storage?: string; stage?: string; startedAt?: number; lastEventAt?: number; checked?: number; found?: number; count?: number; text?: string; }
interface ImportScanSource { path: string; position: number; total: number; storage?: string; }
interface ImportScanFrame { type: string; path: string; sources?: ImportScanSource[]; storage?: string; checked?: number; found?: number; stage?: string; count?: number; error?: string; }
interface ImportPreviewPayload extends ImportScanFrame { files?: ImportPreviewFile[]; total: number; total_count?: number; unavailable_count?: number; per_source?: Record<string, number>; source_counts?: Record<string, number>; }
interface ImportFolderCounts { copied: number; skipped_duplicate: number; failed: number; }
interface ImportRequest { include_videos?: boolean; source_snapshot_id?: number; exclude_folders?: string[]; sources?: string[]; recursive?: boolean; allow_missing_exiftool?: boolean; tags?: string[]; location_from_gps?: boolean; location_choices?: ImportLocationChoice[]; remote_target_id?: string; remote_subpath?: string; destination?: string; folder_template?: string; file_types?: string | string[]; skip_duplicates?: boolean; verify_by_hash?: boolean; trust_likely_duplicates?: boolean; include_paths?: string[]; previewed_count?: number; checked_count?: number; after_import?: string | number | null; after_process_move?: {remote_target_id: string} | null; local_processing?: boolean; defer_nas_transfer?: boolean; split_to_fit?: boolean; parent_import_job_id?: string; carry_photo_ids?: number[]; mode?: string; }
interface ImportResult { collection_id?: number; collection_error?: string; parts?: {number: number; photos: number; outcome: string}[]; photos_remaining?: number; videos?: {indexed: number; errors: string[]; warnings: string[]}; mode?: string; ok?: boolean; errors?: string[]; source_snapshot_id?: number; missing?: number; missing_paths?: string[]; unreadable?: number; unreadable_paths?: string[]; unindexed?: number; unindexed_paths?: string[]; excluded?: number; excluded_folders?: number; requested?: number; imported?: number; already_cataloged?: number; indexed?: number; discovered?: number; failed?: number; copied?: number; skipped_duplicate?: number; safe_to_format?: boolean; nas_transfer_deferred?: boolean; local_processing?: boolean; unverified_duplicates_only?: boolean; unverified_duplicate?: number; unsafe_files?: {path: string; reason: string}[]; cancelled?: boolean; error?: string; folders?: Record<string, ImportFolderCounts>; tagging?: {requested_tags?: string[]; tagged_photos?: number; location_requested?: boolean; locations_added?: number; locations_kept?: number; locations_unchosen?: number; locations_no_gps?: number; locations_unresolved?: number; errors?: string[]; skipped?: string}; process_job_id?: number; after_import_skipped?: string; after_process_move_planned?: {folders?: string[]; target_name: string; note?: string}; move_job_ids?: number[]; after_move_note?: string; after_move_skipped?: string; after_move_errors?: string[]; model_warning?: string; working_copy_notice?: string; timing_notice?: string; working_copy_failures?: string[]; sidecar_failures?: string[]; photos_ok?: boolean; photo_ids?: number[]; carried_photo_ids?: number[]; recovered_photo_ids?: number[]; }
interface ImportJob {id: string; type: string; status: string; config?: ImportRequest; result?: ImportResult; errors?: string[]; progress?: ImportProgress; recovery_options?: {direct_to_nas_allowed?: boolean};}
interface ImportProgress {import_status?: string; job_eta?: VireoJobEta | null; eta_seconds?: number; eta_state?: string; eta_phase?: string; phase?: string; current?: number; total?: number; phase_total: number; phase_label?: string; phase_current?: number; current_file?: string; message?: string; folders?: Record<string, ImportFolderCounts>; [key: string]: unknown;}
interface ImportStaging { path: string; name?: string; source_root: string; file_count: number; bytes: number; verified?: number; verified_bytes?: number; unaccounted?: number; unreachable?: number; unchecked?: number; inferred_destination?: string; can_delete?: boolean; details?: {status: string; rel_path: string; reason: string}[]; details_total?: number; deleted?: number; deleted_bytes?: number; delete_failed?: number; kept?: number; folder_removed?: boolean; }
interface ImportConfig { ingest?: {recent_destinations?: string[]; last_import_destination?: Pick<ImportRequest, "destination" | "remote_target_id" | "remote_subpath">; folder_template?: string}; pipeline?: {default_process_id?: string | number | null}; google_maps_api_key?: string; }
interface ImportFolderBrowserOptions {skipInitialBrowse?: boolean;}
interface ImportFolderBrowserConfig {overlayId: string; defaultMode: string; onError(message: string): void; modes: {source: {title: string; multiple: true; showCounts: boolean; fileTypes(): string | string[]; startPath: string; onSelect(paths: string[]): void}; destination: {title: string; multiple: false; showCounts: boolean; startPath(): string; onSelect(path: string): void}}}
declare class VireoFolderBrowser {constructor(options: ImportFolderBrowserConfig); sequence: number; open(mode: string, opts?: ImportFolderBrowserOptions): void; close(): void; browse(path: string): Promise<void>; confirm(): void;}
// The classic shared scripts' globals, read only by shared.js.
interface Window {
  VireoFolderBrowser: typeof VireoFolderBrowser;
  // tauri-bridge.js defines the picker only in the desktop shell.
  pickDirectory(title: string, options?: {multiple?: boolean}): Promise<string | string[] | null>;
  isVireoDesktop?(): boolean;
  rsyncInstallHint(): string;
  preferredScrollBehavior(): ScrollBehavior;
  formatBytes(bytes: number): string;
  canRetryImportDirectToNas(job: ImportJob | null): boolean;
  directNasImportRetryBody(job: ImportJob | null, body: ImportRequest | null): ImportRequest | null;
  importFailedBeforeStart(result: ImportResult): boolean;
  Vireo: VireoInPageDialogs;
}
interface ImportDestinationPreview {template_samples: {samples?: Record<string,string>; dated_count?: number}; folders?: {full_path?: string; path: string; count: number; exists: boolean}[]; managed_archives?: {path: string; photo_count: number; coverage: string}[]; managed_archive?: {path: string; photo_count: number}; total_photos: number; total_folders: number; new_folders: number; existing_folders: number; files?: ImportDestinationFile[]; }
interface ImportClockFix {group: string; count: number; first: string; last: string; recorded_offset: string | null; target_offset: string | null; shift_minutes: number; label: string; explanation: string; recommended: boolean;}
interface ImportClockProblem {camera: string | null; summary: string; evidence: string[]; fixes: ImportClockFix[]; photo_count: number; jump_count: number;}
interface ImportDuplicateFrame {clock_problems?: ImportClockProblem[]; capture_dates?: Record<string,string>; duplicates?: string[]; recovered?: string[]; catalog_recovery?: {checked: number; total: number}; done?: boolean; nas_unchecked?: boolean; checked?: number; total?: number; preparing?: number;}
interface ImportReadiness {error?: string; exiftool?: {available?: boolean; version?: string}; requires_exiftool?: boolean; metadata_repair_count?: number; metadata_repair_available?: boolean; success?: boolean; photo_count?: number;}
interface ImportLocationSuggestion { warning?: string | null; kind: 'keyword' | 'google'; source: 'your_photos' | 'your_place' | 'google_park' | 'google_area' | 'outing'; name: string; keyword_id?: number; place_id?: string; parents?: string[]; summary?: string; photo_count?: number; distance_m?: number; }
interface ImportLocationNearbyPlace { place_id: string; name: string; type: 'park' | 'natural_feature'; distance_m: number; farthest_m: number; }
interface ImportLocationGroup { outing_paths?: string[]; key: string; suggestion: ImportLocationSuggestion | null; cells: string[]; file_count: number; latitude: number; longitude: number; sample_paths: string[]; unresolved_reasons?: Record<string, number>; nearby_places?: ImportLocationNearbyPlace[]; nearby_unresolved?: string; }
interface ImportLocationOption { id: number; name: string; label: string; }
interface ImportLocationSuggestions { work_limit_error?: string; groups: ImportLocationGroup[]; file_cells: Record<string, string>; no_gps_paths: string[]; location_options: ImportLocationOption[]; }
interface ImportLocationFrame extends Partial<ImportLocationSuggestions> { done?: boolean; error?: string; reading?: number; naming?: number; nearby?: number; total?: number; }
type ImportLocationTarget = { kind: 'skip'; reason: string } | { kind: 'keyword'; keyword_id?: number; name: string } | { kind: 'google'; place_id?: string; name: string } | { kind: 'new'; name: string; latitude: number; longitude: number };
type ImportLocationChoice = Exclude<ImportLocationTarget, { kind: 'skip' }> & { cells: string[] };
interface ImportLocationState { signature: string | null; pending: boolean; error: string; reading: number; naming: number; nearby: number; total: number; data: ImportLocationSuggestions | null; choices: Map<string, {enabled: boolean; value: string; pick?: string}>; abort: AbortController | null; }
// state.js's exported object; each field is described there.
interface ImportState {
  sources: string[];
  activeJobId: string | null;
  es: EventSource | null;
  cardCleanupImportSources: string[];
  stagingResultsByPath: Record<string, ImportStaging>;
  sourceCounts: Record<string, ImportSourceCount>;
  sourceCountTickTimer: ReturnType<typeof setInterval> | null;
  sourceScanStallMs: number;
  activeImportMode: string;
  importRemoteTargets: ImportRemoteTarget[];
  previousRemoteTargets: ImportRemoteTarget[];
  importRsyncAvailable: boolean;
  importSshAvailable: boolean;
  afterMoveTargetsCheckedAt: number;
  destStructureSeq: number;
  importPreviewSeq: number;
  importPreviewTimer: ReturnType<typeof setTimeout> | null;
  importPreviewAbort: AbortController | null;
  importThumbSchedulerCancel: (() => void) | null;
  lastImportPreviewRender: ImportGridRender | null;
  importTags: string[];
  importDeselected: Set<string>;
  importPreviewedPaths: string[];
  importRecoveredPaths: Set<string>;
  importSelectionAnchor: string | null;
  importDayGroups: Map<string, ImportDayEntry[]>;
  importCollapsedDays: Set<string>;
  newImagesSnapshotId: number | null;
  newImagesFolderCounts: Record<string, number>;
  newImagesFileCount: number;
  newImagesExcludedFolders: Set<string>;
  importPreviewInFlight: boolean;
  importDupStreamPending: boolean;
  importPreviewFailed: boolean;
  importPreviewCapturedSignature: string | null;
  importStartPending: boolean;
  newImagesStartBlocked: boolean;
  importExiftoolReady: boolean | null;
  importExiftoolRequired: boolean;
  lastFinishedImportJob: ImportJob | null;
  importRecoveryGeneration: number;
  afterImportResolved: boolean;
}

interface ImportCapacity { required_bytes: number; free_bytes: number | null; shortfall_bytes: number | null; enough: boolean | null; }
interface ImportStoragePreview { file_count: number; source_bytes: number; derived_bytes: number; reserved_free_bytes: number; staging: ImportCapacity; archive: ImportCapacity; parts?: ImportParts | null; error?: string; }
// How an import that does not fit would split; count 0 means not even one part fits.
interface ImportParts { count: number; first_part_bytes: number; covered_bytes: number; summary: string; }
