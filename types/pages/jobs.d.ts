/// <reference path="../shared-controllers.d.ts" />
/// <reference path="../time.d.ts" />
/// <reference path="../eta.d.ts" />
// Jobs endpoint payloads and external helpers loaded by the shared navbar.
interface JobsProgress {
  import_status?: string;
  job_eta?: VireoJobEta | null;
  current?: number; total?: number; phase_current?: number; phase_total?: number;
  phase_label?: string; phase?: string; current_file?: string; pause_reason?: string; space_warning?: string | null;
  unit?: string; eta_phase?: string; eta_state?: string; eta_seconds?: number; eta_rate_per_min?: number;
  rate?: number;
  scan_eta?: {phase: string; seconds: number; overall?: [number, number]; history?: number; final_phase?: boolean; more_roots?: boolean} | null;
  inference_regions?: number; estimated_remaining_regions?: number;
  eta_kind?: string; cache_hits?: number; classified?: number;
}
interface JobsPhotoIssue {
  message: string; count: number; photo_ids: number[]; filenames: string[];
}
interface JobsStageResult {
  failed_photos?: {id:number;filename?:string;reason?:string}[];
  failed_photos_truncated?: number;
  failures?: {photo_id:number;reason:string}[];
  outcomes?: {samples?: Record<string,{photo_id:number;error?:string}[]>};
}
interface JobsStep {
  photo_issues?: JobsPhotoIssue[];
  nas_verification?: {code: string; message: string} | null;
  id: string; label: string; status: string; error_count?: number; error?: string;
  source_index?: number; progress?: JobsProgress; summary?: string; started_at?: string;
  duration?: number; label_source?: string; current_file?: string;
  paused_seconds_at_start?: number;
}
interface JobsConfig {
  review?: string; check?: string;
  source_snapshot_id?: string; sources?: string[]; restarted_from?: string;
  parent_import_job_id?: string; root_import_job_id?: string; chain_already_ran?: boolean;
  chain_process_job_ids?: string[]; chain_process_job_groups?: string[][];
  carry_photo_fingerprints?: Record<number, string>; carry_photo_ids?: number[];
  untagged_photo_ids?: number[]; paid_tag_photo_ids?: number[];
  recover_landed_files?: Record<string, unknown[]>; mode?: string; destination?: string;
  recursive?: boolean; folder_template?: string; file_types?: string; skip_duplicates?: boolean;
  verify_by_hash?: boolean; trust_likely_duplicates?: boolean; after_import?: unknown;
  tags?: unknown[]; location_from_gps?: boolean; location_choices?: unknown[]; allow_missing_exiftool?: boolean;
  include_videos?: boolean; include_paths?: string[]; previewed_count?: number; checked_count?: number;
  remote_target_id?: string; remote_subpath?: string;
  after_process_move?: {remote_target_id?: string}; local_processing?: boolean; defer_nas_transfer?: boolean;
  source_path?: string; resolved_destination?: string; date_destinations?: JobsDestination[];
  date_destination_count?: number; date_photo_count?: number; merge?: boolean;
  collection_name?: string; collection_id?: number | string;
}
interface JobsDestination { path?: string; relative_path?: string; photo_count?: number; moved?: number; already_in_place?: number; planned?: number }
interface JobsComparison {login: string; name: string; id: number}
interface JobsResult {
  photos_remaining?: number;
  submitted?: {photo_id:number;observation_id:number;partial:boolean}[];
  response_status?:number;
  photo_id?: number; publication_token?: string; comparison?: JobsComparison;
  recommendation?: {state?: string; primary?: number; inat?: number};
  ready?: number;
  videos?: {errors: string[]};
  interrupted?: boolean; photo_ids?: number[]; carried_photo_ids?: number[]; recovered_photo_ids?: number[];
  photo_fingerprints?: Record<number,string>; carried_photo_fingerprints?: Record<number,string>;
  landed_files?: Record<string,unknown[]>; failed?: number; tags_applied?: boolean; chained?: boolean;
  ok?: boolean; photos_ok?: boolean; sidecar_failures?: string[]; never_started?: boolean; after_import_skipped?: string; process_job_id?: string;
  tagging?: {errors?: unknown[]}; collection_id?: number | string; collection_name?: string; cancelled?: boolean;
  destinations?: JobsDestination[]; moved?: number; already_in_place?: number; errors?: string[];
  error?: string; last_progress_at?: string;
  stages?: Record<string,JobsStageResult>;
}
interface JobsRecoveryOptions {
  resume_allowed?: boolean; direct_to_nas_allowed?: boolean; error?: string; retryable?: boolean; taken_over_by_job_id?: string;
}
interface JobsRow {
  recovery?: {restart?: boolean; resume?: boolean; reason?: string; child?: string};
  continuation_job_id?: string | null;
  outside_filters?: boolean;
  id: string; type: string; status: string; config?: JobsConfig; result?: JobsResult | null;
  started_at: string; finished_at?: string; duration?: number | null; workspace_id?: number | null;
  steps?: JobsStep[]; tree?: JobsStep[]; progress?: JobsProgress; errors?: string[]; error?: string;
  summary?: string; coverage_incomplete?: boolean; result_details?: string[]; pausable?: boolean; cancellable?: boolean;
  paused_seconds?: number;
  pause_unavailable_reason?: string | null; control_unavailable_reason?: string | null;
  import_resume_pending?: boolean; import_direct_pending?: boolean;
  import_resume_allowed?: boolean; import_recovery_options?: JobsRecoveryOptions;
  // Who started the job (job_runner/lineage.py) and repeated outcomes of a system task.
  origin?: 'user' | 'system'; parent_job_id?: string | null; reason?: string | null;
  repeat_count?: number; repeat_since?: string | null;
  // Taking turns (job_runner/turns.py) and a queued Process run's place in line.
  waiting_on?: {id: string; type: string; status: string}[]; parked?: boolean; wants_library?: boolean;
  run_next_rank?: number; can_run_next?: boolean; queue_position?: number | null;
  ephemeral?: boolean; queue_gate?: {after: string | null; label?: string; blocked?: string} | null;
}
interface JobsPlan {type: string; title: string; after: string; source: string}
interface JobsFollowUp {
  type:string; title:string; note:string; destination:string;
  export:string; status:'waiting'|'inspect'|'blocked';
}
interface JobsSnapshot {history?: JobsRow[]; history_error?: string; active: JobsRow[]; planned?: JobsPlan[]; follow_ups?: JobsFollowUp[]; plans_unavailable?: boolean; active_workspace_id?: number | null; workspace_names?: Record<number,string>;keeping_awake?:boolean}
interface JobsPollLane {updated?:string;generation:number;pending:boolean;loaded:boolean;error:boolean;errorDetail:string;controller:AbortController|null}
interface JobsImportEntry {id:string;status:string;startedAt:string;result:JobsResult;root?:string;config:JobsConfig;parent?:string;tagsApplied?:boolean;chainProcessJobIds?:string[];chained?:boolean;resumable?:boolean;hasFailedFiles?:boolean}
interface JobsTakeover {tagsApplied:boolean;chained:boolean;by:string|null;byStartedAt:string|null;kind:string|null;parentInterrupted:boolean}
interface JobsSourceCleanup {checking?:boolean;state?:string;file_count?:number;xmp_count?:number;message?:string;error?:string|null;files?:{name:string;size:number}[];review_token?:string;confirmed?:boolean;busy?:boolean;directories?:string[];trashed?:number;failures?:{path:string;error:string}[]}
// The shared globals the page's shared.js reads.
interface Window {
  __TAURI_INTERNALS__?: {invoke<T = unknown>(command: string, args?: Record<string, unknown>): Promise<T>};
  photoThumbnailUrl(photo: {id: number}): string;
  submitToInat(id: number, comparison: JobsComparison & {preparation: string}): Promise<unknown>;
  Vireo: VireoPageHookRegistry & {pollWhileVisible: VisiblePoll};
  escapeHtml(value: unknown): string;
  escapeAttr(value: unknown): string;
  timeAgo(iso: string | null | undefined): string;
  showToast?(message: string | undefined, kind?: string): void;
  safeFetch<T>(url: string, options?: RequestInit): Promise<T>;
  importFailedBeforeStart(result: JobsResult | null | undefined): boolean;
  canRetryImportDirectToNas(job: JobsRow, rows: JobsRow[]): boolean;
  directNasImportRetryBody(job: JobsRow | undefined, body: JobsConfig | null, rows:JobsRow[]): JobsConfig | null;
  formatJobType(type: string): string;
}
