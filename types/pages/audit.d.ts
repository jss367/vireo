/// <reference path="../gps-jumps.d.ts" />
/// <reference path="../eta.d.ts" />
/// <reference path="../time.d.ts" />
// The Audit page (vireo/static/audit/): the /api/audit/* payloads it renders
// and the shared globals its shared.js reads.
interface AuditDrift {
  photo_id: number; filename: string; field: string; db_value: unknown; xmp_value: unknown;
  direction?: string; resolutions?: string[];
  xmp_problem?: 'corrupt' | 'unreadable' | 'missing'; xmp_error?: string; advice?: string;
}
interface AuditOrphan {photo_id: number; filename: string; folder_path: string}
interface AuditFileEntry {path: string; folder: string}
interface AuditFlaggedHash {photo_id: number; filename: string; folder_path: string; hash_status: string; hash_checked_at: string}
interface AuditIntegrity {stats: {checked: number; total: number; unchecked: number}; flagged: AuditFlaggedHash[]}
interface AuditClockPhoto {
  id: number; filename: string; folder: string; captured: string;
  proposed: {captured: string; offset: string | null} | null;
  offset: string | null; zone: string | null; gps_zone: string | null; gps_offset: string | null;
}
interface AuditClockBreak {
  kind: 'jump' | 'switch' | 'start' | 'end' | 'previous' | 'next' | 'place_start' | 'place_end';
  before: AuditClockPhoto; after: AuditClockPhoto; order: string;
}
interface AuditClockFix {
  recorded_zone?: string | null; target_zone?: string | null; keeps_instant?: boolean;
  dependent_fixes?: AuditClockFix[]; example?: string; same_day?: boolean;
  expected_state: string; group: string; count: number; first: string; last: string; refs: number[];
  recorded_offset: string | null; target_offset: string | null; shift_minutes: number;
  label: string; explanation: string; recommended: boolean;
}
interface AuditClockFinding {
  breaks?: AuditClockBreak[]; warnings?: string[];
  folder_id: number; folder_path: string; camera: string | null; summary: string;
  evidence: string[]; fixes: AuditClockFix[]; photo_count: number; jump_count: number;
}
interface AuditClockResult {findings: AuditClockFinding[]; location_available: boolean}
interface AuditCaptureTimePreview {
  count: number;
  samples: {filename: string; before_time: string | null; before_offset: string | null; after_time: string | null; after_offset: string | null}[];
}
interface AuditCaptureTimeJob {
  status: string; error?: string | null;
  progress?: {job_eta?: {seconds:number} | null; current?: number; total?: number} | null;
  result?: {updated: number; skipped: number; failed: number; cleanup_error?: string} | null;
}
interface AuditCheckRun {problem_count: number; ran_at: string}
interface AuditRun {
  type: string; status: string; config: {review?:string}; steps: {status:string}[];
  errors?: string[]; result?: {summary:string};
  progress?: VireoEtaProgress & {phase?:string; current?:number; total?:number; current_file?:string};
}
interface OutstandingPhotos {
  photos: {id: number; filename: string; folder: string; version: number | null; ran_at: string | null}[];
  next: number | null;
}
interface AuditCoverage {
  version: number; description: string; changes: string[];
  current: number; outstanding: number; never: number; legacy: number;
  rules_changed: number; evidence_changed: number;
}
interface AuditSummary {
  coverage: Record<string, AuditCoverage>;
  actions: Record<'photos' | 'integrity', {ran_at?: string; seconds?: number}>;
  status: string; problem_count: number; missing_folders: number; missing_folder_photos: number;
  integrity: {checked: number; total: number; unchecked: number; file_bytes: number};
  checks: Record<string, AuditCheckRun | null>;
}
interface AuditVerifyJob {
  status: string;
  progress?: {job_eta?: {seconds:number} | null; current?: number; total?: number; current_file?: string} | null;
  result?: {checked: number; baselined?: number; missing?: number; modified?: number; corrupt?: number; unreadable?: number} | null;
}
interface Window {
  Vireo: VireoInPageDialogs;
  photoThumbnailUrl(photo: {id: number}): string;
  openLightbox(id: number, filename: string, photos: AuditClockPhoto[], options: {readOnly: boolean}): void;
  requestRemoval(url: string, init: RequestInit): Promise<{removed: number} | null>;
  escapeHtml(value: unknown): string;
  escapeAttr(value: unknown): string;
  formatBytes(n: number): string;
  timeAgo(iso: string | null | undefined): string;
  safeFetch<T>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
  showToast?(message: string, kind?: string): void;
}
interface AuditSubjectPhoto {
  id: number; filename: string; detection_id: number | null; species?: string | null;
  bucket_size?: number; weak?: boolean; whole_frame?: boolean;
  unverified_box?: number; unnamed?: number; stale_mask?: number; stale_score?: number;
}
interface AuditSubjectReport {
  findings: AuditSubjectPhoto[]; review: AuditSubjectPhoto[]; references: AuditSubjectPhoto[];
}
