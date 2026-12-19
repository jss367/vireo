/// <reference path="../time.d.ts" />
interface Window {
  VIREO_PLATFORM: string;
  safeFetch<T>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
  openSyncPreview(): Promise<void>;
  formatBytes(value: number): string;
}
type HealthStatus = 'ok' | 'review' | 'failed' | 'unknown' | 'info';
interface HealthResult {
  status: HealthStatus;
  detail: string;
  summary: string;
  needsLabels?: boolean;
}
interface HealthCheck {
  id: string;
  run: (signal: AbortSignal) => Promise<HealthResult>;
}
interface BackupHealth {
  pending_restore: object | null;
  last_restore: {ok: boolean} | null;
  last_backup_at: string | null;
  daily_enabled: boolean;
}
interface ModelHealth {
  classification: {ready: boolean; model_ready: boolean; labels_ready: boolean};
  available_models: {state: string | null}[];
}
interface DiskSpace {free: number; capacity: number}
