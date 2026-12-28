// Folders and history (vireo/static/workspace/) uses the catalog and job-history
// payloads and the globals read in shared.js. The Work
// Locally types and `window.vireoLocalFolders` come from work-locally.d.ts.
interface LibraryFolder {id: number; path: string; workspace_photo_count?: number}
interface LibraryCatalog {id: number; name: string; folders?: LibraryFolder[]}
interface JobHistoryRow {
  origin?: 'user' | 'system';
  reason?: string | null;
  type: string; status: string; started_at?: string | null; duration?: number | null;
  summary?: string | null; error?: string | null; coverage_incomplete?: boolean;
}
interface Window {
  escapeHtml(value: unknown): string;
  escapeAttr(value: unknown): string;
  safeFetch<T>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
  showToast?(message: string, kind?: string): void;
  formatDuration(seconds: number): string;
  vireoEditNav?: {clearWorkspaceScopedCursors(): void};
}
