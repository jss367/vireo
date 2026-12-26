// Page inline scripts supply these callbacks; shared implementations are
// checked in this program instead of being replaced with ambient stubs.
declare function loadWorkspaces(): Promise<void>;
declare function isVireoDesktop(): boolean;
declare function loadStoragePanel(): Promise<void>;
// The navbar's on-screen name for a job type (navbar-globals.js), absent until its modules have run.
interface Window { formatJobType?(type: string): string; }
