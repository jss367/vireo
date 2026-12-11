// Page inline scripts supply these callbacks; shared implementations are
// checked in this program instead of being replaced with ambient stubs.
declare function loadWorkspaces(): Promise<void>;
declare function isTauri(): boolean;
declare function loadStoragePanel(): Promise<void>;
