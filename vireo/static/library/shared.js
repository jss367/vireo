export {photoFullscreen} from '../photo-viewer/fullscreen.js';
/** Load catalog editing only when the user opens it. */
export async function placeEditor() { return import('../keywords/place-editor.js'); }
/** Google Maps place search, loaded only when the user asks for it. */
export async function googlePlaces() { return import('../keywords/google-places.js'); }
export async function keywordManager() { return import('../keywords/manager.js'); }
export {LIFE_LIST_EXPORT_COLUMNS} from '../life-export/columns.js';
export async function lifeExplorer() { return import('../life-list/explorer.js'); }
export {openPinEditor, loadMapLibrary} from '../photo-pins/editor.js';
export {browseForFolder} from '../library-sidebar/shared.js';
export {processEditor} from '../process-settings/fields.js';
export const VireoLoadingStatus = window.VireoLoadingStatus;
export const exportPresets = window.VireoExportPresets;
export {showComparison} from '../inat-comparison/queue.js';
export {dateRange} from '../library-sidebar/dates.js';
export {auditLegend,bindAxes,choicePath,dateLabel,drawSavedViews,markAudit} from '../library-sidebar/sidebar.js';
export {request} from '../library-sidebar/shared.js';
export {libraryFolders,openFolderDraft} from '../library-sidebar/sources.js';
export * from '../library-sidebar/controls.js';

/** Why an action that uses the original files has to wait. */
export const filesMoving = 'Vireo is copying some of these photos for Work Locally or syncing them back. ' +
  'Try again when that finishes. If it stopped partway, finish or discard it in Folders and history.';

export function editNavigation() { return window.vireoEditNav; }
/** The photo ids a native-menu command acts on instead of the selection. */
export function nativeMenuPhotoIdsOverride() { return window._vireoNativeMenuPhotoIdsOverride; }
/** @param {number[] | null} ids */
export function setNativeMenuPhotoIdsOverride(ids) { window._vireoNativeMenuPhotoIdsOverride = ids; }

export function undo() { return window.doUndo(); }
export function redo() { return window.doRedo(); }

const defaults = window.vireoShortcutDefaults('browse');
/** @param {string} name */
export function binding(name) { return window._vireoShortcuts?.browse?.[name] ?? defaults[name] ?? ''; }

/** @param {string} keys */
export function shortcutText(keys) { return window.formatShortcut(keys); }

export {renderSpeciesProvenance} from '../species-evidence/forms.js';
export {exportHistory} from '../export-history/panel.js';

/** @param {VireoConfirmOptions} options */
export function confirmInPage(options) { return window.Vireo.confirm(options); }

export {bindGoogleUpload} from '../google-photos/upload.js';
export {openRuleEditor, hideCollectionModal} from '../collection-rules/editor.js';
export {formatPredictionConfidence, openPredictionInReview, photoPredictions, selectionPredictionRowHtml} from '../species-evidence/predictions.js';

/** The Manage videos dialog, loaded only when the user opens it. */
export async function videoDialog() { return import('../videos/dialog.js'); }
export {clipDuration} from '../videos/clips.js';
/** Recount the metadata changes not yet written to XMP files. */
export function checkPendingSync() { return window.checkPendingSync(); }
