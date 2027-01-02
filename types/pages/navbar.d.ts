/// <reference path="../eta.d.ts" />
// Data consumed by the navbar's classic scripts. Page action functions are
// external: each page's independent project checks its own implementations.
interface NavPage {
  id: string;
  label: string;
  href: string;
  keywords?: string;
  aliases?: string[];
}
interface NavTabState {
  workspace_id: number | null;
  tabs: string[];
  all_pages: NavPage[];
}
interface NavTabs {
  fetchAndRender(): Promise<NavTabState | void>;
  getTabs(): string[];
  getAllPages(): NavPage[];
  setTabs(order: string[]): Promise<NavTabState | void>;
}
// The navbar's photos are the lightbox's (types/pages/lightbox.d.ts): the
// navbar hands them to openLightbox and the render helpers.
interface NavPhoto extends LightboxPhoto {
  timestamp?: string;
  path?: string;
  eye_tenengrad?: number | null;
  review_workspace_id?: number;
  species_assignments?: NavSpeciesAssignment[];
}
type NavRecipe = LightboxRecipe;
interface NavRecipeClipboard {
  unsaved?: boolean;
  recipe: NavRecipe;
  source?: string | null;
  at?: number | string | null;
}
interface NavEditorNavigation {
  getInatDraft(id: number): NavRecipe | null;
  setLastPhoto(id: number): void;
  getLastPhoto(): number | null;
  setList(photos: (NavPhoto | number)[], currentId?: number | null): void;
  getList(): number[] | null;
  setCopiedRecipe(recipe: NavRecipe | null, meta?: {source?: string; unsaved?: boolean; at?: number | string}): Promise<void>;
  beginCopiedRecipe(): Promise<string>;
  isCopiedRecipeCurrent(token: string): boolean;
  setCopiedRecipeIfCurrent(recipe: NavRecipe | null, meta: {source?: string; unsaved?: boolean; at?: number | string} | null | undefined, token: string): Promise<boolean>;
  cancelCopiedRecipe(token: string): Promise<boolean>;
  getCopiedRecipe(): NavRecipeClipboard | null;
  clearWorkspaceScopedCursors(): void;
}
interface NavMenuItem {
  relatedItems?: () => Promise<NavMenuItem[]>;
  heading?: string;
  label?: string;
  title?: string;
  separator?: boolean;
  disabled?: boolean;
  disabledHint?: string | null;
  onClick?: () => unknown;
  children?: NavMenuItem[];
  chips?: NavMenuItem[];
  active?: boolean;
  color?: string | null;
  colorBaseTitle?: string;
  danger?: boolean;
  shortcut?: string;
}
interface NavHelpItem {
  question: string;
  answer: string;
  keywords: string;
  category: string;
}
interface NavFuseResult<T> {
  item: T;
  score?: number;
}
declare class Fuse<T> {constructor(items: T[], options: {keys: {name: string; weight: number}[]; threshold: number; includeMatches?: boolean; ignoreLocation?: boolean}); search(query: string): NavFuseResult<T>[];}
interface NavProgress extends VireoEtaProgress {
  current?: number;
  total?: number;
  phase?: string;
  phase_current?: number;
  phase_total?: number;
  phase_label?: string;
  current_file?: string;
  /** Items finished per second, or per minute when rate_unit is "per_minute". */
  rate?: number;
  rate_unit?: 'per_minute';
  /** The Process stage of the latest progress event; its step has the same id. */
  stage_id?: string;
  /** The step a stage reports on when it has one per model ("classify:<model>"). */
  step_id?: string;
}
interface NavJobStep {
  id: string;
  status?: string;
  progress?: {current?: number; total?: number} | null;
  error?: string | null;
  error_count?: number;
}
interface NavJob {
  id: string;
  type: string;
  status: string;
  origin?: 'user' | 'system';
  parent_job_id?: string | null;
  reason?: string | null;
  counts_for_badge?: boolean;
  waiting_on?: {id: string; type: string; status: string}[];
  cancellable?: boolean;
  workspace_id?: number | null;
  workspace_name?: string;
  started_at?: string;
  finished_at?: string;
  created_at?: string;
  progress?: NavProgress | null;
  errors?: string[];
  /** Entries of `errors` that explain a benign skip rather than a failure. */
  notes?: string[];
  steps?: NavJobStep[];
  result?: Record<string,unknown> | null;
  config?: Record<string,unknown>;
  runtime_warning?: NavRuntimeWarning | null;
}
interface NavJobsPayload {
  active?: NavJob[];
  jobs?: NavJob[];
  active_workspace_id?: number | null;
  workspace_names?: Record<number, string>;
  runtime_warning?: NavRuntimeWarning | null;
}
interface NavRuntimeWarning {
  title?: string;
  detail?: string;
  next_action?: string;
  id: string;
  message: string;
}
interface NavLogRecord {
  time: number;
  level: string;
  message: string;
}
interface NavRevealResult {
  ok?: boolean;
  reason?: string;
}
interface NavExternalEditor {
  name: string;
  path?: string;
  id?: string;
}
interface NavHistoryStatus {
  available: boolean;
  label?: string;
  id?: number;
  description?: string;
}
interface NavHistoryChange {
  photo_ids?: number[];
  entry?: {photo_ids?: number[];};
  ok?: boolean;
  action_type?: string;
  undone?: string;
  redone?: string;
  edit_recipes?: Record<string, NavRecipe | null>;
  /** The edit_history row id this undo/redo acted on. A later undo/redo with the same id is this entry's own inverse. */
  entry_id?: number;
  /** Something the replay did that its description does not say, such as predictions a withdrawn keep deleted. */
  notice?: string;
  /** Set when the change stands but Process Review's saved results could not follow it. */
  pipeline_cache_stale?: boolean;
  warning?: string;
}
interface NavLightboxToken {
  readonly photoId: number | null;
  readonly generation: number;
}
interface InspectorSubject {
  detection_id: number | null;
  observation_id: string | null;
  frame_id: string | null;
  box: NavBox;
  review_version: string;
  blocked_reason: string | null;
  status: 'unreviewed' | 'confirmed' | 'tentative' | 'unknown';
  species: string | null;
  details: {candidates?: string[]; missing_evidence?: string; provenance?: {reason?: string; reviewer?: string}};
}
interface InspectorDecision {
  status: InspectorSubject['status'];
  species?: string;
  candidates?: string[];
  missing_evidence?: string;
  reason?: string;
}
interface InspectorPacket {
  photo_id: number;
  workspace_id: number;
  subjects: InspectorSubject[];
}
interface NavSubjectPrediction {
  scientific_name?: string | null;
  classifier_model: string;
  id: number;
  detection_id: number;
  species: string;
  confidence: number;
  location_pick?: string;
}
interface NavReviewPrediction extends NavSubjectPrediction {
  status: string;
  consensus_species: string;
  species_key: string;
  consensus_species_key: string;
  evidence: {
    subject: {decision: string; revision: number};
    disagreement: boolean;
    background?: {state: string; explanation: string};
    geography: {state: string; explanation: string};
    location_comparison?: {sentence: string};
    model_candidates: {model: string; species: string; relative_score: number; geography?: {summary?: string}}[];
  };
}
interface NavSpeciesAssignment {
  species: string;
  display_name?: string;
  source_taxon_id?: number | null;
  scientific_name?: string | null;
  detection_id?: number | null;
  method: string;
  review_version: string;
  review?: {resolution?: object | null} | null;
}
interface NavSubject {
  frame_id?: string | null;
  revision?: string;
  box_w: number;
  box_h: number;
  evidence_basis?: string;
  /** The detector's own label ('person' or 'vehicle') for a region kept as an animal subject. */
  detector_category?: string | null;
  faint_reason?: string | null;
  /** Who keeps such a region: the reviewer ("This is an animal") or a classifier. */
  kept_by?: 'reviewer' | 'classifier' | null;
  id: number;
  is_primary?: boolean;
  box_x: number;
  box_y: number;
  subject_verdict?: 'not_animal' | null;
  /** Highest score first, unless a location pick leads: its entry carries the server's sentence. */
  predictions: NavSubjectPrediction[];
  analysis?: {source_key?: string; crop: NavBox; quality_score: number; exposure_ev: number;} | null;
}
/** A retained region the detector labeled person or vehicle and nothing kept: not a subject. */
interface NavUnkeptRegion {
  id: number;
  x: number; y: number; w: number; h: number;
  category: string;
  detector_confidence: number;
  /** The classifier that examined the region and recognized no animal, else null. */
  checked_by?: string | null;
}
interface NavSubjectProposal {
  photo_id: number;
  filename: string;
  frame_id: string;
  subject_state: string;
  box: NavBox;
  method: 'burst' | 'discovery';
}
interface NavSubjectSearch {
  warning?: string;
  checked: number;
  summary: string;
  proposals: NavSubjectProposal[];
  skipped: {photo_id: number; reason: string}[];
}
interface NavSubjectData {
  selection_explanation: string;
  workspace_id: number;
  warning?: string;
  full_image_predictions?: NavSubjectPrediction[];
  primary_detection_id?: number | null;
  photo_id: number;
  subjects: NavSubject[];
  /** Regions the user rejected as background: not retained, restorable. */
  rejected: NavSubject[];
  person_vehicle_regions?: NavUnkeptRegion[];
  probable_parts?: {id: number; part_of: number}[];
  selection: string;
  choice_unavailable?: boolean;
}
// Real window properties the navbar reads: help.js and vendor globals, and
// server config from /config-defaults.js.
interface Window {
  openVireoSubjectBox: (id: number, saved: (result: NavSubjectData) => void) => void;
  _helpEscToken?: number | null;
  openHelpModal(category?: string): void;
  closeHelpModal(): void;
  _helpSearchRefresh?: () => void;
  Fuse?: typeof Fuse;
  VIREO_FILE_MANAGER_NAME?: string;
  VIREO_REVEAL_LABEL?: string;
  /** Job type to on-screen name, from vireo/job_type_names.py. */
  VIREO_JOB_TYPE_NAMES?: Record<string, string>;
  VireoTextSearch?: typeof VireoTextSearch;
}
// The navbar modules' exports, typed once here and referenced with
// `@type {NavbarApi['name']}` where a declaration takes its signature.
interface NavbarApi {
  NAV_ALL_PAGES: NavPage[];
  NAV_DEFAULT_TABS: string[];
  _navTabs?: NavTabs;
  vireoNumberedNavigationMode: string;
  vireoNumberedNavigationPages(): (NavPage | null)[];
  vireoResolveNavigationHref(path: string): string;
  vireoRefreshNavigationHrefs(): void;
  vireoSyncNumberedNavigation(): Promise<void> | undefined;
  vireoSetNumberedNavigationMode(mode: string, legacy?: boolean): Promise<void> | undefined;
  openCommandPalette(): void;
  closeCommandPalette(): void;
  pinTab(navId: string): Promise<NavTabState | void>;
  toggleOverflowMenu(event?: Event): void;
  _applyNavHotkeyHints?: () => void;
  openShortcutsSheet(returnFocusTo?: HTMLElement | null): void;
  closeShortcutsSheet(): void;
  vireoEditNav: NavEditorNavigation;
  openContextMenu(event: MouseEvent, items: NavMenuItem[], options?: {onDismiss?: () => void; returnFocus?: HTMLElement}): HTMLElement;
  openInBrowse?: (photoId: number) => unknown;
  invalidateEditorsCache(): void;
  buildOpenInEditorMenuItems(photoIds: number[]): NavMenuItem[];
  handleNativeMenuCommand(command: string, route?: string): Promise<void>;
  toggleBottomPanel(): void;
  switchBpTab(tab: string): void;
  formatJobType(type?: string): string;
  addLpLine(record: NavLogRecord, bulk?: boolean): void;
  lpApplyFilter(): void;
  getThemeList(): {id: string; name: string; icon?: string}[];
  setTheme(themeId: string): void;
  isAdvancedMode(): boolean;
  toggleAdvancedMode(): void;
  dismissRuntimeWarning(): void;
  refreshHistoryControls(): void;
  renderHistoryControls(): void;
  doUndo(button?: HTMLButtonElement): Promise<void | boolean>;
  doRedo(button?: HTMLButtonElement): Promise<void | boolean>;
  vireoHistoryBusy(): boolean;
  vireoRefreshPhotoRenders?: (photoIds: number[]) => void;
  vireoThumbnailUrl?: (photo: NavPhoto | number) => string;
  coerceSelectionOnContext?: (selection: Set<number>, photoId: number | null) => number[];
}
declare var Keymap: VireoKeymap;
declare var VireoViewPreferences: {restoreAll(root?: ParentNode): void; set(name: string, value: string | number): void; get(name: string, fallback?: string | number): string | number;};
declare var VireoTextSearch: {bindSpeciesSuggestions(input: HTMLInputElement, remote?: boolean): (names: string[]) => void; readOptions(namespace: string): TextSearchOptions; matchesFields(fields: unknown, query: string, options?: TextSearchOptions): boolean; toggle(namespace: string, option: string, callback?: (options: TextSearchOptions) => void): void;};

declare function escapeHtml(value: unknown): string;
declare function escapeAttr(value: unknown): string;
declare function formatBytes(value: number): string;
declare function exposureSummaryParts(metadata: unknown): string[];
declare function isVireoDesktop(): boolean;
declare function openExternalWithRecovery(url: string): unknown;
declare function formatShortcut(value: string): string;
declare function parseShortcut(value: string): KeymapModifiers;
declare function isAdvancedMode(): boolean;
declare function closeContextMenu(): void;
declare function openContextMenu(event: MouseEvent, items: NavMenuItem[], options?: {onDismiss?: () => void; returnFocus?: HTMLElement}): HTMLElement;
declare function openHelpModal(category?: string): void;
declare function openShortcutsSheet(returnFocusTo?: HTMLElement | null): void;
declare function closeShortcutsSheet(): void;
declare function switchBpTab(tab: string): void;
declare function addLpLine(record: NavLogRecord, bulk?: boolean): void;
declare function lpApplyFilter(): void;
declare var vireoLightboxSession: {requestedPhotoId(): number | null; capture(): NavLightboxToken; isCurrent(token: NavLightboxToken): boolean;};
declare var _lbVisualTransitionPending: boolean;
declare var _lbCurrentWildlifeExcluded: boolean;
declare var _lbReadOnly: boolean;
declare var _lbReadOnlyMessage: string;
declare var _lbPhotoDataByPhoto: Record<number,NavPhoto>;
declare var _lbEditWritePending: boolean;
declare var _lbFlagEditSeq: number;
declare function _lbApplyFlag(photoId: number, flag: string): void;
declare function _lbGuardReadOnly(): boolean;
declare function _lbMarkEditRecipeWrite(photoId: number): number;
declare function _lbRememberEditRecipe(photoId: number, recipe: NavRecipe | null | undefined): void;
declare function _lbRefreshEditRecipeCache(updates?: Record<string, NavRecipe | null>): void;
declare function _lbReloadCurrentRenderAfterEdit(photoId?: number): void;
declare function _vireoBumpRenderVersion(photoId: number): void;
declare function _lbSetEditBusy(busy: boolean): void;
declare function _lbRecordFlag(photoId: number, flag: string | null | undefined): void;
declare function _lbLoadDetections(photoId: number): void;
declare function _lbLoadMaskVariants(photoId: number): void;
declare function _lbRenderEyeCrosshair(photo?: NavPhoto): void;
declare function _lbRenderKeywords(keywords?: NavPhoto["keywords"]): void;
declare function _lbRenderLifeListPanel(photoId?: number): void;
declare function _lbResetMaskOverlay(): void;
declare function _lbTransformBoxByRecipe(box: {x: number; y: number; w: number; h: number}, recipe: NavRecipe): {x: number; y: number; w: number; h: number};
declare function openLightbox(photoId: number, filename?: string, photoList?: NavPhoto[], options?: {readOnly?: boolean; readOnlyMessage?: string}): void;
declare function closeLightbox(): void;
declare function lightboxDelete(): unknown;
declare function lightboxNav(direction: number): void;
interface NavMissingFolder {
  id: number;
  path: string;
  name?: string;
  photo_count?: number;
  status?: string;
  children?: NavMissingFolder[];
}
interface NavMissingPhoto extends NavPhoto {
  has_thumb?: boolean;
  has_preview?: boolean;
  has_working_copy?: boolean;
  folder_path?: string;
  has_xmp_sidecar?: boolean;
  folder_id?: number;
}
interface NavMissingPhotosPayload {
  unchecked_folders?: string[];
  status?: string;
  error?: string;
  photos?: NavMissingPhoto[];
  pending?: boolean;
}
interface NavMatchRun {
  part_of?: number | null;
  is_current?: boolean | number;
  state: string;
  classifier_model?: string;
  model?: string;
  detection_id?: number;
  explanation?: string;
  blocks_unlisted?: boolean;
  assessment?: {state: string};
  detector_model?: string;
  detector_confidence?: number;
  top_species?: string;
  max_match_score?: number;
  match_margin?: number;
  label_count?: number;
  score_kind?: string;
  background?: {state: string; background_score?: number | null; background_prompt?: string | null; detector_confidence?: number | null; explanation?: string};
}
interface NavMatchSummary {
  state: string;
  unlisted_runs?: NavMatchRun[];
  runs?: NavMatchRun[];
  assessments?: {explanation?: string; model?: string}[];
}
interface NavPipelinePhotoData {
  selection_explanation: string;
  match_summary?: NavMatchSummary;
  filename?: string;
  width?: number;
  height?: number;
  timestamp?: string;
  detection_box?: NavBox | null;
  crop_box?: NavBox | null;
  detection_conf?: number;
  predictions?: NavPipelinePrediction[];
  match_scores?: NavMatchRun[];
  sharpness?: number;
  subject_sharpness?: number;
  quality_score?: number;
  keywords?: {name: string}[];
  regions?: NavInspectorRegion[];
  secondary_subject_floor?: number;
  classification_diagnostics?: {detector_confidence_threshold?: number; max_detector_confidence?: number; hidden_detection_count?: number; visible_detection_count?: number; part_count?: number; current_prediction_count?: number; hidden_prediction_count?: number; classifier_run_count?: number; full_image_prediction_count?: number; full_image_classifier_run_count?: number; blank_frame?: boolean};
}
interface NavInspectorRegion {
  number: number;
  detection_id: number;
  box: NavBox;
  detector_model?: string;
  detector_confidence: number;
  /** The detector's own label ('person' or 'vehicle') for a region kept as an animal subject. */
  detector_category?: string | null;
  faint_reason?: string | null;
  kept_by?: 'reviewer' | 'classifier' | null;
  is_subject: boolean;
  chosen: boolean;
  spans_frame: boolean;
  top_species?: string | null;
  top_confidence?: number | null;
  highlights_role: string;
  conflicting_labels?: string[] | null;
  nearby_dismissals?: number;
  highlights_species?: string | null;
  /** The sentence for a species a nearby-species list chose over the best label, else null. */
  location_pick?: string | null;
}
interface NavPipelinePrediction {
  detection_id?: number;
  species: string;
  confidence: number;
  scientific_name?: string;
  match_score?: number;
  model?: string;
  status?: string;
  category?: string;
  taxonomy_kingdom?: string;
  taxonomy_phylum?: string;
  taxonomy_class?: string;
  taxonomy_order?: string;
  taxonomy_family?: string;
  taxonomy_genus?: string;
  group_id?: number;
  vote_count?: number;
  total_votes?: number;
}

interface NavBox {
  x: number;
  y: number;
  w: number;
  h: number;
}

interface NavHistoryEntry {
  id: number;
  action_type?: string;
  created_at?: string;
  description?: string;
}

interface KeymapShortcut {
  name?: string;
  description?: string;
  category?: string;
}

interface Document {
  webkitFullscreenElement?: Element | null;
}
interface NavShortcutDefaults extends Record<string,Record<string,string>> {
  browse: Record<string,string>;
  misses: Record<string,string>;
  lightbox: Record<string,string>;
}

interface NavNewImagesPayload {
  ssh_unchecked?: string[];
  ssh_timed_out?: string[];
  ssh_new_count?: number;
  pending?: boolean;
  deferred_reason?: string;
  error?: string;
  workspace_id?: number;
  new_count: number;
  unreachable_roots?: string[];
  local_copy_excluded?: string[];
  checked_at?: string | null;
}
