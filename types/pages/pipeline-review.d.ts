// Pipeline Review page data and the shared globals its shared.js reads.
interface ReviewCollectionCoverage {
  snapshot_at: string;
  original_import: {count: number | null; recorded_at: string | null};
  current_membership: {catalog_count: number; online_folder_count: number; offline_folder_count: number};
  original_files: {known_missing_count: number | null; checked_at: string | null; definition: string};
  review: {denominator: number; prediction_decision_count: number; with_species_count: number; without_species_count: number; unresolved_identity_count: number | null; denominator_definition: string; decision_definition: string; identification_definition: string; inspection_definition: string; unresolved_definition: string};
}
type ReviewPrediction = [string, number, string?, string?];
interface ReviewSpeciesModel {model?: string; confidence: number; photo_count?: number;}
interface ReviewSpeciesRow {species_key?: string; species: string; models: ReviewSpeciesModel[]; count?: number; avg_confidence?: number;}
interface ReviewSubject {detection_id: number; box?: {x?: number; y?: number; w?: number; h?: number}; detection_confidence?: number; predictions?: ReviewPrediction[];}
/** The scorer's focus record: ``detail`` ranks the fixed-scale subject detail (``scale_px``), with the proxy-scale subject in ``separation_measurement``. */
interface ReviewFocusEvidence {basis: "eye" | "detail" | "subject"; measurement: number; measurement_name?: string; scale_px?: number | null; separation_measurement?: number | null; background_measurement: number | null; percentile: number; relative_score: number; method: string; cohort_key: string; cohort_size: number; cohort_scope: string; absolute_status: "not_validated";}
interface ReviewFocusCohort {scope: string; basis: string; size: number; photo_ids: number[]; unidentified_count: number;}
interface ReviewPhoto {flag_confirmation_status?: string; analysis_status?: string; analysis_reasons?: string[]; subject_mask_outlier?: {subject_size: number; neighbor_median: number; neighbors: number; message: string} | null; subject_displaced?: {neighbors: number; agreeing: number; message: string} | null; focus_evidence?: ReviewFocusEvidence; eye_tenengrad?: number | null; focus_score?: number; exposure_score?: number; composition_score?: number; area_score?: number; noise_score?: number; id: number; filename: string; timestamp?: string; width?: number; height?: number; flag?: string; rating?: number; label?: string; species?: string; species_top5?: ReviewPrediction[]; subjects?: ReviewSubject[]; confirmed_species_identities?: {name: string; key: string}[]; quality_composite?: number | null; rarity_protected?: boolean; reject_reasons?: string[]; is_species_representative?: boolean; life_list?: {species?: string; is_current_photo?: boolean; is_species_representative?: boolean}[]; edit_recipe?: unknown; wildlife_excluded?: boolean | number; eye_x?: number | null; eye_y?: number | null; bg_separation?: number | null; bg_tenengrad?: number | null; box_sharpness?: number | null; crop_complete?: number | null; detection_conf?: number | null; isolated_species_context?: {anchor_species?: string; conflicting_species?: string}; weak_detection_context?: {evidence?: string; support?: string; species?: string}; low_confidence_photo_ids?: number[]; phash_crop?: string; subject_clip_high?: number | null; subject_clip_low?: number | null; subject_size?: number | null; subject_tenengrad?: number | null; subject_y_median?: number | null;}
interface ReviewBurst {photo_ids: number[]; species_override?: {species: string; confirmed: boolean; species_list?: string[]} | null; species_predictions?: ReviewSpeciesRow[];}
interface ReviewEncounter {focus_cohorts?: Record<string, ReviewFocusCohort>; photo_ids: number[]; photo_count: number; bursts: ReviewBurst[]; burst_count?: number; species?: string[]; confirmed_species?: string | null; species_confirmed?: boolean; species_predictions?: ReviewSpeciesRow[]; time_range?: [string | null, string | null]; missing_timestamp_count?: number; visual_neighbor_photo_ids?: number[]; trace?: ReviewTrace[];}
interface ReviewTrace {components?: Record<string,ReviewTraceComponent>;thresholds?: Record<string,number>; dt_seconds?: number | null; score?: number; decision?: string; photo_a_id?: number; photo_b_id?: number; photo_a_filename?: string; photo_b_filename?: string;}
interface ReviewResults {workspace_id?: number; ok?: boolean;photos: ReviewPhoto[]; encounters: ReviewEncounter[]; summary: ReviewSummary; review_mode?: string | null; miss_computed_at?: string; source?: string; error?: string; species_identities?: Record<string,{key: string; display_name?: string}>;}
interface ReviewSummary {keep_count: number; review_count: number; reject_count: number; rarity_protected: number; encounter_count: number; burst_count: number; confirmed_count: number; unconfirmed_count: number; confirmation_unit?: string;total_photos: number; total_encounters?: number; total_bursts?: number; confirmed_encounters?: number; confirmed_bursts?: number; keep?: number; review?: number; reject?: number; [key: string]: unknown;}
interface ReviewCacheInfo {scope?: string; workspace_photo_count?: number; cached_photo_count?: number; missing_photo_count?: number; is_partial?: boolean; [key: string]: unknown;}
interface ReviewReadiness {state: string; total_photos: number; with_masks: number; mask_target_photos?: number; with_embeddings: number; embedding_target_photos?: number; with_eye_keypoint_attempts?: number; with_eye_keypoints: number; eye_keypoint_target_photos?: number; with_predictions: number; prediction_target_photos?: number; enhancing_missing?: string[]; eye_detect_enabled?: boolean; masks_required?: number;}
interface ReviewCollection {can_add_photos?: boolean; available_photo_count?: number; offline_photo_count?: number;id: number; name: string; count_error?: boolean; has_visual?: boolean; rules?: string | Record<string,unknown> | null; photo_count?: number;}
interface ReviewFolder {name: string;id: number; path: string; parent_id?: number | null; photo_count?: number;}
interface ReviewDbPhoto {flag_confirmation_status?: string; flag?: string; has_species_keyword?: boolean; is_species_representative?: boolean; rating?: number;}
interface ReviewGroupState {initialSpecies?: string;encIdx: number | null; burstIdx: number | null; items: ReviewPhoto[]; picks: Set<number>; rejects: Set<number>; removed: Set<number>; selected: number | null; selectedIds: Set<number>; selectedSubjectByPhoto: Record<string,number>; selectionAnchor: number | null; touched: Set<number>; sessionId: number; applying: boolean; allowRemove?: boolean; appliedRemovalIds?: number[]; appliedRemovalSessionId?: number; applyFlagsOverride?: boolean | null; confirmSpeciesOverride?: boolean | null; dbState: Record<string,ReviewDbPhoto>; initialConfirmedSpecies?: string | null; keywordStateSpecies?: string; seeded?: boolean; source?: string; speciesFieldTouched?: boolean;}
interface ReviewGroupDiff {species: string; speciesChanged: boolean; flagNew: number; rejectNew: number; clearNew: number; detachNew: number; [key: string]: unknown;}
interface ReviewGroupChecks {flags?: boolean; species?: boolean;}
interface ReviewKeywordStats {species: string; total: number; applied: number; missing: number;}
interface ReviewGroupTarget {key: string; photoIds: number[]; [key: string]: unknown;}
interface ReviewConflict {alternativeKey?: string;severity: string | null; expectedSpecies: string | null; alternativeSpecies?: string | null; expectedSupport: number; alternativeSupport?: number; [key: string]: unknown;}
interface ReviewConflictEvidence { [key: number]: ReviewConflict | null; }
interface ReviewMenuItem {chips?: ReviewMenuItem[]; disabledHint?: string; onClick?: () => unknown;label?: string; icon?: string; title?: string; action?: () => unknown; separator?: boolean; disabled?: boolean; children?: ReviewMenuItem[]; shortcut?: string;}
interface ReviewLightboxOptions {readOnly?: boolean; readOnlyMessage?: string;}
// The shared globals the page's shared.js reads, the navbar latch it writes
// (_vireoNativeMenuPhotoIdsOverride), and the page-hook registry from
// vireo-page-hooks.js (types/page-hooks.d.ts).
interface Window {
  Vireo: VireoPageHookRegistry;
  VireoTextSearch: {matches(text: string, query: string, options?: ReviewSearchOptions): boolean; matchesFields(field: string | null | undefined, query: string, options?: ReviewSearchOptions): boolean; appendParams(params: URLSearchParams, options: ReviewSearchOptions): void; renderOptions(namespace: string, options: ReviewSearchOptions): string; toggle(namespace: string, option: string, callback: (options: ReviewSearchOptions) => void): void;};
  VireoPipelineConfig: {embeddingDistancePercentToThreshold(value: number): number; buildSliderDefaults(config?: unknown): {scoring: Record<string,number>; grouping: Record<string,number>};};
  escapeHtml(value: unknown): string;
  escapeAttr(value: unknown): string;
  safeFetch(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<unknown>;
  showToast(message: string, kind?: string): void;
  showRevealFeedback?(response: unknown): void;
  isVireoDesktop?(): boolean;
  nativeMenuActivePhotoIds?(): number[];
  openContextMenu?(event: MouseEvent, items: ReviewMenuItem[]): void;
  openLightbox(photoId: number, filename: string, photos?: ReviewPhoto[], options?: ReviewLightboxOptions): void;
  setLightboxReadOnlyMode?(readOnly: boolean, message?: string): void;
  setLightboxProvisionalFlag?(photoId: number, flag: string): void;
  clearLightboxProvisionalFlags?(photoIds?: number[]): void;
  vireoLightboxSession?: {requestedPhotoId(): number | null} | null;
  _lbRecipeHasGeometricEdit(recipe: unknown): boolean;
  checkPendingSync(): void;
  vireoHistoryBusy?(): boolean;
  vireoThumbnailUrl?(photo: ReviewPhoto | number): string;
  vireoEditNav?: {setList(photos: ReviewPhoto[], selectedId: number): void; setLastPhoto(photoId: number): void};
  _vireoNativeMenuPhotoIdsOverride?: number[] | null;
  openInBrowse?(photoId: number): unknown;
  findSimilar?(photoId: number): unknown;
  VIREO_REVEAL_LABEL?: string;
  buildSpeciesHighlightMenuItems?(photoIds: number[], options?: unknown): ReviewMenuItem[];
  buildSpeciesRepresentativeMenuItems?(photoIds: number[], options?: unknown): ReviewMenuItem[];
  buildOpenInEditorMenuItems?(photoIds: number[], options?: unknown): ReviewMenuItem[];
}
// The navbar's safeFetch as the page's shared.js exports it: each endpoint the
// page calls has its response type, and any other URL takes the caller's.
interface ReviewSafeFetch {
  (url: '/api/pipeline/page-init?include=results', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewPageInit>;
  (url: '/api/pipeline/page-init?include=readiness', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewPageInit>;
  (url: '/api/pipeline/regroup-live', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewResults>;
  (url: '/api/pipeline/reflow', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewResults>;
  (url: '/api/pipeline/selection-results', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewResults>;
  (url: '/api/pipeline/detach-burst', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewResults>;
  (url: '/api/pipeline/detach-photo', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewResults>;
  (url: '/api/pipeline/group/state', init?: RequestInit, options?: {toast?: boolean}): Promise<{photos?: Record<number,ReviewDbPhoto>}>;
  (url: '/api/pipeline/save-cache', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewResults>;
  (url: '/api/folders', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewFolder[]>;
  (url: '/api/collections', init?: RequestInit & {method?: 'GET'}, options?: {toast?: boolean}): Promise<ReviewCollection[]>;
  (url: '/api/collections', init: RequestInit & {method: 'POST'}, options?: {toast?: boolean}): Promise<ReviewCollection>;
  (url: '/api/encounters/species', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewSpeciesResponse>;
  (url: '/api/pipeline/group/apply', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewGroupApplyResponse>;
  (url: `/api/pipeline/scope-photos?${string}`, init?: RequestInit, options?: {toast?: boolean}): Promise<{photo_ids?: number[]}>;
  (url: '/api/photos/analysis-readiness', init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewAnalysisReadiness>;
  (url: '/api/photos/analysis-retry', init?: RequestInit, options?: {toast?: boolean}): Promise<{job_id: string; photo_ids: number[]}>;
  (url: `/api/jobs/${string}`, init?: RequestInit, options?: {toast?: boolean}): Promise<ReviewAnalysisJob>;
  <T = unknown>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
}
// The page data in state.js that more than one module writes.
interface ReviewPageState {
  pipelineResults: ReviewResults | null;
  pipelineReviewWorkspaceId: number | null;
  activeFilter: string;
  minConfidence: number;
  speciesFilter: string;
  speciesFilterText: string;
  speciesFilterSearchOptions: ReviewSearchOptions;
  speciesDropdownSearchOptions: ReviewSearchOptions;
  hideConfirmed: boolean;
  hideWithoutSuggestions: boolean;
  workspaceOverrides: {review_min_confidence?: number} | null;
  reviewReadiness: ReviewReadiness | null;
  resultsCacheInfo: ReviewCacheInfo | null;
  cachedPipelineResults: ReviewResults | null;
  cachedResultsCacheInfo: ReviewCacheInfo | null;
  reviewScopeMode: string;
  reviewScopeCollectionId: string | null;
  reviewScopeCollections: ReviewCollection[];
  reviewScopeFolderId: string | null;
  reviewScopeFolders: ReviewFolder[];
  reviewScopePhotoIds: Set<number> | null;
  reviewScopeTotal: number | null;
  reviewScopeRegrouped: boolean;
  reviewScopeRequestSeq: number;
  reviewScopeMembershipSeq: number;
  showPhotoLabels: boolean;
  collapsedEncounters: Set<string>;
  encounterSort: string;
  pipelineReviewContextPhotoIds: number[];
  pipelineReviewVisibleTargets: Record<string, number[]>;
  focusedEncounterIdx: number | null;
  inspectPhotoId: number | null;
  speciesFilterRenderTimer: ReturnType<typeof setTimeout> | null;
}
// Group Review's zoom, pan and loupe state (group-viewport.js).
interface ReviewGroupView {
  zoomMultiplier: number;
  loupeZoomLevel: number;
  loupeOneToOne: boolean;
  loupePendingOneToOne: boolean;
  loupeLocked: boolean;
  lastHoverX: number | null;
  lastHoverY: number | null;
  offsets: Record<string, {tx: number; ty: number}>;
  dragging: ReviewCardDrag | null;
  loupeAlignDragging: ReviewLoupeDrag | null;
  suppressNextClick: boolean;
  suppressLoupeClick: boolean;
  eyeAlign: boolean;
}
// The arguments a rendered element carries for its action (action-markup.js).
interface ReviewActionArgs {
  enc?: number | null;
  burst?: number | null;
  pos?: string | null;
  photo?: number | null;
  species?: string | null;
  option?: string | null;
  detection?: number | null;
  collection?: number | null;
  stop?: boolean;
}
interface ReviewCardDrag {card: HTMLElement; photoId: string; startX: number; startY: number; moved: boolean; targets: ReviewOffsetTarget[];}
interface ReviewLoupeDrag {startX: number; startY: number; moved: boolean; targets: ReviewOffsetTarget[];}
interface ReviewOffsetTarget {card: HTMLElement; photoId: string; origTx: number; origTy: number;}
interface ReviewPageInit {workspace_id?: number; results?: ReviewResults | null; results_cache_info?: ReviewCacheInfo | null; workspace_overrides?: {review_min_confidence?: number} | null; review_readiness?: ReviewReadiness | null;}

interface ReviewTraceComponent {value?: number; weight: number; used?: boolean; absent_a?: boolean; absent_b?: boolean; uncertain_a?: boolean; uncertain_b?: boolean; missing_a?: boolean; missing_b?: boolean;}

interface ReviewPhotoEvent {photo_id?: number; photo_ids?: number[]; species?: string; [key: string]: unknown;}


interface ReviewSearchOptions {matchCase: boolean; wholeWord: boolean;}
interface ReviewFolderNode {total: number; folder: ReviewFolder; children: ReviewFolderNode[];}
interface ReviewEncounterChanges {base_structure_digest: string; removed: number[][]; upserts: {index: number; encounter: ReviewEncounter}[];}
interface ReviewSpeciesResponse {response_mode?: "full" | "compact"; encounter_changes?: ReviewEncounterChanges;group_photos?: Record<string, ReviewDbPhoto>; photos?: ReviewSpeciesPreviewPhoto[]; preview_token?: string; previous_species_choices?: string[]; photo_count?: number; ok?: boolean; encounters?: ReviewEncounter[]; summary?: ReviewSummary; low_confidence_photo_ids?: number[];}

interface ReviewGroupApplyResponse {photos?: Record<string,ReviewDbPhoto>; encounters?: ReviewEncounter[]; summary?: ReviewSummary; [key: string]: unknown;}


interface ReviewSpeciesEdit {group_changes?: ReviewGroupChanges; species: string; photo_ids: number[]; source_photo_ids?: number[]; burst_index?: number; add?: boolean; previous_species?: string; split?: boolean; preview_token?: string;}
interface ReviewSpeciesPreviewPhoto {id: number; filename: string; timestamp?: string | null; flag?: string | null; selected: boolean; existing_species: string[]; additions: string[]; removals: string[]; subjects: {detection_id: number; detector_model: string; detector_confidence: number | null; below_threshold: boolean; box_x: number | null; box_y: number | null; box_w: number | null; box_h: number | null; predictions: {species: string | null; confidence: number | null; classifier_model: string; labels_fingerprint: string; status: string; historical: boolean}[]}[];}

interface ReviewGroupChanges {untouched: number[]; picks: number[]; rejects: number[]; candidates: number[]; removed: number[]; encounter_index: number | null; burst_index: number | null; expected_burst_photo_ids: number[];}

interface ReviewAnalysisPhoto {
  photo_id: number; filename: string; status: string; reasons: string[]; eligible: boolean;
  explanation: string; required_stages: string[];
  last_attempt: {photo_id: number; status: string; stage?: string; error?: string; job_id?: string} | null;
  provenance: Record<string, unknown>;
}
interface ReviewAnalysisReadiness {workspace_id: number; count: number; max_selected_photos: number; photos: ReviewAnalysisPhoto[];}
interface ReviewAnalysisJob {
  id?: string; status: string; errors?: string[];
  progress?: {total?: number; current?: number; current_file?: string; phase?: string};
  result?: {ok?: boolean; photos?: {photo_id: number; status: string; stages_run?: string[]; stage?: string; error?: string}[]; readiness?: ReviewAnalysisReadiness; review_refresh?: {status: string; photo_ids?: number[]; error?: string}};
}
