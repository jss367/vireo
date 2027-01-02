type CullAction = 'keep' | 'review' | 'reject';
/** One detected animal; ``predictions`` are [species, confidence, model, identity key]. */
type CullPrediction = [string, number, ...unknown[]];
interface CullSpecies {key: string; name: string;}
type CullIdentityIndex = Record<string, {key: string; display_name: string}>;
interface CullSubject {detection_id?: number; is_primary?: boolean; predictions?: CullPrediction[];}
interface CullSourcePhoto {
  eye_x?: number | null; eye_y?: number | null;
  id: number; filename: string; timestamp?: string | null;
  confirmed_species?: string | string[]; confirmed_species_list?: string[];
  confirmed_species_identities?: CullSpecies[]; species_top5?: CullPrediction[]; subjects?: CullSubject[];
  automatic_keep_eligible?: boolean;
  ranking_selected?: boolean; selection_eligible?: boolean; analysis_status?: string;
  reject_reasons?: string[];
  flag_suggestion?: {flag: string; source?: string | null; reason?: string | null} | null;
  flag_confirmation_status?: 'confirmed' | 'unverified';
  flag?: string; rating?: number; width?: number; height?: number;
  quality_composite?: number | null; subject_sharpness?: number | null; label?: string;
  /** The scorer's focus measurement: eye or subject Tenengrad and which it was. */
  focus_evidence?: {basis: string; measurement?: number | null; measurement_name?: string; scale_px?: number | null} | null;
  /** The quality comparable across encounters, null until the subject detail is measured. */
  comparable_quality?: CullComparableQuality | null;
  /** The saved record of what this reject lost to (``filename`` null once that photo is deleted). */
  reject_keeper?: CullRejectKeeper;
}
/** ``scoring.comparable_quality``: the detail measurement, its scale, and the composite of absolute terms. */
interface CullComparableQuality {
  score: number; detail: number; detail_px: number | null; scale_px: number; measurement_name: string; basis: string;
}
interface CullComparison {
  basis: string; measurement_name: string; photo: number; keeper: number; scope: string;
  /** Detail comparisons: the subject scale measured at, and each photo's cross-encounter quality. */
  scale_px?: number; photo_quality?: number; keeper_quality?: number;
}
interface CullRejectKeeper {
  photo_id: number; filename: string | null; comparison: CullComparison | null;
  /** False when the keeper is outside the library (no thumbnail then). */
  visible?: boolean;
}
interface CullRejection {photo_id: number; keeper_photo_id: number | null; comparison: CullComparison | null;}
/** The keeper a reject loses to and how it was chosen: compared, encounter or species. */
interface CullKeeperChoice {keeper: CullDisplayPhoto; scope: string;}
interface CullOrphan {
  photo_id: number; filename: string; keeper_photo_id: number; keeper_filename: string | null;
  comparison: CullComparison | null; orphan_reason: 'keeper_deleted' | 'keeper_rejected'; description: string; at: string;
}
type CullBurst = number[] | {photo_ids: number[]};
interface CullEncounter {
  photo_ids: number[]; photo_count?: number; bursts?: CullBurst[]; burst_count?: number;
  confirmed_species?: string | string[]; confirmed_species_list?: string[]; species?: string | string[];
  species_predictions?: {species: string | string[]; species_key?: string}[];
  time_range?: [string | null, string | null];
}
interface CullSourceResults {species_identities?: CullIdentityIndex; photos: CullSourcePhoto[]; encounters: CullEncounter[]; summary?: Record<string, unknown>;}
interface CullDisplayPhoto {
  photo_id: number; filename: string; quality: number; day: string; burst_id: string;
  action: CullAction; decision_source: string; suggested_action: CullAction;
  suggestion_reason?: string; ranked_candidate?: boolean;
  favorite?: boolean; group_index?: number; quality_score?: number | null; sharpness?: number | null;
  /** The cross-encounter quality score, null until measured. */
  comparable?: number | null;
  timestamp?: string | null; pipeline_label?: string;
  /** The photo's other species, when it is listed under more than one. */
  also_species?: string[];
  /** The species whose favorites suggested this photo. */
  suggested_for?: string;
}
interface CullSceneGroup {photos: CullDisplayPhoto[]; scene_id?: number; label?: string;}
interface CullSpeciesGroup {
  species_key: string; species: string; scene_groups: CullSceneGroup[]; pose_groups?: CullSceneGroup[];
  keepers: number; reviews: number; rejects: number; photo_count: number;
}
interface CullData {
  species_groups: CullSpeciesGroup[]; total_photos: number; suggested_keepers?: number;
  suggested_reviews?: number; suggested_rejects?: number; pinned_count?: number; confirmed_count?: number;
  saved_flag_count?: number; pinned_offscreen?: number; pipeline_summary?: Record<string, unknown>;
  proposed_picks?: number; proposed_rejects?: number; pending_count?: number;
  /** Photos listed under more than one species (each counted once in the totals). */
  multi_species_photos?: number;
}
/** A scene group by its species and group index (null when nothing is focused). */
interface CullGroupRef {speciesIdx: number | null; groupIdx: number | null;}
interface CullDecision {action: CullAction; source: string; suggested: CullAction; reason?: string;}
interface CullCompareController {
  refreshMetadata(id: number): Promise<void>;
  open(ids: number[]): Promise<void> | undefined;
  close(event?: Event): void; isOpen(): boolean; resetViews(): void;
}
interface CullCompare {
  controller: CullCompareController; close(event?: Event): void; isOpen(): boolean;
  resetViews(): void; step(delta: number): void;
}
// The shared globals the page's shared.js reads.
interface Window {
  openLightbox(id: number, filename: string, photos: {id: number; filename: string}[]): void;
  showDeleteDialog(ids: number[], count: number, onComplete: (data: {failed_photo_ids?: number[]}) => void): void;
  safeFetch<T>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
  showToast?(message: string, kind?: string): void;
  Vireo: VireoPageHookRegistry & VireoInPageDialogs;
  VireoTextSearch: {matchesFields(field: string, query: string): boolean};
  VireoPipelineConfig: {embeddingDistancePercentToThreshold(value: number): number; buildSliderDefaults(config?: unknown): {scoring: Record<string, number>; grouping: Record<string, number>}};
  escapeHtml(value: unknown): string;
  escapeAttr(value: unknown): string;
  VireoBrowseCompare: {create(options: {
    findPhoto(id: number): CullSourcePhoto | undefined;
    fetch: Window['safeFetch']; showToast(message: string, kind?: string): void; syncZoom: boolean; preserveZoom: boolean;
  }): CullCompareController;
    bindControls(document: Document, getCompare: () => Pick<CullCompare, 'close' | 'resetViews' | 'step'> | null): void;
  };
  vireoThumbnailUrl?(photo: CullDisplayPhoto): string;
  vireoHistoryBusy?(): boolean;
}
interface DocumentEventMap {
  'lightbox:flagchanged': CustomEvent<{photoId: number; flag: string}>;
  'lightbox:photodeleted': CustomEvent<{photoId: number}>;
}
