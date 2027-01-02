// The Highlights page (vireo/static/highlights/): the /api/highlights
// payloads it renders and the shared globals its shared.js reads.
interface HighlightsPhoto {
  id: number; filename: string; flag?: string; species?: string | null;
  highlight_score?: number | null; reasons?: string[];
  predicted_species?: string | null; predicted_confidence?: number | null;
  has_accepted_species?: boolean; is_confirmable_prediction?: boolean;
  is_species_representative?: boolean; is_highlighted?: boolean; highlight_rank?: number | null;
  timestamp?: string | null; is_analyzed?: boolean;
  /** The photo's folder is not reachable, so its original cannot be read now. */
  offline?: boolean;
  /** The prediction came from the whole frame: the detector found no animal. */
  whole_frame?: boolean;
  /** The prediction's region matched background about as well as any listed species. */
  background_like?: boolean; predicted_detector_confidence?: number | null;
  /** The second guess of the classifier that made `predicted_species`, when it stored one. */
  runner_up_species?: string | null; runner_up_confidence?: number | null;
  /** The sentence for a species a nearby-species list chose over a higher-scored guess, else null. */
  location_pick?: string | null;
  /** For a photo between two species: its confidence in each, in the order of its row's `options`. */
  pair_confidences?: number[] | null;
  /**
   * Why the photo's guess names no species row at any confidence
   * (`species_memberships.set_aside_reason`); null when only its confidence keeps it out.
   */
  guess_set_aside?: 'whole_frame_unused' | 'background' | 'below_floor' | 'spans_frame' | 'no_confidence' | null;
  /** The bucket this entry belongs to; a two-species photo has one entry per bucket. */
  bucket_species?: string | null;
  /** Every species the photo carries as a keyword, whichever bucket this entry is in. */
  confirmed_species_list?: string[];
  /** Every bucket the photo is in, confirmed or predicted. */
  bucket_species_list?: string[];
  /**
   * How this entry's species is in the photo (`species_presence.py`): the
   * photo's subject, elsewhere in the frame while another bird is the
   * subject, or outside the photo's crop. A pick counts only for `subject`.
   */
  species_presence?: 'subject' | 'in_frame' | 'outside_crop';
  /**
   * This species is one of the photo's subjects, and the photo's quality
   * measurements were taken on another one: no score ranks it here.
   */
  scored_on_other_subject?: boolean;
  /** The row shows this photo's burst by an earlier photo; it is under the burst divider. */
  burst_mate?: boolean;
  /** On the photo that stands for a burst: how many of the row's photos of that burst are under the divider. */
  burst_more?: number;
  /** The species the photo is a picture of, by bucket name. */
  subject_species_list?: string[];
  /**
   * The detection whose crop the card shows in place of the whole photo:
   * this entry's species is a region other than the photo's primary subject.
   */
  score_region?: {
    measured: number | null;
    candidate: number | null;
    status: "same" | "different" | "unknown";
  } | null;
  species_region_id?: number | null;
  [key: string]: unknown;
}
/** A species bucket or a row under the species rows: the photos loaded so far. */
interface HighlightsSection {
  card_rows?: unknown[][];
  /** The row's photos that repeat a burst an earlier photo shows, loaded or not. */
  burst_mate_count?: number;
  /** The bucket endpoint's name for a row under the species rows. */
  key?: string;
  species?: string; photos: HighlightsPhoto[]; photo_count: number; has_more?: boolean; loaded_count?: number;
  best_score?: number | null; best_timestamp?: string | null;
  [key: string]: unknown;
}
interface HighlightPreparation {
  state: 'ready' | 'review' | 'new' | 'changed'; count?: number; reason?: string;
  primary?: number; inat?: number; alternative?: number; photos?: HighlightsPhoto[];
  /** Why a review row needs the photographer; `retry` is false when a rerun would give the same answer. */
  problem?: string; retry?: boolean;
}
interface HighlightsBucket extends HighlightsSection {
  display_name?: string;
  first_seen?: string | null;
  taxonomy?: string[];
  preparation?: HighlightPreparation;
  species: string; highlight_count?: number; is_accepted?: boolean; avg_confidence?: number | null; certainty?: string;
  /** Photos in the bucket whose prediction is a whole-frame guess; `certainty` is `whole_frame` when that is all of them. */
  whole_frame_count?: number;
  /** Why the first photo leads the row; see `highlights_payload.best_decision`. */
  best_decision?: HighlightsBestDecision | null;
}
interface HighlightsBestDecision {
  kind: 'highlight' | 'tie' | 'in_frame' | 'outside_crop' | 'pick' | 'score' | 'unanalyzed';
  photo_id: number; contender_ids: number[]; tied_photo_ids: number[];
  source: string | null; reason: string | null; chosen_at: string | null;
  reason_parts?: (string | {id: number; filename: string; offline?: boolean})[];
}
/**
 * A row of photos Vireo could not name: `pair` holds the photos between the
 * two species in `options`, `low_confidence` the photos whose guess is under
 * the Auto-ID confidence, `set_aside` the photos whose guess comes from a
 * region that opens no species row at any confidence.
 */
interface HighlightsUndecided extends HighlightsSection {
  key: string; kind: 'pair' | 'low_confidence' | 'set_aside'; options: string[];
  /** `pair`: how sure the classifier is, on average, that a photo is one of the two. */
  avg_confidence?: number | null;
  /** `low_confidence`: photos whose classifier run stored only its top guess. */
  single_guess_count?: number;
}
/** One loaded entry of a photo: the row it is in, and that row when it is a species bucket. */
interface HighlightsPhotoHit {
  photo: HighlightsPhoto; photos: HighlightsPhoto[]; bucket: HighlightsBucket | null; section: HighlightsSection;
}
/** A page of one bucket from /api/highlights/bucket. */
interface HighlightsBucketPage extends HighlightsSection {
  loaded_count: number; has_more: boolean; best_decision?: HighlightsBestDecision | null;
  /** An undecided row's numbers, sent with every page of it. */
  avg_confidence?: number | null; single_guess_count?: number;
}
interface HighlightsData {
  catalog?: string;
  workspace?: {id: number; name: string};
  years?: string[];
  card_fields?: string[];
  buckets?: HighlightsBucket[];
  /** The rows of photos Vireo has a guess for but could not name; `unidentified` holds the photos with no guess. */
  undecided?: HighlightsUndecided[];
  unidentified?: HighlightsSection | null;
  collections?: {id: number; name: string; degraded: boolean}[];
  folders: {id: number; name: string; path?: string; photo_count?: number}[];
  meta: {
    eligible: number; total_in_scope: number;
    /** The listed photos whose folder is not reachable. */
    offline_photos?: number;
    /** The confidence a guess needed to open a species row. */
    confidence_threshold?: number; [key: string]: unknown;
  };
  [key: string]: unknown;
}
/** One photo's suggested edit, as /api/edit-suggestions/status reports it. */
interface HighlightSuggestion {
  status: 'open' | 'none' | 'accepted' | 'dismissed';
  /** The proposal's id; a decision names it so an updated proposal is never decided blind. */
  revision?: string;
  /** What the adjustments change, in words. */
  summary?: string; has_adjustments?: boolean;
  /** The proposed crop, in fractions of the frame. */
  crop?: {x: number; y: number; w: number; h: number} | null; crop_aspect?: string | null;
  notes?: string[];
  /** The rendered full adjusted frame; `&cropped=1` cuts it to `crop`. */
  image?: string;
}
interface HighlightSuggestionStatus {
  photos: Record<string, HighlightSuggestion>;
  /** Top photos, picks and highlights with no current suggestion. */
  missing: number[];
  job: {id: string; status: string; current: number; total: number} | null;
  /** Leading photos per species row that are top candidates; 0 when suggested edits are off. */
  top_per_species?: number;
}
interface HighlightsFlagChange {photoId?: number | null; flag?: string; previousFlag?: string}
interface HighlightsLightboxPhoto {id: number; filename?: string; flag?: string; offline?: boolean}
interface Window {
  escapeAttr(value: unknown): string;
  photoThumbnailUrl(photo: HighlightsPhoto | null | undefined): string;
  VireoTextSearch: {
    bindSpeciesSuggestions(input: HTMLInputElement, remote?: boolean): (names: string[]) => void;
    readOptions(namespace: string): Record<string, boolean | undefined>;
    appendParams(params: URLSearchParams, options: Record<string, boolean | undefined>, matchCaseKey?: string, wholeWordKey?: string): void;
    toggle(namespace: string, option: string, callback: () => unknown): void;
  };
  VireoViewPreferences: {
    restoreAll(root: HTMLElement): void;
    read(key: string): string | null;
    write(key: string, value: string): void;
  };
  VireoLoadingStatus: VireoLoadingStatusApi;
  safeEventSource(url: string, callbacks: {
    onProgress(p: {current:number;total:number}):void;
    onComplete(done: {error?:string;result?:{recommendation?:HighlightPreparation;errors?:string[]}}):void;
    onError():void; quietError:boolean;
  }):unknown;
  safeFetch<T>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
  showToast?(message: string, kind?: string): void;
  openLightbox(id: number, filename: string, photos: HighlightsLightboxPhoto[], options?: {readOnly?: boolean; readOnlyMessage?: string}): void;
  closeLightbox(): void;
  vireoLightboxSession?: {requestedPhotoId(): number | null};
  _lightboxPhotoList?: HighlightsLightboxPhoto[];
  isAdvancedMode?(): boolean;
  Vireo: VireoPageHookRegistry & VireoInPageDialogs;
}

interface HighlightComparison {
  open(ids: number[]): Promise<void> | undefined;
  close(event?: Event): void;
  isOpen(): boolean;
  resetViews(): void;
  step(delta: number): Promise<void> | undefined;
}
interface Window {
  VireoBrowseCompare: {
    create(options: {
      findPhoto(id: number): HighlightsPhoto | undefined;
      fetch: Window['safeFetch']; showToast(message: string, kind?: string): void; syncZoom: boolean;
    }): HighlightComparison;
    bindControls(document: Document, getCompare: () => HighlightComparison): void;
  };
}
