// Review page payloads and state for the page's modules, and the shared globals its shared.js reads.
interface ReviewRecipe {rotation?:number;crop?:{x?:number;y?:number;w?:number;h?:number}}
interface ReviewPrediction {card_id?:string;consensus_species?:string;consensus_species_key?:string;species_key?:string}
interface ReviewPrediction {detection_id?:number;detector_model?:string|null;evidence?:ReviewPredictionEvidence;flag?:string;id:number;photo_id:number;filename:string;species:string;confidence:number;status:string;model?:string;group_id?:string;labels_fingerprint?:string;timestamp?:string;category?:string;effective_category?:string|null;existing_species?:string[];total_votes:number;vote_count?:number;individual?:string|Record<string,number>;alternatives?:{id:number;species:string;confidence:number}[];box_x?:number;box_y?:number;box_w?:number;box_h?:number;is_species_representative?:boolean;life_list?:{species:string;is_current_photo?:boolean;is_species_representative?:boolean}[];edit_recipe?:ReviewRecipe;render_key?:string;quality_score?:number;subject_sharpness?:number;sharpness?:number;box_sharpness?:number|null;width?:number;height?:number;eye_x?:number;eye_y?:number}
interface ReviewGroupState {initialized?:boolean;applying?:boolean;groupId:string|null;model:string|null;items:ReviewPrediction[];picks:Set<number>;rejects:Set<number>;cleared:Set<number>;removed:Set<number>;selected:number|string|null;selectedIds:Set<number|string>;selectionAnchor:number|string|null;upgraded:boolean}
interface ReviewOffsetTarget {card:HTMLElement;photoId:string;origTx:number;origTy:number}
interface ReviewDrag {card:HTMLElement;photoId:string;targets:ReviewOffsetTarget[];startX:number;startY:number;moved:boolean}
interface ReviewAlignDrag {targets:ReviewOffsetTarget[];startX:number;startY:number;moved:boolean}
interface ReviewMenuItem {label?:string;title?:string;disabled?:boolean;disabledHint?:string;onClick?:()=>unknown;separator?:boolean;chips?:ReviewMenuItem[]}
interface ReviewRule {field?:string;rules?:ReviewRule[]}
interface ReviewFilterController {loadExpression(rules:ReviewRule[]|{rules?:ReviewRule[]},visual:unknown):void;getRules():ReviewRule[]|{rules?:ReviewRule[]};getVisual():unknown;setResultTotal(count:number):void;setVisualInfo(info:unknown):void;hasFilters():boolean;init(options:{page:string;root:HTMLElement|null;scopeLabel:string;onChange:()=>unknown;startEmpty:boolean;getScope:()=>{folder_id:null;collection_id:number|null}}):Promise<void>}
interface ReviewLightboxPhoto {id:number;filename:string;edit_recipe?:ReviewRecipe;render_key?:string}
interface ReviewState {predictions:ReviewPrediction[];allPredictions:ReviewPrediction[];currentTab:string;currentModel:string;currentCollection:string;currentSort:string;minConfidence:number;currentLabelsFingerprint:string|null;currentPhotoIdFilter:number|null;availableModels:string[];collectionPhotoIds:Set<number>|null;thumbSize:number;mode:string;reviewEvidenceFilter:string;loadPredictionsEpoch:number;predictionsReloading:boolean}
interface ReviewGroupView {alignEyes:boolean;linkedZoom:number;zoomLevel:number;loupeLocked:boolean;offsets:Record<string,{tx:number;ty:number}>;dragging:ReviewDrag|null;loupeAlignDragging:ReviewAlignDrag|null;suppressNextClick:boolean;suppressLoupeClick:boolean;loupeLastX:number;loupeLastY:number;loupeHovering:boolean;pendingSnap:boolean;loupeZoomLevel:number;loupeOneToOne:boolean;loupePendingOneToOne:boolean}
// The shared globals the page's shared.js reads, the navbar latch it writes
// (_vireoShortcuts), and the page-hook registry from vireo-page-hooks.js
// (types/page-hooks.d.ts).
interface Window {
  Vireo:VireoPageHookRegistry&{predictions:{decidedPredictionIds(value:unknown):number[];groupedDecisionTracker():{alreadyDecided(id:number):boolean;record(value:unknown):number[]}}};
  VireoFilter:ReviewFilterController;
  libraryHandoff():string;
  VireoViewPreferences:{restoreAll(element:HTMLElement|null):void};
  VireoLoadingStatus:VireoLoadingStatusApi;
  escapeHtml(value:unknown):string;
  escapeAttr(value:unknown):string;
  safeFetch<T>(url:string,options?:RequestInit,feedback?:{toast?:boolean}):Promise<T>;
  showToast?(message:string,kind?:string):void;
  showRevealFeedback?(response:unknown):void;
  openLightbox(id:number|string,filename:string,photos:ReviewLightboxPhoto[]):void;
  openContextMenu?(event:MouseEvent,items:ReviewMenuItem[]):void;
  openExternalLink?(event:Event,url:string):boolean;
  isVireoDesktop?():boolean;
  matchesShortcut(event:KeyboardEvent,shortcut:string):boolean;
  vireoShortcutDefaults(context: 'review'): {accept:string;reject:string;skip_pending:string};
  formatShortcut(shortcut:string):string;
  _vireoShortcuts:Record<string,Record<string,string>>;
  vireoThumbnailUrl?(photo:ReviewPrediction|number|string):string;
  vireoPreviewUrl(id:number|string,size:number):string;
  vireoPhotoHasOrientationEdit?(id:number):boolean;
  vireoRememberPhotoEditRecipe?(id:number,recipe:ReviewRecipe|undefined,options:{skipIfLocallyWritten:boolean}):void;
  _lbRecipeHasGeometricEdit(recipe:ReviewRecipe|undefined):boolean;
  VIREO_REVEAL_LABEL:string;
  buildSpeciesHighlightMenuItems?(ids:number[],options:{showFetchFallback:boolean}):ReviewMenuItem[];
  buildSpeciesRepresentativeMenuItems?(ids:number[],options:{showFetchFallback:boolean}):ReviewMenuItem[];
  buildOpenInEditorMenuItems?(ids:number[]):ReviewMenuItem[];
  submitToInat?(id:number):void;
  openInBrowse(id:number):void;
  vireoEditNav?:{setList(ids:number[],current:number):void;setLastPhoto(id:number):void};
  checkPendingSync():void;
}
interface DocumentEventMap {'lightbox:renderchanged':CustomEvent<{photoIds?:number[]}>;'lifelist:changed':CustomEvent<{species?:string;photoId?:number}>;'vireo:edit-history-changed':CustomEvent<unknown>;'vireo:photo-render-changed':CustomEvent<{photo_ids?:number[]}>}

interface ReviewAnimalNote {center?:[number,number]|null;state:string; evidence:string; label:string; region:number|null}
interface ReviewAnimalCoverage {confirmed:boolean; notes:ReviewAnimalNote[]}
interface ReviewInspection {generation:string; additional:ReviewQueueSubject[]; previous_photo_id:number|null; previous_generation:string|null; previous_primary:number|null; min_overlap:number; previous_regions:{id:number;x:number;y:number;w:number;h:number}[]}
interface ReviewQueueItemState {entry?:number;generation?:string; coverage?:Record<string,ReviewAnimalCoverage>;inspected:boolean;unresolved:boolean;subject:number|null;center:[number,number]|null;pendingFlag?:'flagged'|'rejected'|'none'|null}
interface ReviewQueueSession {photoId:number|null;items:Record<string,ReviewQueueItemState>;followUpOnly:boolean}
interface ReviewQueuePhoto {id:number;flag?:string;flag_note?:{description?:string}|null}
interface ReviewQueueSubject {inspection_reason?:string;id:number;box_x:number;box_y:number;box_w:number;box_h:number;detector_confidence?:number;is_primary?:boolean;analysis?:unknown}
interface ReviewQueuePhotoSummary {photo_id:number;filename:string;flag?:string}
interface ReviewQueueState {linkedPhoto?:ReviewQueuePhotoSummary|null;inspection?:ReviewInspection|null;savedRules:ReviewRule[]|{rules?:ReviewRule[]}|null;savedVisual:unknown;workspace:number|null;key:string;session:ReviewQueueSession;enabled:boolean;items:ReviewQueuePhotoSummary[];current:ReviewQueuePhoto|null;subjects:ReviewQueueSubject[];sequence:number;cropSequence:number;source:string;manual:boolean;busy:boolean;storageError:boolean}

interface ReviewPredictionEvidence {
  score:{model:string;kind:string;value:number;label_count:number|null;raw_value:number|null;raw_kind:string|null;calibrated_correctness:boolean;explanation:string};
  subject:{decision:string;revision:number;detector_model:string;detector_score:number|null;category:string|null;explanation:string};
  consensus?:{state:'uncertain'|'suggestion';species:string|null;explanation:string};
  disagreement:boolean;model_candidates:{model:string;species:string;relative_score:number;geography?:{state:string;reason?:string|null;observation_count?:number;matched_by?:string;summary?:string}}[];
  location_comparison?:{sentence:string;recorded:{species:string;models:string[];observation_count:number}[];not_recorded:{species:string;models:string[]}[];unknown:{species:string;models:string[]}[]};
  location_pick?:{role:'chosen'|'displaced';label:string;explanation:string;chosen:{species:string;model:string;relative_score:number};displaced:{species:string;model:string;relative_score:number}};
  match:{state:string;explanation:string};
  background?:{state:string;background_score?:number|null;background_prompt?:string|null;detector_confidence?:number|null;explanation:string};
  geography:{state:string;reason?:string|null;latitude?:number;longitude?:number;source?:string;observations_url?:string;checked_url?:string;checked_at?:string;observation_count?:number;species_listed?:number;taxon_group?:string;nearby_relatives?:{taxon_id:number|null;scientific_name:string;common_name:string|null;observation_count:number}[];nearby_relatives_total?:number;explanation:string};reasons:string[];
}
