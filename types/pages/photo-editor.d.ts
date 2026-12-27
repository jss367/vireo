// Photo Editor domain models, and the shared globals the page's shared.js reads.
type EditorNumericKey = 'exposure'|'highlights'|'shadows'|'whites'|'blacks'|'contrast'|'texture'|'clarity'|'dehaze'|'temperature'|'tint'|'vibrance'|'saturation'|'sharpen'|'sharpen_radius'|'noise_reduction'|'distortion'|'vignetting'|'defringe_purple'|'defringe_green';
type EditorGradeZone = 'shadows'|'midtones'|'highlights';
interface EditorCrop {x:number;y:number;w:number;h:number}
interface EditorPoint {x:number;y:number}
interface EditorFlip {horizontal?:boolean;vertical?:boolean}
interface EditorMask {ref:string;source_digest:string;corrected?:boolean;feather?:number}
interface EditorRangeMask {
  name: string;
  region: 'subject' | 'background';
  mode: 'intersect' | 'add' | 'subtract';
  low: number;
  high: number;
  softness: number;
  hue?: number;
  width?: number;
  brush?: {ref: string; eye?: {ref: string}};
  adjustments: Record<string, number>;
}
interface EditorLocalRegion {region:'subject'|'background';adjustments:Record<string,number>}
type EditorColorGrading = Partial<Record<EditorGradeZone,Record<string,number>>> & {balance?:number};
type EditorAdjustments = Partial<Record<EditorNumericKey,number>> & {white_balance?:Record<string,number>;tone_curve?:Record<string,number>;hsl?:Record<string,Record<string,number>>;color_grading?:EditorColorGrading;denoise_mode?:string;lens_profile?:boolean;point_curves?:Record<string,[number,number][]>;point_color?:EditorPointColor[]};
interface EditorSettings {adjustments?:EditorAdjustments;local?:{mask:EditorMask;regions:EditorLocalRegion[];ranges?:EditorRangeMask[];background_denoise?:number}}
interface EditorRecipe extends EditorSettings {
  version?:number; rotation?:number; straighten?:number; flip?:EditorFlip; crop?:EditorCrop;
  disabled?: EditorSettings;
  disabledSections?: string[];
}
interface EditorLensProfile {matched:boolean;lens:string;message:string;warp:number[]|null;vignette:number[]|null}
interface EditorPhoto {original_is_raw?:boolean;lens_profile?:EditorLensProfile;id:number;filename:string;width?:number;height?:number;timestamp?:string;species?:string[];export_taxon?:{name:string|null;scientific_name:string|null};rating?:number;folder_name?:string;metadata?:unknown;edit_recipe?:EditorRecipe;denoise_profile?:{camera_model?:string;camera_make?:string;iso?:number;source?:string;match?:string;profile_iso?:number[]}}
interface EditorPreset {id:number;name:string;recipe?:EditorRecipe;fields?:string[]}
interface EditorLocalDraft {subject:Record<string,number>;background:Record<string,number>;feather:number;backgroundDenoise:number}
interface EditorVersion {id:string;name:string;kind:"copy"|"snapshot";recipe:EditorRecipe|null;revision:string;created_at:string;updated_at:string}
interface EditorState {inatDraft:boolean;versionId:string|null;version:EditorVersion|null;photoId:number|null;photo:EditorPhoto|null;savedRecipe:EditorRecipe;savedRecipeSeq:number;recipe:EditorRecipe;presets:EditorPreset[];localDraft:EditorLocalDraft;localMask:EditorMask|null;localMaskPromise:Promise<EditorMask>|null;localMaskUpdateSeq:number;localAvailable:boolean;localStale:boolean;savedLocalStale:boolean;maskOverlay:boolean;rangeOverlay:boolean;rangeIndex:number;maskOverlaySeq:number;maskOverlayTimer:ReturnType<typeof setTimeout>|null;previewSeq:number;previewTimer:ReturnType<typeof setTimeout>|null;previewRefineTimer:ReturnType<typeof setTimeout>|null;previewInputAt:number|null;previewTimings:{interactive:boolean;requestedSize:number;elapsedMs:number}[];drag:{handle:string;startX:number;startY:number;crop:EditorCrop;imgW:number;imgH:number}|null;pan:{pointerId:number;startX:number;startY:number;scrollLeft:number;scrollTop:number}|null;spacePan:boolean;showBefore:boolean;cropEditing:boolean;zoomMode:string;zoomPercent:number;cropAspect:number|null;navIds:number[];baseNavIds:number[];loadSeq:number;loading:boolean;histogramTimer:ReturnType<typeof setTimeout>|null;searchTimer:ReturnType<typeof setTimeout>|null;searchSeq:number;searchQuery:string;searchQuerySeq:number;savingPhotoIds:Record<string,boolean>;suppressUnloadPrompt:boolean}
interface EditorPreviewRequest {url:string;size:number;seq:number;interactive:boolean;started:number;image?:HTMLImageElement;timeout?:ReturnType<typeof setTimeout>;serverSequence?:number;listeners?:AbortController}
interface EditorCropRatio {enabled:boolean;aspect:number|null;revision?:number}
interface EditorPendingCropRatio extends EditorCropRatio {revision:number}
interface EditorBrushOptics {distortion:number;warp:number[]|null}
interface EditorMaskStroke {pointerId:number;mode:string;rect:DOMRect;recipe:EditorRecipe;applyCrop:boolean;native:{width:number;height:number};radius:number;screenSize:number;points:[number,number][];softness:number;strength:number;sourceKind?:string;optics:EditorBrushOptics|null;lastScreen?:[number,number]}
interface EditorAutoTone {style?:string;notes?:string[];metering?:string;subject_source?:string;adjustments?:Partial<Record<EditorNumericKey,number>>}
interface EditorExportRequest {preset_name?:string|null;version_id?:string;version_revision?:string;photo_ids:number[];destination:string;export_to_subfolder:boolean;subfolder_name:string;naming_template:string;max_size:number|null;format:string;quality?:number;metadata_fields?:string[];reveal_after_export?:boolean}
interface EditorExportPreflight {error?:string}
interface EditorMenuItem {label?:string;separator?:boolean;disabled?:boolean;disabledHint?:string;onClick?:()=>unknown}
// The shared globals the page's shared.js reads: the navbar's bridge
// (navbar-globals.js), vireo-utils.js, tauri-bridge.js and the classic helper
// scripts the template loads before the page.
interface EditorEditNav {getInatDraft(id:number):EditorRecipe|null;getList():number[];getLastPhoto():number|null;setList(ids:number[],current:number|null|undefined):void;setLastPhoto(id:number):void;setCopiedRecipe(recipe:EditorRecipe,metadata:{source:string|null;at:number;unsaved?:boolean}):Promise<void>}
interface EditorFolderBrowser {sequence:number;open(mode:string,options?:{skipInitialBrowse:boolean}):void}
interface EditorFolderBrowserOptions {overlayId:string;defaultMode:string;modes:Record<string,{title:string;multiple:boolean;showCounts:boolean;startPath:()=>string;onSelect:(path:string)=>void}>}
interface Window {
  safeFetch<T>(url:string,options?:RequestInit,feedback?:{toast?:boolean}):Promise<T>;
  showToast?(message:string,kind?:string):void;
  openContextMenu?(event:MouseEvent,items:EditorMenuItem[]):void;
  renderHistoryControls?():void;
  doUndo():void;
  doRedo():void;
  submitToInat?(id:number):void;
  vireoEditNav?:EditorEditNav;
  vireoRefreshEditRecipeCache?(updates:Record<string,EditorRecipe|null>):void;
  vireoRefreshNavigationHrefs?():void;
  isVireoDesktop?():boolean;
  pickDirectory?(title:string,options:{defaultPath?:string}):Promise<string|string[]|null>;
  VireoViewPreferences:{read(key:string):string|null;write(key:string,value:string):void};
  VireoBatchEdits:{fields():Promise<{path:string}[]>;selectFields(options:{title:string;fields?:string[];available?:string[];action?:string;hint?:string}):Promise<string[]|null>;copy(photoId:number,recipe:EditorRecipe):Promise<void>};
  VireoExportPresets:{applyBuiltin(preset:string):void;markCustom():void;selectedSavedName():string|null; modalOpened(previous?:import('../../vireo/static/export-history/panel.js').ExportRecord):void;subfolderName():string;previewName(template:string,photo:EditorPhoto):string;init(options:unknown):void};
  VireoExportCollisions:{schedule():void;reset():void;cancelPending():void;acknowledged(preflight:EditorExportPreflight):boolean;init(options:unknown):void};
  VireoExportJob:{watch(jobId:string):void};
  VireoFolderBrowser:new(options:EditorFolderBrowserOptions)=>EditorFolderBrowser;
  // The page-hook registry (types/page-hooks.d.ts) and the in-page dialogs.
  Vireo:VireoPageHookRegistry & VireoInPageDialogs;
}
interface DocumentEventMap {'vireo:edit-history-busy':CustomEvent<{busy:boolean}>}

type EditorPointColorKey = 'hue_range'|'saturation_range'|'luminance_range'|'hue'|'saturation'|'luminance';
type EditorPointColor = {sample:[number,number,number]} & Partial<Record<EditorPointColorKey,number>>;
interface EditorHistorySnapshot {recipe:EditorRecipe;cropAspect:number|null;cropEditing:boolean;localStale:boolean}
interface EditorHistoryGesture {pointerId:number;undoBefore?:EditorHistorySnapshot[];redoBefore?:EditorHistorySnapshot[]}
