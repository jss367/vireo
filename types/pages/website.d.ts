/// <reference path="../eta.d.ts" />
// Website publishing and shared browser APIs.
interface WebsitePhoto {id:number;filename:string;flag?:string;is_species_representative?:boolean}
interface WebsitePublishOptions {species_preset?:string;selection_token?:string;auto_prepare:boolean;include_map:boolean;family_home:boolean;cover_id:number|null;front_page_collection:number|null;cover_choices?:boolean;include_life_list:boolean;photos_per_species:number;include_highlights:boolean;limit_per_bucket:number;include_locations:boolean;include_pages:boolean;site_title:string;max_size:string;destination?:string}
interface WorkspaceExportPreview {source_token?:string;
  photo_count: number; album_count: number; gps_count: number; estimated_jpeg_bytes: number; unknown_dimensions: number;
}
interface WebsitePublishPreflight {selection_token?:string;unmeasured?:string[];front_page?:{name:string;shown:number;left_out:number};label_checks?:{changed:string[];kept:string[]};source_token?:string;source_name?:string;source_count?:number;preparation?:{ready?:number;pending?:number;review?:number;without_edits:number;unresolved?:number;candidates?:number};gps_count:number;mapped_photos?:number;covers?:(WebsitePhoto & {species:string})[];life_list_species:number;checklist_photos?:number;gallery_photos?:number;highlight_buckets:number;unidentified_photos?:number;image_count:number;data_file_count:number;page_count?:number}
interface WebsitePreparation {reused?:number;measurements_reused?:number;edits:string[];compared:number;eyes:number;inspected:number;unmeasured:number;measurement_note?:string;automatic_edits:number;automatic_crops:number;changed:string[];review:string[]}
interface WebsiteLabelChecks {changed:string[];kept:string[]}
interface WebsitePublishResult {camera_jpeg_count?:number;reused_images?:number;updated_photos?:string[];preparation?:WebsitePreparation;label_checks?:WebsiteLabelChecks;destination?:string;data_files?:string[];photo_count?:number;exported_images?:number;pages?:string[];index_file?:string|null;errors?:string[]}
interface WebsitePublishDone {status:string;errors?:string[];error?:string|null;result?:WebsitePublishResult|null}
interface WebsitePublishProgress extends VireoEtaProgress {
  phase?: string; current?: number; total?: number;
  checked?: number; reused?: number; skipped?: number; phase_total?: number;
}
interface WebsiteJobStreamCallbacks {onComplete:(done:unknown)=>void;onProgress?:(progress:unknown)=>void;onError?:()=>void;quietError?:boolean}
declare class VireoFolderBrowser {constructor(options:{overlayId:string;defaultMode:string;modes:Record<string,{title:string;multiple:boolean;showCounts:boolean;startPath:()=>string;onSelect:(path:string)=>void}>});sequence:number;open(mode:string,options?:{skipInitialBrowse:boolean}):void}
// What a publish would have to measure, and the Process stages that do it.
interface WebsiteContenders {photo_ids:number[];species:number;no_animal:string[];offline:string[];process:Record<string,unknown>}
interface WebsiteProcessPlan {run:Record<string,unknown>;time_hint?:string|null}
interface Window {
  formatJobType?(type:string):string;
  photoThumbnailUrl(photo:WebsitePhoto|null|undefined):string;
  showToast?(message:string,kind?:string):void;
  safeFetch<T>(url:string,options?:RequestInit,feedback?:{toast?:boolean}):Promise<T>;
  safeEventSource?(url:string,callbacks:WebsiteJobStreamCallbacks):unknown;
  isVireoDesktop?():boolean;
  pickDirectory?(title:string,options:{defaultPath?:string}):Promise<string|string[]|null>;
  VireoFolderBrowser:typeof VireoFolderBrowser;
}
