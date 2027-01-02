// Life List API models and contracts of shared scripts loaded by this page.
interface LifePhoto {identity?:string;id:number;filename:string;flag?:string;is_species_representative?:boolean}
interface LifeEncounter {video_id:number;version:string;filename:string;seconds:number;end_seconds:number;timestamp?:string;sighting_count:number}
interface LifeSpecies {video_count?:number;video_encounters?:LifeEncounter[];species:string;ebird_common_name?:string;ebird_split?:string[];taxon_id?:number|null;scientific_name?:string;common_name?:string;photo_count:number;number:number;first_seen?:string;last_seen?:string;locations?:string[];photos:LifePhoto[];best?:LifePhoto;has_more?:boolean;loading_more?:boolean;loaded_count?:number;taxonomic_class?:LifeTaxon;taxon_rank?:string}
interface LifeData {species:LifeSpecies[];meta:{video_count?:number;species_count:number;photo_count:number}}
interface LifeTaxon {id:number;name:string;common_name?:string}
interface LifeNode extends LifeTaxon {rank:string;child_rank?:string;found_children?:number;total_children?:number;children?:LifeNode[];found_species:number;total_species:number;found?:boolean;order?:string;photo?:LifePhoto}
interface LifeCrumb {id:number;name:string;rank:string}
interface LifeCount {found:number;total:number}
interface LifeUncounted {name:string;reason?:string;taxon_rank?:string;photo_count:number;filter_token:string}
interface LifeExplorer {taxonomy_ready?:boolean;classes?:LifeTaxon[];root?:LifeTaxon;nodes?:LifeNode[];summary?:Record<string,LifeCount>;uncounted_identifications?:{scoped_count?:number;workspace_count?:number;scoped?:LifeUncounted[];workspace?:LifeUncounted[]}}
interface LifeRankData {found?:number;total?:number;items?:LifeNode[]}
interface LifeRankView {rank:string;data:LifeRankData;search:string;missingOnly:boolean;showAll:boolean}
interface LifeJobStreamCallbacks {onComplete:(done:unknown)=>void;onProgress?:(progress:unknown)=>void;onError?:()=>void;quietError?:boolean}
interface HTMLElement {_llSummaryWired?:boolean}
interface Window {
  safeFetch<T>(url:string,options?:RequestInit,feedback?:{toast?:boolean}):Promise<T>;
  safeEventSource(url:string,callbacks:LifeJobStreamCallbacks):unknown;
}
