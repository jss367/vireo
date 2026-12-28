/// <reference path="../eta.d.ts" />
/// <reference path="../photo-menu.d.ts" />
interface CandidatePhoto {id: number; filename: string; timestamp?: string; location_name?: string}
interface PreparedSpecies {
  state: 'ready' | 'review' | 'changed' | 'new'; count?: number; reason?: string; primary?: number; inat?: number;
  alternative?: number;
  /** Why a review row needs the photographer; `retry` is false when a rerun would give the same answer. */
  problem?: string; retry?: boolean;
  photos?: (CandidatePhoto & {token?: string})[];
}
interface Window {
  timeAgo(iso: string | null | undefined): string;
  closeInatModal(): void;
  openContextMenu(event: MouseEvent, items: PhotoMenuItem[]): void;
  photoThumbnailUrl(photo: CandidatePhoto): string;
  openLightbox(id: number, filename: string, photos: CandidatePhoto[]): void;
  openExternalLink(event: MouseEvent, url: string): void;
  safeFetch<T>(url: string, options?: RequestInit, feedback?: {toast:boolean}): Promise<T>;
  safeEventSource(url:string, callbacks: {
    onProgress(progress:VireoEtaProgress & {current:number;total:number;current_file?:string;taxon_id?:number;
      recommendation?:PreparedSpecies;photos_checked?:number;photo_count?:number}):void;
    onComplete(done:{status:string;error?:string;errors?:string[];result?:{photo_id?:number;publication_token?:string;errors?:string[];
      summary?:string;failed?:number;
      recommendation?:PreparedSpecies; preparation?:{compared:number;measurements_reused?:number;unmeasured:number;measurement_note?:string}}}):void;
    onError():void; quietError:boolean;
  }):unknown;
  submitToInat(id: number, comparison: {login: string; name: string; id: number; additionalPhotoIds?: number[]; trip?:string; source?:Record<string,unknown>; preparation?:string; note?:string}): Promise<unknown>;
}
