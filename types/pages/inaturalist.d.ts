/// <reference path="../eta.d.ts" />
/// <reference path="../photo-menu.d.ts" />
interface CandidatePhoto {id: number; filename: string; timestamp?: string; location_name?: string}
interface Window {
  openContextMenu(event: MouseEvent, items: PhotoMenuItem[]): void;
  photoThumbnailUrl(photo: CandidatePhoto): string;
  openLightbox(id: number, filename: string, photos: CandidatePhoto[]): void;
  openExternalLink(event: MouseEvent, url: string): void;
  safeFetch<T>(url: string, options?: RequestInit, feedback?: {toast:boolean}): Promise<T>;
  safeEventSource(url:string, callbacks: {
    onProgress(progress:VireoEtaProgress & {current:number;total:number}):void;
    onComplete(done:{status:string;error?:string;result?:{photo_id?:number;publication_token?:string;errors?:string[];
      preparation?:{compared:number;unmeasured:number;measurement_note?:string}}}):void;
    onError():void; quietError:boolean;
  }):unknown;
  submitToInat(id: number, comparison: {login: string; name: string; id: number; additionalPhotoIds?: number[]; preparation?:string; note?:string}): Promise<unknown>;
}
