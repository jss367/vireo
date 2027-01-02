// The shared globals the page's shared.js reads.
interface Window {
  VIREO_BIRD_NAMES?: 'common' | 'ebird';
  escapeHtml(value:unknown):string;
  escapeAttr(value:unknown):string;
  photoThumbnailUrl(photo:LifePhoto|null|undefined):string;
  showToast?(message:string,kind?:string):void;
  openLightbox?(id:number,filename:string,photos:LifePhoto[]):void;
  VireoViewPreferences:{restoreAll(element:HTMLElement|null):void};
  VireoTextSearch:{readOptions(prefix:string):{caseSensitive?:boolean;wholeWord?:boolean;regex?:boolean};matchesFields(fields:string[],query:string,options?:{caseSensitive?:boolean;wholeWord?:boolean;regex?:boolean}):boolean;toggle(prefix:string,option:string,callback:()=>unknown):void};
  vireoLightboxSession:{requestedPhotoId():number|null};
  Vireo:VireoPageHookRegistry;
}
interface DocumentEventMap {'lightbox:photochanged':CustomEvent<{photoId?:number}>;'lightbox:navigationboundary':CustomEvent<{delta?:number;photoId?:number}>;'lightbox:flagchanged':CustomEvent<{previousFlag?:string;flag?:string}>;'lightbox:closed':CustomEvent<void>;'lifelist:changed':CustomEvent<unknown>}
