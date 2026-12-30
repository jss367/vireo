/// <reference path="../loading-status.d.ts" />

declare function exposureSummaryParts(metadata: unknown): string[];
interface Window {
  VireoExportJob:{watch(jobId:string):void};
  safeFetch<T>(url:string, options?:RequestInit):Promise<T>;
  openPanoramaModal(ids:number[], kind:'panorama'|'hdr'|'stack'):void;
  closePanoramaModal():void;
  startPanorama():Promise<void>;
  buildOpenInEditorMenuItems(ids:number[]):PhotoMenuItem[];
  VireoLoadingStatus: VireoLoadingStatusApi;
  VireoPhotoFallback: {settle(image:HTMLImageElement):void};
  formatBytes(value:number):string;
  vireoEditNav?: {
    setList(ids:number[], current:number):void;
    beginCopiedRecipe():Promise<string>;
    setCopiedRecipeIfCurrent(recipe:Record<string,unknown>,meta:Record<string,unknown>,token:string):Promise<boolean>;
    cancelCopiedRecipe(token:string):Promise<boolean>;
    getCopiedRecipe():{recipe:Record<string,unknown>}|null;
  };
  showDeleteDialog(ids:number[], companionCount:number, callback:()=>void):void;
  VireoBatchEdits: {
    open(ids:number[], options?:{requireEditable?:boolean; onApplied?:()=>void}):Promise<void>;
    paste(ids:number[], options?:{requireEditable?:boolean}):Promise<{count:number;skipped?:number[]}|null>;
    resultMessage(result:{count:number;skipped?:number[]}):string;
  };
  _vireoShortcuts?: {browse?: Record<string, string>};
  _vireoNativeMenuPhotoIdsOverride?: number[] | null;
  vireoShortcutDefaults(context:string): Record<string,string>;
  matchesShortcut(event:KeyboardEvent, shortcut:string): boolean;
  formatShortcut(shortcut:string): string;
  doUndo(): Promise<unknown>;
  doRedo(): Promise<unknown>;
  browseForFolder(input: HTMLInputElement, title: string): Promise<void>;
  checkPendingSync(): Promise<unknown>;
  Vireo: VireoPageHookRegistry & VireoInPageDialogs & {api:{searchLaneHeaders(lane:string, sequence:number):Record<string,string>}};
  VireoViewPreferences: {
    read(key: string): string | null;
    write(key: string, value: string): void;
  };
}

/** The Actions menu adds a first line that names its targets. */
interface LibraryMenuItem extends PhotoMenuItem {
  heading?: string;
}

interface LibraryComparison {
  refreshMetadata(id: number): Promise<void>;
  open(ids: number[]): Promise<void> | void;
  close(): void;
  step(delta: number): void;
  isOpen(): boolean;
}

interface Window {
  VireoExportJob:{watch(jobId:string):void};
  openContextMenu(event: MouseEvent | {clientX: number; clientY: number; target: EventTarget}, items: LibraryMenuItem[],
    options?: {onDismiss?: () => void; returnFocus?: HTMLElement}): HTMLElement;
  VireoBrowseCompare: {
    create(options: {
      findPhoto(id: number): null;
      fetch(url: string): Promise<unknown>;
      showToast(message: string): void;
    }): LibraryComparison;
    bindControls(document: Document, getCompare: () => LibraryComparison): void;
  };
}

interface Window {
  VireoExportJob:{watch(jobId:string):void};
  openLightbox(id:number, filename:string, rows:Record<string,any>[], options:{readOnly?:boolean;readOnlyMessage?:string;marksEditable?:boolean;requireEditable?:boolean}):void;
  closeLightbox():void;
  vireoPhotoIsRawJpegPair(photo:Record<string,any>):boolean;
  _vireoPairSource(id:number):string|null;
  vireoThumbnailUrl(photo:Record<string,any>):string;
  vireoRememberPhotoPair(photo:Record<string,any>):void;
  vireoTogglePairSource(id:number):void;
  vireoUpdatePairSourceControls(id:number):void;
  lightboxNav(delta:number):void;
  refreshLightboxCounter():void;
  vireoLightboxSession: {capture():unknown;isCurrent(token:unknown):boolean;requestedPhotoId():number|null;displayedPhotoId():number|null};
  showToast?(message:string,kind?:string):void;
}

interface Window {
  VireoExportJob:{watch(jobId:string):void};
  VIREO_REVEAL_LABEL:string;
  showRevealFeedback(result:unknown):void;
  vireoPendingArchives?:{folder_ids:number[],state:string,source_available?:boolean,error?:string}[];
  vireoLocalFolders?:{
    statusFor(id:number):{state:string}|null;
    busy():boolean;
    jobFor(id:number):{id:string}|null;
    blockingJobFor(id:number):unknown;
    blockingMessage(job:unknown):string;
    stage(id:number):Promise<boolean>;
  };
}
