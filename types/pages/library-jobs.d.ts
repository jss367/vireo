interface Window {
  VireoExportPresets: {
    modalOpened(previous?: Record<string, any>, preferred?: string): Promise<void>;
    selectedSavedName(): string | null;
    applyBuiltin(preset: string): void;
    collectSettings(): Record<string, any>;
    applySettings(settings: Record<string, any>, persist?:boolean): void;
    markCustom(): void;
  };
}

interface Window {
  safeEventSource(url:string, callbacks:{
    onComplete:(result:{status?:string; errors?:string[]; result?:Record<string,unknown>})=>void;
    onError:()=>void;
  }):unknown;
}

interface LibraryMenuItem {
  children?: LibraryMenuItem[];
}
interface Window {
  VireoReleaseOriginals: {
    isRunning():boolean;
    release(scope:{photo_ids:number[]; preparation_token:string}|{folder_id:number}, description:string):Promise<void>;
  };
}
