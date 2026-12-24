interface Window {
  formatBytes(value:number):string;
  vireoEditNav?: {setList(ids:number[], current:number):void};
  _vireoShortcuts?: {browse?: Record<string, string>};
  _vireoNativeMenuPhotoIdsOverride?: number[] | null;
  vireoShortcutDefaults(context:string): Record<string,string>;
  matchesShortcut(event:KeyboardEvent, shortcut:string): boolean;
  doUndo(): Promise<unknown>;
  doRedo(): Promise<unknown>;
  pickDirectory?(title:string,options:{defaultPath?:string}):Promise<string|string[]|null>;
  Vireo: VireoPageHookRegistry & {api:{searchLaneHeaders(lane:string, sequence:number):Record<string,string>}};
  VireoViewPreferences: {
    read(key: string): string | null;
    write(key: string, value: string): void;
  };
}

interface LibraryComparison {
  open(ids: number[]): Promise<void> | void;
  close(): void;
  step(delta: number): void;
  isOpen(): boolean;
}

interface Window {
  openContextMenu(event: MouseEvent, items: PhotoMenuItem[]): void;
  VireoBrowseCompare: {
    create(options: {
      findPhoto(id: number): null;
      fetch(url: string): Promise<unknown>;
      showToast(message: string): void;
    }): LibraryComparison;
    bindControls(document: Document, getCompare: () => LibraryComparison): void;
  };
}
