interface Window {
  vireoEditNav?: {setList(ids:number[], current:number):void};
  pickDirectory?(title:string,options:{defaultPath?:string}):Promise<string|string[]|null>;
  Vireo: VireoPageHookRegistry;
  VireoViewPreferences: {
    read(key: string): string | null;
    write(key: string, value: string): void;
  };
}
