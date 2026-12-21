interface Window {
  Vireo: VireoPageHookRegistry;
  VireoViewPreferences: {
    read(key: string): string | null;
    write(key: string, value: string): void;
  };
}
