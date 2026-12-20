interface Window {
  VireoReviewReadiness: {
    readOptions(): RequestInit;
    missing(): Promise<{state: string}>;
    show(host: HTMLElement, readiness: {state: string} | null, error?: unknown): void;
  };
}
