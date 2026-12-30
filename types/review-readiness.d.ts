interface Window {
  VireoReviewReadiness: {
    readOptions(): RequestInit;
    missing(): Promise<{state: string; total_photos?: number}>;
    show(host: HTMLElement, readiness: {state: string} | null, error?: unknown): void;
  };
}
