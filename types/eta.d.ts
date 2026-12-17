interface VireoEtaProgress {job_eta?: {seconds: number} | null; eta_state?: string; eta_seconds?: number; eta_phase?: string}

interface Window {
  VireoEta: {
    estimatedDuration(seconds: number): string;
    estimateRange(bounds: [number, number]): string;
    phaseEstimate(data: VireoEtaProgress): string;
    estimateSuffix(data: VireoEtaProgress): string;
  };
}
