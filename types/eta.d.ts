interface VireoJobEta {seconds: number; range?: [number, number]; step?: string; overall?: [number, number]}
interface VireoEtaProgress {
  job_eta?: VireoJobEta | null;
  scan_eta?: {seconds: number; final_phase?: boolean} | null;
  eta_state?: string;
  eta_seconds?: number;
  eta_phase?: string;
}

interface Window {
  VireoEta: {
    estimatedDuration(seconds: number): string;
    estimateRange(bounds: [number, number]): string;
    phaseEstimate(data: VireoEtaProgress): string;
    estimateSuffix(data: VireoEtaProgress): string;
  };
}
