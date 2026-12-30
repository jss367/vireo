interface AuditReportIndex {
  active: string | null; review: string | null; name: string;
  reports: Record<string, {job_id:string; ran_at:string; problem_count:number; version:number|null; superseded?:boolean}>;
}

interface GpsPoint {latitude: number; longitude: number}
interface GpsMove {
  folder_id: number; folder: string; camera: string; before: string; after: string;
  distance: number; seconds: number; original: GpsPoint; suggested: GpsPoint; reviewed: boolean;
}
interface GpsJump extends GpsMove {
  kind: 'jump'; ids?: [number, number];
}
interface GpsCorrection {
  folder_id: number; folder: string; key: string; ids: number[]; first: string; last: string;
  suggested: GpsPoint; reviewed: boolean; conflict: boolean;
}
interface GpsExcursion extends GpsMove, GpsCorrection {
  kind: 'excursion'; neighbor: string; back: number; return_seconds: number;
  // Set when the rest of an outing on foot is the evidence.
  speed_kmh?: number; repeats?: string | null;
  // Older reports only saved the neighboring position chosen for the correction.
  before_id?: number; after_id?: number;
  filenames?: string[]; before_point?: GpsPoint; after_point?: GpsPoint;
}
interface SavedGpsCorrection extends GpsCorrection {kind: 'saved'}
type GpsFinding = GpsJump | GpsExcursion | SavedGpsCorrection;
