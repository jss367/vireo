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
// Photos that repeat a position the camera received long before they were taken.
interface GpsStuck extends Omit<GpsCorrection, 'suggested'> {
  kind: 'stuck'; camera: string; filenames: string[]; original: GpsPoint;
  // Capture-clock times of the reading and of the first and last photo.
  measured: string; start: string; end: string; first_age: number; last_age: number;
  // The next different position the camera recorded, if any.
  after: string | null; after_id: number | null; after_point: GpsPoint | null; after_distance: number | null;
  // The location in use once the user has chosen one.
  suggested: GpsPoint | null;
}
interface GpsPlace {id: number; name: string; photos: number; latitude: number | null; longitude: number | null}
interface SavedGpsCorrection extends GpsCorrection {kind: 'saved'}
type GpsFinding = GpsJump | GpsExcursion | GpsStuck | SavedGpsCorrection;
