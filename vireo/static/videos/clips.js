// What a page needs to show clips without the Manage videos dialog.

/** @typedef {{id: number, species: string, seconds: number}} Sighting */
/** @typedef {{id: number, name: string, path: string, version: string, duration?: number, captured?: string, timestamp?: string | null, location?: string, width?: number, height?: number, codec?: string, fps?: number, flag: string, rating: number, keywords: string[], sightings?: Sighting[], warning?: string}} Clip */

/** @param {number | undefined} seconds */
export function clipDuration(seconds) {
  if (!seconds) return '';
  return Math.floor(seconds / 60) + ':' + String(Math.floor(seconds % 60)).padStart(2, '0');
}
