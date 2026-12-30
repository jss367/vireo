// GPS jumps and reversible catalog corrections.
import { byId, postAuditAction, showCheckResult } from './helpers.js';
import { startAudit } from './jobs.js';

/** @param {GpsPoint} p */
function coordinates(p) {
  return p.latitude.toFixed(6) + ', ' + p.longitude.toFixed(6);
}

/** @param {GpsCorrection} f */
function repairButton(f) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'btn';
  button.disabled = f.conflict;
  button.textContent = f.conflict ? 'Conflicting GPS review' : f.key.startsWith('pin:') ? 'Remove manual pin'
    : f.key.startsWith('gpx:') ? 'Remove GPX coordinates' : f.reviewed ? 'Restore camera GPS' : 'Use suggested location';
  button.addEventListener('click', async () => {
    button.disabled = true;
    try {
      await postAuditAction('/api/audit/gps-jumps', {key:f.key, folder_id:f.folder_id, action:f.reviewed ? 'restore' : 'apply'});
      await startAudit('gps');
    } finally {
      button.disabled = f.conflict;
    }
  });
  return button;
}

/** @param {SavedGpsCorrection} f */
function savedDescription(f) {
  if (f.key.startsWith('pin:')) return 'Manual map pin at ' + coordinates(f.suggested) +
    '. Remove this pin from the listed photos or edit individual pins in Browse.';
  if (f.key.startsWith('gpx:')) return 'These photos were geotagged from a GPX track. ' +
    'Remove this import to restore their previous catalog locations.';
  return 'The original sequence has changed. Saved catalog correction: ' + coordinates(f.suggested);
}

/** @param {GpsExcursion} f */
function walkEvidence(f) {
  if (f.repeats) return 'Same spot as the flagged position at ' + f.repeats + ', away from the photos on both sides. ';
  return f.speed_kmh == null ? '' : 'Moving that far between GPS readings would take about ' + f.speed_kmh +
    ' km/h, leaving out time spent shooting. The photos around it fit a walk. ';
}

/** @param {GpsFinding} f @param {number} index @param {string} jobId */
function findingRow(f, index, jobId) {
  const row = document.createElement('section');
  row.className = 'clock-finding';
  const title = document.createElement('strong');
  title.textContent = f.kind === 'jump' ? f.before + ' – ' + f.after + ' · ' + f.camera :
    f.first + ' – ' + f.last + ' (' + f.ids.length + (f.ids.length === 1 ? ' photo' : ' photos') + ') · ' +
      (f.kind === 'saved' ? f.folder : f.camera);
  const evidence = document.createElement('p');
  row.append(title, evidence);
  if (f.kind === 'saved') {
    evidence.textContent = savedDescription(f);
    row.append(repairButton(f));
    return row;
  }
  evidence.textContent = f.folder + ' · ' + f.distance + ' m in ' + f.seconds + ' s' +
    (f.kind === 'jump' ? '. No return was recorded, so there is no suggested correction.' :
      ' from ' + f.before + ', then ' + f.back + ' m back in ' + f.return_seconds + ' s by ' + f.after + '. ' + walkEvidence(f) +
      (f.reviewed ? 'Using the location of ' : 'Suggested location from ') + f.neighbor + '.');
  const details = document.createElement('details');
  const summary = document.createElement('summary');
  summary.textContent = 'Coordinates';
  details.append(summary, (f.kind === 'jump' ? 'Before ' : 'Recorded ') + coordinates(f.original) +
    (f.kind === 'jump' ? ' · After ' : f.reviewed ? ' · Using ' : ' · Suggested ') + coordinates(f.suggested));
  const url = new URL('/map', location.origin);
  url.search = location.search;
  url.searchParams.set('gps_job', jobId);
  url.searchParams.set('jump', String(index));
  const link = document.createElement('a');
  link.className = 'btn btn-primary';
  link.href = url.href;
  link.textContent = 'Review on map';
  row.append(details, link);
  if (f.kind === 'excursion') row.append(repairButton(f));
  return row;
}

/** @param {GpsFinding[]} findings @param {string} jobId */
export function showGpsReport(findings, jobId) {
  const count = findings.filter(f => !f.reviewed).length;
  byId('gpsBadge').textContent = String(count);
  byId('gpsContent').replaceChildren(...findings.map((f, index) => findingRow(f, index, jobId)));
  showCheckResult(byId('gpsStatus'), count, count === 1 ? 'sequence to review' : 'sequences to review', 'No unresolved GPS excursions found');
}
