// Read the exact saved report. A regular photo query would substitute catalog
// corrections for camera positions and could filter out the neighboring frames.
import { mapView } from './leaflet-map.js';
import { escapeAttr, escapeHtml, failure, followOperation, leaflet, photoThumbnailUrl, safeFetch } from './shared.js';
import { renderSidebar, setActiveCard } from './sidebar.js';

/** @param {string} id */
function element(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** @param {GpsPoint} point @returns {L.LatLngTuple} */
function position(point) {
  return [point.latitude, point.longitude];
}

/** @param {GpsPoint} a @param {GpsPoint} b */
function same(a, b) {
  return a.latitude === b.latitude && a.longitude === b.longitude;
}

/** @param {string} filename @param {number} [id] */
function photoPopup(filename, id) {
  if (!id) return escapeHtml(filename);
  return '<div class="photo-popup"><img data-if-broken="collapse" alt="" src="' +
    escapeAttr(photoThumbnailUrl({id})) + '"><div class="popup-title">' + escapeHtml(filename) + '</div></div>';
}

/** @param {GpsPoint} point @param {string} role @param {string} label @param {string} popup @param {boolean} [below] */
function pin(point, role, label, popup, below = false) {
  const L = leaflet();
  const icon = L.divIcon({
    className: 'gps-pin gps-' + role + (below ? ' gps-below' : ''), html: '<span>' + escapeHtml(label) + '</span>',
    iconSize: [18, 18], iconAnchor: [9, 9], popupAnchor: [0, -10],
  });
  return L.marker(position(point), {icon}).addTo(mapView()).bindPopup(popup);
}

/** @param {GpsExcursion | GpsJump} f */
function plot(f) {
  const L = leaflet();
  const map = mapView();
  const origin = position(f.original);
  const endpoints = f.kind === 'excursion' && f.before_point && f.after_point
    ? [f.before_point, f.after_point] : [f.suggested];
  const path = endpoints.map(position);
  map.fitBounds([origin, ...path], {padding:[100, 64]});
  // Start both dashes at the recorded point so overlapping legs stay dashed.
  const legs = path.map(end => [origin, end]);
  const line = L.polyline(legs, {color:'#273649', weight:3, dashArray:'7 8'});
  const out = f.distance + ' m in ' + f.seconds + ' s';
  const label = f.kind === 'jump' ? out : 'Out · ' + out + '\nBack · ' + f.back + ' m in ' + f.return_seconds + ' s';
  map.addLayer(line);
  line.bindTooltip(escapeHtml(label), {permanent:true, direction:'center', className:'gps-legs'});
  if (f.kind === 'jump') {
    return [
      pin(f.original, 'before', 'Before', photoPopup(f.before, f.ids?.[0])),
      pin(f.suggested, 'after', 'After', photoPopup(f.after, f.ids?.[1])),
    ];
  }
  // The suggestion is always one of the neighbors. Give it a blue rim
  // instead of hiding a second marker underneath the green point.
  const both = f.before_point && f.after_point && same(f.before_point, f.after_point);
  const fromBefore = f.neighbor === f.before;
  const other = fromBefore ? f.after_point : f.before_point;
  const below = other ? f.suggested.latitude <= other.latitude : f.suggested.latitude < f.original.latitude;
  const before = photoPopup(f.before, f.before_id);
  const after = photoPopup(f.after, f.after_id);
  if (other && !both) {
    pin(other, fromBefore ? 'after' : 'before', fromBefore ? 'After' : 'Before', fromBefore ? after : before, !below);
  }
  const source = both ? 'Before & after' : fromBefore ? 'Before' : 'After';
  const popup = both ? before + after : fromBefore ? before : after;
  pin(f.suggested, 'suggested', (f.reviewed ? 'In use' : 'Suggested') + ' · ' + source, popup, below);
  return [pin(f.original, 'recorded', 'Recorded', photoPopup(f.first, f.ids[0]), f.original.latitude < f.suggested.latitude)];
}

/** @param {GpsExcursion | GpsJump} f @param {L.Marker[]} markers */
function photos(f, markers) {
  const names = f.kind === 'jump' ? [f.before, f.after] : f.filenames;
  const rows = (f.ids || []).map((id, i, ids) => {
    const filename = names?.[i] || (f.kind === 'excursion' && i === 0 ? f.first :
      f.kind === 'excursion' && i === ids.length - 1 ? f.last : 'Photo ' + id);
    return {id, filename, ...(f.kind === 'jump' && i === 1 ? f.suggested : f.original)};
  });
  renderSidebar(rows, photo => {
    setActiveCard(photo.id);
    const marker = markers[f.kind === 'jump' && photo.id === f.ids?.[1] ? 1 : 0];
    marker?.bindPopup(photoPopup(photo.filename || '', photo.id)).openPopup();
  });
}

/** @param {GpsExcursion | GpsJump} f */
function describe(f) {
  const evidence = element('gpsEvidence');
  const details = document.createElement('details');
  const summary = document.createElement('summary');
  summary.textContent = 'Coordinates';
  details.append(summary);
  /** @param {string} role @param {string} label @param {GpsPoint | undefined} point */
  function row(role, label, point) {
    const line = document.createElement('p');
    const dot = document.createElement('span');
    dot.className = 'gps-dot gps-' + role;
    line.append(dot, label);
    evidence.append(line);
    if (point) {
      const item = document.createElement('div');
      item.textContent = label.split(' · ')[0] + ' · ' + point.latitude.toFixed(6) + ', ' + point.longitude.toFixed(6);
      details.append(item);
    }
  }
  const out = f.distance + ' m in ' + f.seconds + ' s';
  row('before', 'Before · ' + f.before, f.kind === 'jump' ? f.original : f.before_point);
  if (f.kind === 'jump') {
    row('after', 'After · ' + f.after, f.suggested);
    evidence.append(out + '. No return was recorded, so there is no suggested correction.');
  } else {
    row('recorded', 'Recorded · ' + (f.first === f.last ? f.first : f.first + ' – ' + f.last), f.original);
    row('after', 'After · ' + f.after, f.after_point);
    evidence.append(out + ' out, then ' + f.back + ' m back in ' + f.return_seconds + ' s.' + (f.repeats
      ? ' Same spot as the flagged position at ' + f.repeats + '.' : f.speed_kmh == null ? ''
      : ' About ' + f.speed_kmh + ' km/h between GPS readings, leaving out time spent shooting. The photos around it fit a walk.'));
    row('suggested', (f.reviewed ? 'In use' : 'Suggested') + ' · ' + f.neighbor, f.suggested);
  }
  evidence.append(details);
  if (!f.ids || (f.kind === 'excursion' && !f.before_point)) {
    evidence.append('Run Check GPS jumps again for all photos and neighboring positions.');
  }
}

/** @param {string} jobId @returns {Promise<GpsFinding[]>} */
function report(jobId) {
  return safeFetch('/api/audit/reports/' + encodeURIComponent(jobId) + '/gps', {}, {toast:false});
}

/** @param {string} jobId @param {string | null} review */
async function checkCurrent(jobId, review) {
  const index = /** @type {AuditReportIndex} */ (await safeFetch('/api/audit/reports', {}, {toast:false}));
  if (index.review !== review || index.reports.gps?.job_id !== jobId) {
    throw new Error('Open the latest GPS Jumps report to make changes.');
  }
  if (index.active) throw new Error('An audit is running. Reopen GPS Jumps when it finishes.');
}

/** @template T @param {string} url @param {object} body @returns {Promise<T>} */
function post(url, body) {
  return safeFetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)}, {toast:false});
}

/** @param {GpsExcursion} f @param {string} jobId @param {string | null} review */
async function enableCorrection(f, jobId, review) {
  if (f.conflict) throw new Error('These photos have a conflicting GPS review.');
  await checkCurrent(jobId, review);
  const action = /** @type {HTMLButtonElement} */ (element('gpsAction'));
  action.textContent = f.reviewed ? 'Restore camera GPS' : 'Use suggested location';
  action.hidden = false;
  action.addEventListener('click', async () => {
    action.disabled = true;
    const message = element('gpsMessage');
    let saved = false;
    try {
      await checkCurrent(jobId, review);
      await post('/api/audit/gps-jumps', {folder_id:f.folder_id, key:f.key, action:f.reviewed ? 'restore' : 'apply'});
      saved = true;
      message.textContent = 'Saved. Refreshing GPS Jumps…';
      const started = /** @type {{job_id:string}} */ (await post('/api/jobs/audit', {check:'gps', review}));
      const job = await followOperation(started.job_id);
      if (job.status !== 'completed') throw failure(job);
      // Reports can change order. Only follow the same evidence into a new report.
      const next = (await report(started.job_id)).findIndex(item => item.kind === 'excursion' && item.key === f.key);
      if (next < 0) throw new Error('The sequence changed. Open the latest GPS Jumps report.');
      const url = new URL(location.href);
      url.searchParams.delete('job');
      url.searchParams.set('gps_job', started.job_id);
      url.searchParams.set('jump', String(next));
      location.replace(url);
    } catch (error) {
      message.textContent = (saved ? 'Saved. Could not refresh GPS Jumps. ' : '') +
        (error instanceof Error ? error.message : String(error));
      action.disabled = saved;
    }
  });
}

/** @param {URLSearchParams} params */
export async function openGpsReview(params) {
  const jobId = params.get('gps_job');
  const index = params.get('jump');
  const back = new URL('/audit#gps', location.origin);
  back.search = params.toString();
  back.searchParams.delete('gps_job');
  back.searchParams.delete('jump');
  element('gpsBack').setAttribute('href', back.href);
  element('gpsReview').hidden = false;
  try {
    if (!jobId || !index || !/^\d+$/.test(index)) throw new Error('Open a GPS jump from Audit.');
    const f = (await report(jobId))[Number(index)];
    if (!f || f.kind === 'saved') throw new Error('This GPS jump is unavailable. Open GPS Jumps again.');
    describe(f);
    photos(f, plot(f));
    element('mapStatus').textContent = f.camera + ' · ' + f.folder;
    if (f.kind === 'excursion') await enableCorrection(f, jobId, params.get('library_review'));
  } catch (error) {
    element('gpsMessage').textContent = error instanceof Error ? error.message : String(error);
    element('mapStatus').textContent = 'GPS jump · Read only';
  }
}
