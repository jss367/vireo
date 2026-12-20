// Shared lightbox sidebar. The photo on screen owns the contents. The viewer
// owns the layout, so changing photos never opens or closes a section.
import { safeFetch, showToast } from '../navbar-shared-helpers.js';
import { lbState } from './shared-state.js';
import { _lbGuardReadOnly, _lbPhotoDataByPhoto, vireoLightboxSession, vireoLightboxViewport } from './state.js';
import {
  _lbPersistBool, _lbPhotoEyePoint, _lbSourceOverlaysAvailable, _lbStoredBool,
  lbOverlays, resizeLightboxLayout, toggleLightboxChrome, toggleLightboxTrackEye,
} from './overlays.js';
import { showLightboxMore } from './controls.js';
import { updateLightboxTags } from './open-detail.js';

/** @param {string} id @param {string} value */
function setText(id, value) {
  const element = document.getElementById(id);
  if (element) element.textContent = value;
}

/** @param {LightboxPhoto | undefined} photo */
function renderLocation(photo) {
  const place = photo?.location;
  const path = (place?.parent_chain || []).map(parent => parent.name);
  if (place?.name) path.push(place.name);
  setText('lightboxPlace', path.join(' › '));
  // A reviewed correction without exposed coordinates must not silently
  // fall back to the original EXIF point.
  const reviewed = photo?.location_status === 'reviewed_gps';
  const assigned = photo?.location_status === 'assigned';
  const point = reviewed ? photo.manual_position || photo.gpx_position : assigned ? place : photo;
  const hasPoint = point?.latitude != null && point.longitude != null;
  const source = reviewed ? 'Reviewed GPS' : assigned ? 'Assigned location' : 'EXIF GPS';
  const summary = reviewed || hasPoint ? source : 'No GPS';
  setText('lightboxLocationSummary', place?.name || summary);
  setText('lightboxCoordinates', hasPoint
    ? source + ' · ' + Number(point.latitude).toFixed(5) + ', ' + Number(point.longitude).toFixed(5)
    : reviewed ? source : 'No coordinates recorded');
}

/** @param {LightboxPhoto | undefined} photo */
function renderMetadata(photo) {
  const groups = /** @type {Record<string, unknown>} */ (photo?.metadata || {});
  const exif = /** @type {Record<string, unknown>} */ (groups.EXIF || {});
  const model = photo?.camera_model || exif.Model || groups.Model;
  setText('lightboxCameraName', String(model || (exif.ExposureTime ? '' : 'Camera unknown')));
  setText('lightboxLens', String(exif.LensModel || exif.Lens || ''));
  renderLocation(photo);
  const quality = photo?.quality_score;
  const score = quality == null ? '' : 'Quality ' + Math.round(quality * 100) + '/100';
  setText('lightboxQuality', score);
  const measurements = [score];
  if (photo?.eye_conf != null) measurements.push('Eye score ' + photo.eye_conf.toFixed(2));
  if (photo?.eye_tenengrad != null) measurements.push('Eye sharpness ' + photo.eye_tenengrad.toFixed(1));
  setText('lightboxMeasurements', measurements.filter(Boolean).join(' · ') || 'No analysis available');
}

function inspectEye() {
  const id = vireoLightboxSession.displayedPhotoId();
  if (!id || lbState.visualTransitionPending || !_lbSourceOverlaysAvailable()) return;
  const point = _lbPhotoEyePoint(id, _lbPhotoDataByPhoto[id]);
  if (!point) return;
  const viewport = vireoLightboxViewport;
  viewport.cancelRestore();
  viewport.recomputeNativeZoom();
  viewport.applyView({
    zoom: viewport.nativeZoom() || 1, centerX: point.x, centerY: point.y,
    oneToOne: true, pending1To1: false,
  });
  if (!lbOverlays.trackEyeEnabled) toggleLightboxTrackEye();
  viewport.save(id);
}

/** @param {boolean} [open] */
export function toggleLightboxDetails(open) {
  const sidebar = document.getElementById('lightboxSidebar');
  if (!sidebar) return;
  const visible = open ?? (!lbOverlays.chromeVisible || Boolean(sidebar.hidden));
  if (!lbOverlays.chromeVisible) toggleLightboxChrome();
  if (visible === !sidebar.hidden) return;
  resizeLightboxLayout(() => { sidebar.hidden = !visible; });
  document.getElementById('lightboxDetailsBtn')?.setAttribute('aria-expanded', String(visible));
  _lbPersistBool('vireo.lb.details', visible);
}

function reviewSubject() {
  toggleLightboxDetails(true);
  const section = /** @type {HTMLDetailsElement | null} */ (document.getElementById('lightboxSubjects'));
  if (!section) return;
  section.open = true;
  section.querySelector('summary')?.focus();
  section.scrollIntoView({block: 'nearest'});
}

function bindKeywordEntry() {
  const input = /** @type {HTMLInputElement | null} */ (document.getElementById('lightboxKeyword'));
  if (!input) return;
  document.addEventListener('lightbox:subjectreset', () => {
    input.value = '';
    input.readOnly = false;
  });
  input.form?.addEventListener('submit', async event => {
    event.preventDefault();
    const token = vireoLightboxSession.capture();
    const id = token.photoId;
    const name = input.value.trim();
    if (!id || !name || lbState.visualTransitionPending || _lbGuardReadOnly() || input.readOnly) return;
    input.readOnly = true;
    try {
      await safeFetch('/api/photos/' + id + '/keywords', {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({name}),
      });
      document.dispatchEvent(new CustomEvent('lightbox:keywordadded', {detail: {photoId: id}}));
      if (!vireoLightboxSession.isCurrent(token)) return;
      input.value = '';
      // The server normalizes spelling and can match an existing keyword.
      /** @type {LightboxPhoto} */
      const photo = await safeFetch('/api/photos/' + id);
      if (!vireoLightboxSession.isCurrent(token)) return;
      updateLightboxTags(photo);
      showToast('Keyword added', 'success');
    } catch { /* safeFetch reports the error. */ }
    finally { if (vireoLightboxSession.isCurrent(token)) input.readOnly = false; }
  });
}

export function bindLightboxDetails() {
  const sidebar = document.getElementById('lightboxSidebar');
  const toggle = document.getElementById('lightboxDetailsBtn');
  if (!sidebar || !toggle) return;
  sidebar.hidden = !_lbStoredBool('vireo.lb.details', true);
  toggle.setAttribute('aria-expanded', String(!sidebar.hidden));
  toggle.addEventListener('click', () => toggleLightboxDetails());
  sidebar.querySelectorAll('details').forEach(section => {
    const key = 'vireo.lb.section.' + section.id;
    section.open = _lbStoredBool(key, section.open);
    section.addEventListener('toggle', () => _lbPersistBool(key, section.open));
  });
  document.getElementById('lightboxMore')?.addEventListener('click', showLightboxMore);
  document.getElementById('lightboxShowSpecies')?.addEventListener('click', reviewSubject);
  document.getElementById('lightboxInspectEye')?.addEventListener('click', inspectEye);
  document.getElementById('lightboxSubjectEye')?.addEventListener('click', inspectEye);
  const refresh = () => {
    const id = vireoLightboxSession.displayedPhotoId();
    if (id && id === vireoLightboxSession.requestedPhotoId()) renderMetadata(_lbPhotoDataByPhoto[id]);
  };
  document.addEventListener('lightbox:photochanged', refresh);
  document.addEventListener('lightbox:detailloaded', refresh);
  document.addEventListener('vireo:primary-subject-changed', refresh);
  bindKeywordEntry();
}
