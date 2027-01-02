/* Per-detection suggestions are previews. Only explicit Use actions edit a photo. */
import { LightboxIdentification } from './lightbox/identification.js';
import { searchSubjects } from './lightbox/subject-search.js';
import { openSubjectBox } from './lightbox/subject-box.js';
import { lbState } from './lightbox/shared-state.js';
import { _lbGuardReadOnly, _lbPhotoDataByPhoto, vireoLightboxSession } from './lightbox/state.js';
import {
  _lbEditWritePending, _lbMarkEditRecipeWrite,
  _lbReloadCurrentRenderAfterEdit, _lbRememberEditRecipe, _lbSetEditBusy,
  _lbTransformBoxByRecipe, _vireoBumpRenderVersion,
  vireoRefreshPhotoRenders,
} from './lightbox/edits.js';
import {
  _lbLoadDetections, _lbLoadMaskVariants, _lbRenderEyeCrosshair, _lbResetMaskOverlay,
} from './lightbox/overlays.js';
import { safeFetch, showToast } from './navbar-shared-helpers.js';

(function () {
  'use strict';
  /** @type {NavSubjectData | null} */ let data = null;
  let generation = 0;
  let busy = false;
  const panel = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjects'));
  if (!panel) return;
  const tools = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectTools'));
  const list = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectList'));
  const rejectedList = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectRejected'));
  const partsList = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectParts'));
  const unkeptList = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectUnkept'));
  const details = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectDetails'));
  const status = /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectStatus'));
  const corrected = /** @type {HTMLInputElement} */ (document.getElementById('lightboxSubjectCorrected'));
  const automatic = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectAutomatic'));
  const cropButton = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectUseCrop'));
  const analyzeButton = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectAnalyze'));
  const burstButton = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectBurst'));
  const searchButton = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectSearch'));
  const drawButton = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectDraw'));
  const retryButton = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectRetry'));
  const exposureButton = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxSubjectUseExposure'));

  const identity = new LightboxIdentification(value => {
    busy = value;
    if (data) render();
  }, load);

  function primary() { return data && data.subjects.find(s => s.is_primary); }
  /** @param {NavSubject} subject @param {boolean} correction */
  function previewUrl(subject, correction) {
    return '/photos/' + data?.photo_id + '/crop?detection_id=' + subject.id
      + (correction ? '&suggested=1' : '') + '&v=' + encodeURIComponent((subject.revision || '') + (subject.analysis?.source_key || 'pending'));
  }
  /** @param {NavSubject} subject @param {number} index @param {boolean} readOnly @param {string | null} readOnlyTitle */
  function subjectCard(subject, index, readOnly, readOnlyTitle) {
    const item = document.createElement('div');
    item.className = 'lb-subject-item';
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'lb-subject-card';
    button.setAttribute('aria-pressed', String(subject.is_primary));
    button.disabled = busy || readOnly;
    const img = document.createElement('img');
    img.src = previewUrl(subject, false);
    img.alt = 'Subject ' + (index + 1);
    const caption = document.createElement('span');
    caption.textContent = subject.predictions[0]?.species || 'Subject ' + (index + 1);
    button.append(img, caption);
    // A caption naming a species a nearby-species list chose says so.
    const pick = subject.predictions[0]?.location_pick;
    button.title = (readOnlyTitle || (subject.is_primary ? 'Primary: ' : 'Make primary: ') + caption.textContent)
      + (pick ? '. By location: ' + pick : '');
    button.onclick = () => choose(subject.id);
    // Rejecting says the box holds no animal: it leaves review, species
    // evidence and grouping everywhere, and the next box becomes primary.
    const reject = document.createElement('button');
    reject.type = 'button';
    reject.className = 'lb-subject-reject';
    reject.textContent = 'Not an animal';
    reject.title = readOnlyTitle || 'Reject this region as background (one Undo step)';
    reject.disabled = busy || readOnly;
    reject.onclick = () => setVerdict(subject.id, 'not_animal');
    item.append(button, reject);
    appendEditButton(item, subject, readOnly);
    return item;
  }
  /** @param {HTMLElement} item @param {NavSubject} subject @param {boolean} readOnly */
  function appendEditButton(item, subject, readOnly) {
    if (subject.revision) {
      const edit = document.createElement('button');
      edit.type = 'button';
      edit.textContent = 'Edit box';
      edit.disabled = busy || readOnly;
      edit.onclick = () => draw(subject);
      item.append(edit);
    }
  }
  /** @param {NavSubject} region @param {number} index @param {boolean} readOnly @param {string | null} readOnlyTitle */
  function rejectedCard(region, index, readOnly, readOnlyTitle) {
    const item = document.createElement('div');
    item.className = 'lb-subject-item';
    const img = document.createElement('img');
    img.src = previewUrl(region, false);
    img.alt = 'Rejected region ' + (index + 1);
    const caption = document.createElement('span');
    caption.textContent = region.predictions[0]?.species ? 'was ' + region.predictions[0].species : 'Rejected region ' + (index + 1);
    const restore = document.createElement('button');
    restore.type = 'button';
    restore.className = 'lb-subject-restore';
    restore.textContent = 'Restore';
    restore.title = readOnlyTitle || 'Retain this region as a subject again';
    restore.disabled = busy || readOnly;
    restore.onclick = () => setVerdict(region.id, null);
    item.append(img, caption, restore);
    appendEditButton(item, region, readOnly);
    return item;
  }
  // A region the detector labeled person or vehicle is not a subject. The
  // detector gives some animals those labels, so each is shown with what a
  // classifier made of it and one button to keep it as an animal.
  /** @param {NavUnkeptRegion} region @param {boolean} readOnly @param {string | null} readOnlyTitle */
  function unkeptCard(region, readOnly, readOnlyTitle) {
    const item = document.createElement('div');
    item.className = 'lb-subject-item';
    const img = document.createElement('img');
    img.src = '/photos/' + data?.photo_id + '/crop?detection_id=' + region.id + '&v=unkept';
    img.alt = 'Region the detector labeled ' + region.category;
    const caption = document.createElement('span');
    caption.textContent = region.category + ' · ' + Math.round(region.detector_confidence * 100) + '% · '
      + (region.checked_by ? region.checked_by + ' recognized no animal' : 'not checked for an animal');
    const keep = document.createElement('button');
    keep.type = 'button';
    keep.className = 'lb-subject-keep';
    keep.textContent = 'This is an animal';
    keep.title = readOnlyTitle || 'Keep this region as an animal subject (one Undo step). It needs a Process run to be identified.';
    keep.disabled = busy || readOnly;
    keep.onclick = () => setVerdict(region.id, 'animal');
    item.append(img, caption, keep);
    return item;
  }
  /** @param {boolean} readOnly @param {string | null} readOnlyTitle */
  function renderUnkept(readOnly, readOnlyTitle) {
    const regions = data?.person_vehicle_regions || [];
    if (!regions.length) return;
    const heading = document.createElement('p');
    heading.className = 'lb-subject-rejected-heading';
    heading.textContent = 'The detector labeled these regions person or vehicle, so they are not subjects:';
    unkeptList.append(heading);
    regions.forEach(region => unkeptList.append(unkeptCard(region, readOnly, readOnlyTitle)));
  }
  /** Disable every primary-subject control while the photo has no retained subject. */
  // Where the primary region came from. A region the detector labeled
  // person or vehicle is a subject only because the classifier recognized an
  // animal in it or the reviewer said it holds one, and says so.
  /** @param {NavSubject} subject */
  function regionOrigin(subject) {
    if (subject.evidence_basis === 'reviewer_box') return 'Reviewer-selected region · ';
    if (subject.faint_reason) return subject.faint_reason + ' · ';
    if (subject.detector_category) {
      return 'Detector region labeled ' + subject.detector_category
        + (subject.kept_by === 'reviewer' ? ', kept because you marked it as an animal · '
          : ', kept because the classifier recognized an animal · ');
    }
    return 'Localized detector region · ';
  }
  /** A photo with no retained subject: say why, and what the reviewer can do. */
  /** @param {NavSubjectData} current */
  function renderWithoutSubjects(current) {
    analyzeButton.hidden = true;
    automatic.disabled = corrected.disabled = cropButton.disabled = exposureButton.disabled = true;
    const names = (current.full_image_predictions || []).map(p => p.species).join(', ');
    status.textContent = (current.rejected.length ? 'Every detected region was rejected as not an animal. Restore one to review it again. ' : '')
      + (current.person_vehicle_regions?.length ? 'The detector found only a person or vehicle here. If one of those regions holds an animal, choose "This is an animal". ' : '')
      + 'No localized subject region. '
      + (names ? 'Full-image classification only: ' + names + '. ' : '')
      + (current.selection_explanation ? current.selection_explanation + ' ' : '')
      + 'Draw a subject box to measure the visible animal.';
  }
  /** @param {NavSubjectData} current @param {boolean} readOnly */
  function renderParts(current, readOnly) {
    if (!current.probable_parts?.length) return;
    const heading = document.createElement('p');
    heading.className = 'lb-subject-rejected-heading';
    heading.textContent = 'Likely part of a larger animal. Make a crop primary to treat it as a separate subject.';
    partsList.append(heading);
    for (const part of current.probable_parts) {
      const item = document.createElement('div');
      item.className = 'lb-subject-item';
      const img = document.createElement('img');
      img.src = '/photos/' + current.photo_id + '/crop?detection_id=' + part.id;
      img.alt = 'Possible detail of another subject';
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'lb-subject-keep';
      button.textContent = 'Make primary';
      button.disabled = busy || readOnly;
      button.onclick = () => choose(part.id);
      item.append(img, button);
      partsList.append(item);
    }
  }
  // A Process run supplies a newly kept subject's species, mask and quality.
  function processPendingNote() {
    const pending = document.createElement('p');
    pending.textContent = 'Not identified yet. Run Process on this photo to identify this region and measure its mask and quality.';
    return pending;
  }
  function renderWithoutPrimary() {
    status.textContent = data?.selection_explanation || '';
    analyzeButton.hidden = true;
    automatic.disabled = true;
    corrected.disabled = true;
    cropButton.disabled = true;
    exposureButton.disabled = true;
  }
  function render() {
    list.replaceChildren();
    details.replaceChildren();
    rejectedList.replaceChildren();
    partsList.replaceChildren();
    unkeptList.replaceChildren();
    panel.hidden = !data;
    if (panel.hidden || !data) return;
    // Scoped Pipeline Review views open the lightbox with _lbReadOnly to
    // freeze mutating writes. Every subject control here reaches a
    // PUT/POST — subject cards and "Choose automatically" invoke
    // sync_primary which can clear mask/embedding/eye state, "Analyze
    // subjects" enqueues a job that writes detection_subjects and can
    // change the primary, and Use crop / Use exposure PUT the edit
    // recipe — so they all must honor _lbReadOnly.
    const readOnly = typeof lbState.readOnly !== 'undefined' && lbState.readOnly;
    const readOnlyTitle = readOnly && typeof lbState.readOnlyMessage === 'string' ? lbState.readOnlyMessage : null;
    /** @type {HTMLElement} */ (document.getElementById('lightboxSubjectSummary')).textContent = 'Subjects (' + data.subjects.length + ')'
      + (data.rejected.length ? ' · ' + data.rejected.length + ' rejected' : '')
      + (data.person_vehicle_regions?.length ? ' · ' + data.person_vehicle_regions.length + ' person/vehicle' : '');
    const subject = primary();
    identity.render(data, busy, subject ? previewUrl(subject, false) : '');
    drawButton.disabled = searchButton.disabled = busy || readOnly;
    burstButton.disabled = retryButton.disabled = busy || readOnly || !subject;
    if (data.rejected.length) {
      const heading = document.createElement('p');
      heading.className = 'lb-subject-rejected-heading';
      heading.textContent = 'Rejected as not an animal (not used as evidence):';
      rejectedList.append(heading);
      data.rejected.forEach((region, index) => rejectedList.append(rejectedCard(region, index, readOnly, readOnlyTitle)));
    }
    renderUnkept(readOnly, readOnlyTitle);
    renderParts(data, readOnly);
    if (!data.subjects.length) {
      renderWithoutSubjects(data);
      return;
    }
    // Stable spatial order keeps thumbnails from jumping when primary changes.
    data.subjects.slice().sort((a, b) => a.box_x - b.box_x || a.box_y - b.box_y || a.id - b.id).forEach((subject, index) => {
      list.append(subjectCard(subject, index, readOnly, readOnlyTitle));
    });
    if (!subject) {
      renderWithoutPrimary();
      return;
    }
    const img = document.createElement('img');
    img.className = 'lb-subject-preview';
    img.src = previewUrl(subject, corrected.checked);
    img.alt = 'Suggested crop for the primary subject';
    const description = document.createElement('div');
    const species = document.createElement('strong');
    const prediction = subject.predictions[0];
    species.textContent = regionOrigin(subject) + (prediction ? prediction.species + ' · ' + Math.round(prediction.confidence * 100) + '%' : 'Species not predicted');
    const quality = document.createElement('p');
    quality.textContent = subject.analysis ? 'Box quality ' + Math.round(subject.analysis.quality_score * 100) + '/100 · Exposure '
      + (subject.analysis.exposure_ev >= 0 ? '+' : '') + subject.analysis.exposure_ev.toFixed(2) + ' EV' : 'Analyze subjects to compute quality and exposure.';
    quality.title = 'Measured within this box at up to 1024 pixels on the long edge. These are box measurements; mask and eye analysis readiness is separate.';
    const scope = document.createElement('p');
    scope.textContent = 'Box measurements only. Mask and eye analysis readiness is separate.';
    description.append(species, quality, scope);
    if (prediction?.location_pick) {
      // The server's sentence (nearby_species.explain_pick): this species
      // was chosen by location over another model's higher-scored guess.
      const byLocation = document.createElement('p');
      byLocation.className = 'lb-subject-location-pick';
      byLocation.textContent = 'By location: ' + prediction.location_pick;
      description.append(byLocation);
    }
    if (subject.kept_by === 'reviewer' && !prediction) description.append(processPendingNote());
    details.append(img, description);
    if (data.full_image_predictions?.length) {
      const fallback = document.createElement('p');
      fallback.textContent = 'Full-image classification (not localized to this subject): '
        + data.full_image_predictions.map(p => p.species).join(', ');
      details.append(fallback);
    }
    analyzeButton.hidden = data.subjects.every(s => s.analysis);
    analyzeButton.disabled = busy || readOnly;
    automatic.disabled = busy || data.selection === 'automatic' || readOnly;
    corrected.disabled = !subject.analysis;
    cropButton.disabled = busy || !subject.analysis || readOnly;
    exposureButton.disabled = busy || !subject.analysis || readOnly;
    if (readOnlyTitle) {
      analyzeButton.title = readOnlyTitle;
      automatic.title = readOnlyTitle;
      cropButton.title = readOnlyTitle;
      exposureButton.title = readOnlyTitle;
    } else {
      analyzeButton.removeAttribute('title');
      automatic.removeAttribute('title');
      cropButton.removeAttribute('title');
      exposureButton.removeAttribute('title');
    }
    status.textContent = (data.choice_unavailable ? 'Your chosen subject is unavailable. Your choice is remembered. ' : '') +
      data.selection_explanation + (data.subjects.every(s => s.analysis) ? ' Suggestions leave saved edits unchanged.'
        : ' Analyze to see crop and exposure suggestions.');
  }
  /** @param {number} photoId */
  async function load(photoId, invalidateDetail = false) {
    const seq = ++generation;
    data = null;
    identity.reset(invalidateDetail);
    panel.hidden = true;
    try {
      /** @type {NavSubjectData} */ const result = await safeFetch('/api/photos/' + photoId + '/subjects', {}, {toast: false});
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      data = result;
      tools.hidden = false;
      render();
    } catch {
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      // The previous photo's subject tools must stay out of this frame.
      tools.hidden = true;
      panel.hidden = false;
      identity.name.textContent = identity.inspector.panel.textContent = 'Could not load subjects';
    }
  }
  /** @param {number | null} detectionId */
  async function choose(detectionId) {
    if (!data || busy || data.photo_id !== vireoLightboxSession.requestedPhotoId()) return;
    // Choosing a primary — including "Choose automatically" — reaches
    // sync_primary, which clears mask, embedding and eye state; block
    // it in a scoped Pipeline Review lightbox.
    if (typeof _lbGuardReadOnly === 'function' && _lbGuardReadOnly()) return;
    const photoId = data.photo_id;
    const seq = generation;
    busy = true;
    render();
    try {
      /** @type {NavSubjectData} */ const result = await safeFetch('/api/photos/' + photoId + '/primary-subject', {
        method: 'PUT', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({detection_id: detectionId,
          expected_primary_detection_id: data.primary_detection_id})
      }, {toast: false});
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      if (data?.primary_detection_id !== result.primary_detection_id) {
        const photo = _lbPhotoDataByPhoto[photoId];
        if (photo) {
          /** @type {const} */ (['eye_x', 'eye_y', 'eye_conf', 'eye_tenengrad']).forEach(key => { photo[key] = null; });
          _lbRenderEyeCrosshair(photo);
        }
        _lbResetMaskOverlay();
      }
      data = result;
      if (result.warning) showToast(result.warning, 'warning');
      _lbLoadDetections(photoId);
      _lbLoadMaskVariants(photoId);
      document.dispatchEvent(new CustomEvent('vireo:primary-subject-changed', {detail: {photoId}}));
    } catch (error) {
      // A request that finished after the user opened a different photo
      // belongs to no active lightbox subject panel; surfacing its error
      // would blame the newly-open photo. Match the success-path
      // stale-request checks.
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      showToast((error instanceof Error ? error.message : '') || 'Could not change primary subject', 'error');
    } finally {
      busy = false;
      if (data?.photo_id === vireoLightboxSession.requestedPhotoId()) render();
    }
  }
  /** @param {'not_animal' | 'animal' | null} verdict @param {boolean} retained whether the region is a subject now */
  function verdictToast(verdict, retained) {
    if (verdict === 'animal') {
      return 'Region kept as an animal subject. Run Process on this photo to identify it and measure its mask and quality. Undo returns it to the detector\'s label.';
    }
    if (verdict) return 'Region rejected as not an animal. Undo restores it.';
    return retained ? 'Region restored as a subject.' : 'Region returned to the detector\'s label.';
  }
  /** @param {number} detectionId @param {'not_animal' | 'animal' | null} verdict */
  async function setVerdict(detectionId, verdict) {
    if (!data || busy || data.photo_id !== vireoLightboxSession.requestedPhotoId()) return;
    // A verdict re-projects the primary subject (sync_primary), which clears
    // mask, embedding and eye state, so it is blocked in a read-only lightbox.
    if (typeof _lbGuardReadOnly === 'function' && _lbGuardReadOnly()) return;
    const photoId = data.photo_id;
    const seq = generation;
    busy = true;
    render();
    try {
      /** @type {{ok: boolean; changed: boolean; warning?: string; notice?: string; subjects: NavSubjectData}} */ const result = await safeFetch('/api/detections/' + detectionId + '/subject-verdict', {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({verdict})
      }, {toast: false});
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      if (data?.primary_detection_id !== result.subjects.primary_detection_id) {
        const photo = _lbPhotoDataByPhoto[photoId];
        if (photo) {
          /** @type {const} */ (['eye_x', 'eye_y', 'eye_conf', 'eye_tenengrad']).forEach(key => { photo[key] = null; });
          _lbRenderEyeCrosshair(photo);
        }
        _lbResetMaskOverlay();
      }
      data = result.subjects;
      _lbLoadDetections(photoId);
      _lbLoadMaskVariants(photoId);
      document.dispatchEvent(new CustomEvent('vireo:primary-subject-changed', {detail: {photoId}}));
      document.dispatchEvent(new CustomEvent('vireo:subject-verdict-changed', {detail: {photoId, detectionId, verdict}}));
      showToast(result.warning || verdictToast(verdict, result.subjects.subjects.some(s => s.id === detectionId)),
        result.warning ? 'warning' : 'success');
      // A withdrawn keep deleted the region's unreviewed species predictions.
      if (result.notice) showToast(result.notice, 'info');
    } catch (error) {
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      showToast((error instanceof Error ? error.message : '') || 'Could not save the subject verdict', 'error');
    } finally {
      busy = false;
      if (data?.photo_id === vireoLightboxSession.requestedPhotoId()) render();
    }
  }
  /** @param {string} kind */
  async function useSuggestion(kind) {
    const subject = primary();
    if (!subject?.analysis || busy || _lbEditWritePending || !data || data.photo_id !== vireoLightboxSession.requestedPhotoId()) return;
    // Guard against a rogue click before render() runs after the read-only
    // state flips. _lbGuardReadOnly surfaces the same
    // read-only toast every other edit-recipe writer uses.
    if (typeof _lbGuardReadOnly === 'function' && _lbGuardReadOnly()) return;
    const photoId = data.photo_id;
    const seq = generation;
    busy = true;
    _lbSetEditBusy(true);
    render();
    try {
      // Fetch the latest recipe so another editor's changes aren't replaced
      // by the lightbox's initially loaded snapshot.
      /** @type {{recipe?: NavRecipe | null}} */ const current = await safeFetch('/api/photos/' + photoId + '/edit-recipe', {}, {toast: false});
      if (vireoLightboxSession.requestedPhotoId() !== photoId || generation !== seq) return;
      const recipe = current.recipe || {};
      if (kind === 'crop') {
        if (recipe.straighten) throw new Error('Reset straightening before applying a suggested crop.');
        const orientation = {rotation: recipe.rotation, flip: recipe.flip};
        recipe.crop = _lbTransformBoxByRecipe(subject.analysis.crop, orientation);
      } else {
        recipe.adjustments = Object.assign({}, recipe.adjustments, {exposure: subject.analysis.exposure_ev});
      }
      /** @type {{recipe?: NavRecipe | null}} */ const result = await safeFetch('/api/photos/' + photoId + '/edit-recipe', {
        method: 'PUT', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({recipe, description: 'Applied subject ' + kind + ' suggestion'})
      }, {toast: false});
      _lbMarkEditRecipeWrite(photoId);
      _lbRememberEditRecipe(photoId, result.recipe);
      _vireoBumpRenderVersion(photoId);
      if (typeof vireoRefreshPhotoRenders === 'function') vireoRefreshPhotoRenders([photoId]);
      if (vireoLightboxSession.requestedPhotoId() === photoId) _lbReloadCurrentRenderAfterEdit(photoId);
    } catch (error) {
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      showToast((error instanceof Error ? error.message : '') || 'Could not apply suggestion', 'error');
    } finally {
      busy = false;
      _lbSetEditBusy(false);
      if (data?.photo_id === vireoLightboxSession.requestedPhotoId()) render();
    }
  }
  /** @param {number | null} detectionId */
  async function analyze(detectionId = null) {
    if (!data || busy || data.photo_id !== vireoLightboxSession.requestedPhotoId()) return;
    // Analyze subjects enqueues a job that writes detection_subjects and
    // can flip the primary via sync_primary (clearing mask, embedding
    // and eye state), so it must be blocked in read-only lightboxes.
    if (typeof _lbGuardReadOnly === 'function' && _lbGuardReadOnly()) return;
    const photoId = data.photo_id;
    const seq = generation;
    busy = true; render();
    status.textContent = detectionId ? 'Retrying the selected subject mask and quality measurements…' : 'Analyzing retained subjects…';
    try {
      const route = detectionId ? '/api/photos/analysis-retry' : '/api/photos/' + photoId + '/subjects/analyze';
      const body = detectionId
        ? {photo_ids: [photoId], expected_workspace_id: data.workspace_id, expected_primary_detection_id: detectionId,
          expected_reviewer_revision: data.subjects.find(s => s.id === detectionId)?.revision}
        : {detection_id: null};
      /** @type {{job_id: string}} */ const job = await safeFetch(route, {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)
      }, {toast: false});
      while (generation === seq && vireoLightboxSession.requestedPhotoId() === photoId) {
        /** @type {{status: string; error?: string; result?: {photos?: {status: string; error?: string}[]}}} */ const progress = await safeFetch('/api/jobs/' + job.job_id, {}, {toast: false});
        if (generation !== seq || vireoLightboxSession.requestedPhotoId() !== photoId) break;
        if (progress.status === 'completed') {
          await load(photoId);
          if (generation !== seq + 1 || vireoLightboxSession.requestedPhotoId() !== photoId) break;
          _lbResetMaskOverlay(); _lbLoadDetections(photoId); _lbLoadMaskVariants(photoId);
          const outcome = progress.result?.photos?.[0];
          if (detectionId && outcome?.status !== 'complete') {
            showToast(outcome?.error || 'Subject analysis remains incomplete. Review its analysis status before comparing photos.', 'warning');
          }
          document.dispatchEvent(new CustomEvent('vireo:primary-subject-changed', {detail: {photoId}}));
          break;
        }
        if (progress.status === 'failed' || progress.status === 'cancelled') throw new Error(progress.error || 'Subject analysis did not complete');
        await new Promise(resolve => setTimeout(resolve, 500));
      }
    } catch (error) {
      if (seq !== generation || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      showToast((error instanceof Error ? error.message : '') || 'Could not analyze subjects', 'error');
    } finally {
      busy = false;
      if (data?.photo_id === photoId) render();
    }
  };
  analyzeButton.onclick = () => analyze();
  retryButton.onclick = () => { const subject = primary(); if (subject) analyze(subject.id); };
  drawButton.onclick = () => draw();
  burstButton.onclick = () => search('burst');
  searchButton.onclick = () => search('photo');
  /** @param {'photo' | 'burst'} mode */
  async function search(mode) {
    if (!data || busy || _lbGuardReadOnly()) return;
    const photoId = data.photo_id, seq = generation;
    const current = () => generation === seq && vireoLightboxSession.requestedPhotoId() === photoId && !lbState.readOnly;
    if (!current()) return;
    busy = true;
    render();
    try {
      await searchSubjects(data, mode, status, current, result => {
        if (result.photo_id === photoId) refreshSelection(result);
        else {
          document.dispatchEvent(new CustomEvent('vireo:primary-subject-changed', {detail: {photoId: result.photo_id}}));
          showToast(result.warning || 'Subject saved. Undo restores the previous selection.', result.warning ? 'warning' : 'success');
        }
      });
    } catch (error) {
      if (current()) showToast(error instanceof Error ? error.message : 'Subject search failed', 'error');
    } finally {
      busy = false;
      if (data?.photo_id === vireoLightboxSession.requestedPhotoId()) render();
    }
  }
  /** @param {NavSubject} [subject] */
  function draw(subject) {
    if (!data || busy || _lbGuardReadOnly()) return;
    const photoId = data.photo_id, seq = generation;
    openSubjectBox(photoId, result => {
      if (generation !== seq || vireoLightboxSession.requestedPhotoId() !== photoId) return;
      refreshSelection(result);
    }, subject);
  }
  /** @param {NavSubjectData} result */
  function refreshSelection(result) {
    const photoId = result.photo_id;
    const newPrimary = result.subjects.find(s => s.is_primary);
    const refreshPrimary = data?.primary_detection_id !== result.primary_detection_id
      || primary()?.revision !== newPrimary?.revision;
    data = result;
    if (result.warning) showToast(result.warning, 'warning');
    const photo = _lbPhotoDataByPhoto[photoId];
    if (refreshPrimary && photo) {
      /** @type {const} */ (['eye_x', 'eye_y', 'eye_conf', 'eye_tenengrad']).forEach(key => { photo[key] = null; });
      _lbRenderEyeCrosshair(photo);
    }
    if (refreshPrimary) _lbResetMaskOverlay();
    _lbLoadDetections(photoId); _lbLoadMaskVariants(photoId);
    document.dispatchEvent(new CustomEvent('vireo:primary-subject-changed', {detail: {photoId}}));
    render();
  }
  automatic.onclick = () => choose(null);
  corrected.onchange = render;
  cropButton.onclick = () => useSuggestion('crop');
  exposureButton.onclick = () => useSuggestion('exposure');
  function reset() {
    generation++;
    data = null;
    panel.hidden = true;
    identity.reset();
  }
  document.addEventListener('lightbox:subjectreset', reset);
  document.addEventListener('lightbox:closed', reset);
  document.addEventListener('lightbox:readonlychanged', () => { if (data) render(); });
  document.addEventListener('vireo:edit-history-changed', event => {
    // Undo and redo fetch new details independently of the subject request.
    if (data && !busy && /** @type {CustomEvent} */ (event).detail?.operation) load(data.photo_id, true);
  });
  document.addEventListener('lightbox:photochanged', event => load(/** @type {CustomEvent<{photoId: number}>} */ (event).detail.photoId));
})();
