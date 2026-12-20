/* The subject payload orders the visible guesses. Review owns the species an
 * accept actually tags (including burst consensus) and the assessment revision. */
import { safeFetch, showToast } from '../navbar-shared-helpers.js';
import { _lbGuardReadOnly, _lbPhotoDataByPhoto, vireoLightboxSession } from './state.js';
import { lbState } from './shared-state.js';
import { updateLightboxTags } from './open-detail.js';

/** @template [T={ok: boolean}] @param {string} url @param {object} body @returns {Promise<T>} */
function post(url, body) {
  return safeFetch(url, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
  }, {toast: false});
}

/** Replace only the assignment the user saw, even in a multi-species encounter.
 * The preview token binds that selection and its evidence through the write.
 * @param {NavSubjectData} data @param {string} species @param {NavSpeciesAssignment | undefined} previous
 * @param {() => boolean} current */
async function assignSpecies(data, species, previous, current) {
  const body = {
    photo_ids: [data.photo_id], species, response_mode: 'compact',
    ...(previous ? {previous_species: previous.species} : {add: true}),
    preserve_keyword_metadata: true, preserve_existing_provenance: true,
    provenance: {method: 'direct_visual', detection_id: data.primary_detection_id},
  };
  const url = '/api/encounters/species';
  /** @type {{preview_token: string; photos: {id: number; species_assignments: NavSpeciesAssignment[]; additions: string[]; removals: string[]}[]}} */
  const preview = await post(url, {...body, preview: true});
  if (!current() || _lbGuardReadOnly()) return;
  const photo = preview.photos[0];
  if (!preview.preview_token || photo?.id !== data.photo_id ||
      (previous ? photo.removals.length !== 1 || photo.removals[0] !== previous.species ||
        !photo.species_assignments.some(a => a.review_version === previous.review_version) : photo.removals.length)) {
    throw new Error('Species tags changed. Reopen the photo before replacing a species.');
  }
  if (!photo.additions.length) throw new Error('This photo already has that species tag.');
  return post(url, {...body, preview_token: preview.preview_token});
}

/** @param {number} photoId */
async function refreshPage(photoId) {
  document.dispatchEvent(new CustomEvent('lightbox:specieschanged', {detail: {photoId}}));
  // Review reloads its current queue on this event. Avoid reloading a page
  // with staged edits (e.g. Rapid Review or a Group Review under the lightbox).
  if (document.querySelector('.grm-overlay.open, .inspect-overlay.open')) return;
  if (location.pathname === '/review') document.dispatchEvent(new CustomEvent('vireo:edit-history-changed'));
  if (['/browse', '/life-list', '/highlights', '/pipeline/review'].includes(location.pathname)) {
    await Vireo.pageHook('afterHistoryChange')?.({photo_ids: [photoId]});
  }
}

/** @param {HTMLInputElement} input @param {HTMLDataListElement} options @param {string[]} suggestions */
function bindSpeciesSearch(input, options, suggestions) {
  let timer = 0;
  /** @param {string[]} names */
  function offer(names) {
    options.replaceChildren(...Array.from(new Set(names), name => new Option(name, name)));
  }
  offer(suggestions);
  input.oninput = () => {
    clearTimeout(timer);
    const query = input.value.trim();
    if (query.length < 2) return offer(suggestions);
    timer = window.setTimeout(async () => {
      if (!input.isConnected) return;
      try {
        /** @type {string[]} */ const names = await safeFetch('/api/species/search?q=' + encodeURIComponent(query), {}, {toast: false});
        if (input.isConnected && input.value.trim() === query) offer([...suggestions, ...names]);
      } catch { /* The user can still type a species. */ }
    }, 180);
  };
}

/** @param {NavReviewPrediction} row @param {NavSpeciesAssignment} tag */
function matchesTag(row, tag) {
  const key = row.consensus_species_key;
  if (key.startsWith('taxon:') && tag.source_taxon_id) return key === 'taxon:' + tag.source_taxon_id;
  if (key.startsWith('scientific:') && tag.scientific_name) return key === 'scientific:' + tag.scientific_name.toLowerCase();
  // Keyword storage folds typographic apostrophes and ASCII case.
  const normalize = (/** @type {string} */ name) => name.trim().replace(/\s+/g, ' ')
    .replace(/[‘’‛]/g, "'").replace(/[A-Z]/g, c => c.toLowerCase());
  return [tag.species, tag.display_name].some(name => name && normalize(name) === normalize(row.consensus_species));
}

/** @param {NavSubjectData} data @param {NavReviewPrediction[]} rows @param {NavSpeciesAssignment[]} assignments */
function identification(data, rows, assignments) {
  const subject = data.subjects.find(s => s.is_primary);
  const predictions = subject ? subject.predictions : data.full_image_predictions || [];
  const detectionId = subject?.id ?? predictions[0]?.detection_id;
  const reviews = rows.filter(r => r.detection_id === detectionId);
  const assessment = reviews[0]?.evidence.subject;
  const deferred = ['not_enough_evidence', 'invalid_subject'].includes(assessment?.decision || '');
  const guess = predictions[0];
  const row = reviews.find(r => r.id === guess?.id);
  // An accepted Review row need not have attached detection provenance.
  // A later correction can also have replaced its species keyword.
  const accepted = reviews.filter(r => r.status === 'accepted');
  const direct = assignments.filter(a => a.detection_id != null && a.detection_id === detectionId);
  const linked = direct.length ? direct : assignments.filter(a => accepted.some(r => matchesTag(r, a)));
  // A photo keyword alone cannot identify one animal among several.
  const tags = linked.length ? linked : data.subjects.length <= 1 ? assignments.filter(a => a.detection_id == null) : [];
  const previous = tags.length === 1 ? tags[0] : undefined;
  // Two subjects can share a single tag. Correcting one cannot untag the other.
  const shared = previous != null && ((previous.detection_id != null && previous.detection_id !== detectionId) ||
    rows.some(r => r.detection_id !== detectionId && r.status === 'accepted' && matchesTag(r, previous)));
  const conflict = tags.length > 1 || tags.some(a => a.review && !a.review.resolution) || (shared && direct.length > 0);
  const confirmed = previous && (previous.method === 'direct_visual' || accepted.some(r => matchesTag(r, previous)));
  const suggested = row?.status === 'pending' && !confirmed && !conflict && (!previous || matchesTag(row, previous))
    ? row : undefined;
  const name = tags.map(tag => tag.display_name || tag.species).join(', ') || suggested?.consensus_species || guess?.species;
  let status = guess ? 'Prediction' : '';
  if (deferred) status = 'Deferred';
  else if (conflict) status = 'Needs review';
  else if (confirmed) status = 'Confirmed';
  else if (previous?.method === 'adjacent_frames') status = 'Inferred';
  else if (previous?.method === 'model_proposed' || (!previous && suggested)) status = 'Suggested';
  else if (previous) status = 'Photo tag';
  const notes = [status];
  if (deferred) notes.push(assessment?.decision === 'invalid_subject' ? 'Subject needs review.' : 'Not enough evidence. Saved tags are unchanged.');
  else if (conflict) notes.push('Review the saved species in Browse.');
  else if (tags.length && !linked.length && status !== 'Photo tag') notes.push('Applies to the photo');
  else if (!tags.length && guess) {
    if (!subject) notes.push('Full image');
    if (row && row.consensus_species_key !== row.species_key) notes.push('Burst consensus');
    else notes.push(Math.round(guess.confidence * 100) + '% relative score');
    if (guess.location_pick) notes.push('By location');
  }
  if (!tags.length && assignments.length) notes.push('Photo tags · ' + assignments.map(a => a.species).join(', '));
  return {name: deferred ? 'Unknown' : name || 'Unidentified', status, notes: notes.filter(Boolean).join(' · '),
    previous: shared ? undefined : previous, predictions, detectionId, assessment, deferred, conflict, suggested};
}

export class LightboxIdentification {
  /** @type {NavSubjectData | null} */ data = null;
  // Undefined while loading, null after a failed request.
  /** @type {NavPhoto | null | undefined} */ photo;
  /** @type {NavReviewPrediction[] | null} */ reviews = null;
  busy = false;
  saving = false;
  failed = false;
  name = /** @type {HTMLElement} */ (document.getElementById('lightboxSpeciesName'));
  label = /** @type {HTMLElement} */ (document.getElementById('lightboxSpeciesLabel'));
  status = /** @type {HTMLElement} */ (document.getElementById('lightboxSpeciesStatus'));
  notes = /** @type {HTMLElement} */ (document.getElementById('lightboxPrediction'));
  thumb = /** @type {HTMLImageElement} */ (document.getElementById('lightboxSubjectThumb'));
  change = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxChangeSpecies'));
  confirm = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxConfirmSpecies'));
  form = /** @type {HTMLElement} */ (document.getElementById('lightboxSpeciesForm'));

  /** @param {(busy: boolean) => void} setBusy @param {(id: number) => void} reload */
  constructor(setBusy, reload) {
    this.setBusy = setBusy;
    this.reload = reload;
    this.thumb.onerror = () => { this.thumb.hidden = true; };
    document.addEventListener('lightbox:detailfailed', () => {
      this.photo ??= null;
      this.paint();
    });
    document.addEventListener('lightbox:detailloaded', event => {
      const {photoId} = /** @type {CustomEvent<{photoId: number}>} */ (event).detail;
      if (photoId !== vireoLightboxSession.requestedPhotoId()) return;
      this.photo = _lbPhotoDataByPhoto[photoId];
      this.paint();
    });
  }

  closeForm() {
    this.form.hidden = true;
    this.form.replaceChildren();
    this.change.setAttribute('aria-expanded', 'false');
  }

  reset(clearPhoto = true) {
    this.data = null;
    if (clearPhoto) this.photo = undefined;
    this.closeForm();
    this.label.textContent = 'Subject';
    this.name.textContent = this.status.textContent = this.notes.textContent = '';
    this.thumb.removeAttribute('src');
    this.thumb.hidden = true;
    this.confirm.disabled = this.change.disabled = true;
    this.confirm.hidden = true;
    this.change.textContent = 'Change';
    if (this.saving) this.setBusy(false);
    this.saving = false;
  }

  /** @param {NavSubjectData} data */
  current(data) {
    return this.data === data && vireoLightboxSession.requestedPhotoId() === data.photo_id &&
      vireoLightboxSession.displayedPhotoId() === data.photo_id;
  }

  /** @param {NavSubjectData} data @param {boolean} busy @param {string} thumb */
  render(data, busy, thumb) {
    this.busy = busy;
    if (data !== this.data) {
      this.closeForm();
      this.data = data;
      this.reviews = null;
      this.failed = false;
      this.thumb.hidden = !thumb;
      if (thumb) this.thumb.src = thumb;
      else this.thumb.removeAttribute('src');
      if (data.subjects.length || data.full_image_predictions?.length) this.loadReviews(data);
      else this.reviews = [];
    }
    this.paint();
  }

  /** @param {NavSubjectData} data */
  async loadReviews(data) {
    try {
      /** @type {{predictions: NavReviewPrediction[]}} */
      const result = await safeFetch('/api/predictions?photo_ids=' + data.photo_id + '&evidence=1', {}, {toast: false});
      if (!this.current(data)) return;
      this.reviews = result.predictions;
    } catch {
      if (!this.current(data)) return;
      this.failed = true;
    }
    this.paint();
  }

  paint() {
    const data = this.data;
    if (!data || !this.current(data)) return;
    if ((this.busy && !this.saving) || lbState.readOnly) this.closeForm();
    this.form.inert = this.saving;
    const hasDetail = this.photo?.id === data.photo_id && this.photo.review_workspace_id === data.workspace_id;
    this.confirm.disabled = this.change.disabled = !hasDetail || !this.reviews || this.busy || lbState.readOnly;
    this.confirm.title = this.change.title = lbState.readOnly ? lbState.readOnlyMessage : '';
    if (!hasDetail || !this.reviews) {
      this.confirm.hidden = true;
      this.change.textContent = 'Change';
      const unavailable = this.failed || (this.photo !== undefined && !hasDetail);
      this.name.textContent = unavailable ? 'Identification unavailable' : 'Loading identification…';
      this.label.textContent = 'Subject';
      this.status.textContent = this.notes.textContent = '';
      return;
    }
    const state = identification(data, this.reviews, this.photo?.species_assignments || []);
    this.name.textContent = this.label.textContent = state.name;
    this.status.textContent = state.status;
    this.notes.textContent = this.saving ? 'Saving identification…' : state.notes;
    this.confirm.hidden = !state.suggested || state.deferred;
    this.change.textContent = state.deferred ? 'Revisit' : 'Change';
    this.change.disabled ||= state.conflict && !state.deferred;
    this.confirm.onclick = () => {
      const id = state.suggested?.id;
      // Omitting review_prediction_ids would accept the entire burst.
      if (id && !this.confirm.hidden) this.save(data, () => post('/api/predictions/' + id + '/accept', {
        review_prediction_ids: [id], observed_workspace_id: data.workspace_id,
      }));
    };
    this.change.onclick = () => {
      if (!this.current(data) || this.busy || _lbGuardReadOnly()) return;
      if (state.deferred) this.assess(data, state);
      else if (this.form.hidden) this.openForm(data, state);
      else this.closeForm();
    };
  }

  /** @param {NavSubjectData} data @param {ReturnType<typeof identification>} state */
  assess(data, state) {
    if (!state.assessment || !state.detectionId) return;
    const revision = state.assessment.revision;
    this.save(data, () => post('/api/detections/' + state.detectionId + '/evidence-review', {
      decision: state.deferred ? 'unreviewed' : 'not_enough_evidence',
      observed_revision: revision, observed_workspace_id: data.workspace_id,
    }));
  }

  /** @param {NavSubjectData} data @param {ReturnType<typeof identification>} state */
  openForm(data, state) {
    this.form.innerHTML = '<input aria-label="Species name" list="lightboxSpeciesOptions" placeholder="Species name" autocomplete="off">' +
      '<datalist id="lightboxSpeciesOptions"></datalist><button type="button" data-save>Save</button>' +
      '<button type="button" data-unknown>Mark unknown</button><button type="button" data-cancel>Cancel</button><small></small>';
    const input = /** @type {HTMLInputElement} */ (this.form.querySelector('input'));
    const options = /** @type {HTMLDataListElement} */ (this.form.querySelector('datalist'));
    const unknown = /** @type {HTMLButtonElement} */ (this.form.querySelector('[data-unknown]'));
    const save = /** @type {HTMLButtonElement} */ (this.form.querySelector('[data-save]'));
    const hint = /** @type {HTMLElement} */ (this.form.querySelector('small'));
    hint.textContent = (state.previous ? 'Replace “' + state.previous.species + '”' : 'Add a species tag') + ' on this photo only.' +
      (state.assessment ? ' “Mark unknown” defers identification and leaves tags unchanged.' : '');
    input.value = state.previous?.species || '';
    bindSpeciesSearch(input, options, state.predictions.map(p => p.species));
    unknown.hidden = !state.assessment;
    unknown.onclick = () => this.assess(data, state);
    save.onclick = () => {
      const species = input.value.trim();
      if (!species || species === state.previous?.species) return input.focus();
      if (species.toLowerCase() === 'unknown') {
        hint.textContent = state.assessment ? 'Use Mark unknown to defer this identification.' : 'Leave the species blank for an unidentified animal.';
        return input.focus();
      }
      this.save(data, () => assignSpecies(data, species, state.previous, () => this.current(data)));
    };
    this.form.querySelector('[data-cancel]')?.addEventListener('click', () => { this.closeForm(); this.change.focus(); });
    input.onkeydown = event => {
      if (event.key === 'Enter' && !event.isComposing) { event.preventDefault(); save.click(); }
    };
    this.form.hidden = false;
    this.change.setAttribute('aria-expanded', 'true');
    input.select();
  }

  /** @param {NavSubjectData} data @param {() => Promise<{ok: boolean} | undefined>} write */
  async save(data, write) {
    if (!this.current(data) || this.busy || _lbGuardReadOnly()) return;
    this.saving = true;
    this.setBusy(true);
    let saved = false;
    try {
      const result = await write();
      if (!result) return;
      if (!result.ok) throw new Error('Could not save identification.');
      saved = true;
      refreshPage(data.photo_id).catch(() => {
        if (this.current(data)) showToast('Identification saved. Reload the page to refresh the list.', 'warning');
      });
      if (!this.current(data)) return;
      /** @type {NavPhoto} */ const fresh = await safeFetch('/api/photos/' + data.photo_id, {}, {toast: false});
      if (!this.current(data)) return;
      updateLightboxTags(fresh);
    } catch (error) {
      if (!this.current(data)) return;
      if (saved) {
        this.failed = true;
        this.reviews = null;
      }
      showToast(saved ? 'Identification saved. Reopen the photo to refresh its details.' :
        error instanceof Error ? error.message : 'Could not save identification.', 'error');
    } finally {
      if (this.current(data)) {
        this.saving = false;
        this.setBusy(false);
        if (saved && !this.failed) this.reload(data.photo_id);
      }
    }
  }
}
