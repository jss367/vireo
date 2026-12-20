/* The active region belongs to this viewer session. Changing focus never
 * changes the primary detection, review flags, or model predictions. */
import { safeFetch, undoIdentification } from '../navbar-shared-helpers.js';
import { lbState } from './shared-state.js';
import { _lbSourceOverlaysAvailable } from './overlays.js';
import { vireoLightboxViewport } from './state.js';
import { inspectorFrame, subjectCrop, subjectPin, zoomSubject } from './inspector-frame.js';
import { DecisionView, action, describe, element } from './inspector-view.js';

/** @param {number} id */
function endpoint(id) { return '/api/photos/' + id + '/subject-identifications'; }

/** @param {InspectorSubject} row @param {NavSubjectData} data */
function predictions(row, data) {
  // A redrawn reviewer box can reuse its detection id.
  const {x, y, w, h} = row.box;
  const region = data.subjects.find(s => s.id === row.detection_id &&
    (!s.frame_id || s.frame_id === row.frame_id) && s.box_x === x && s.box_y === y && s.box_w === w && s.box_h === h);
  return region?.predictions || [];
}

/** @param {InspectorSubject} row */
function key(row) {
  return row.observation_id || JSON.stringify([row.detection_id, row.frame_id, row.box]);
}

export class SubjectInspector {
  panel = /** @type {HTMLElement} */ (document.getElementById('lightboxInspector'));
  pins = /** @type {HTMLElement} */ (document.getElementById('lightboxPins'));
  identify = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxIdentify'));
  photo = /** @type {HTMLButtonElement} */ (document.getElementById('lightboxPhotoMode'));
  /** @type {Map<number, string>} */ selections = new Map();
  /** @type {Map<InspectorSubject, DecisionView>} */ drafts = new Map();
  /** @type {InspectorSubject[]} */ rows = [];
  /** @type {Awaited<ReturnType<typeof inspectorFrame>> | null} */ frame = null;
  /** @type {{photoId: number; editId: number} | null} */ undo = null;
  loaded = false;
  loadingFrame = false;
  error = '';
  frameError = '';
  showPins = true;
  readOnly = false;
  /** Source-overlay availability the current tools were rendered for. */
  /** @type {boolean | null} */ sourceOverlays = null;

  /** @param {import('./identification.js').LightboxIdentification} host */
  constructor(host) {
    this.host = host;
    this.identify.addEventListener('click', () => this.switchMode(true));
    this.photo.addEventListener('click', () => this.switchMode(false));
    document.addEventListener('lightbox:closed', () => {
      this.switchMode(false);
      this.selections.clear();
      this.undo = null;
    });
    document.addEventListener('vireo:edit-history-changed', event => {
      if (/** @type {CustomEvent} */ (event).detail?.operation) this.undo = null;
    });
    // A RAW/JPEG switch or edit changes which subject tools are valid.
    document.addEventListener('lightbox:renderchanged', () => {
      if (!this.panel.hidden) this.host.paint();
    });
  }

  /** @param {boolean} enabled */
  switchMode(enabled) {
    this.identify.setAttribute('aria-pressed', String(enabled));
    this.photo.setAttribute('aria-pressed', String(!enabled));
    this.panel.hidden = !enabled;
    if (this.panel.parentElement) this.panel.parentElement.scrollTop = 0;
    if (enabled) this.host.closeForm();
    this.host.paint();
  }

  reset() {
    this.rows = [];
    this.drafts.clear();
    this.panel.inert = this.pins.inert = false;
    this.loaded = this.loadingFrame = false;
    this.error = this.frameError = '';
    this.frame = null;
    this.pins.replaceChildren();
    this.panel.textContent = 'Loading subjects…';
  }

  /** @param {NavSubjectData} data */
  async load(data) {
    this.reset();
    try {
      /** @type {InspectorPacket} */
      const result = await safeFetch(endpoint(data.photo_id), {}, {toast: false});
      if (!this.host.current(data)) return;
      if (result.workspace_id !== data.workspace_id || result.photo_id !== data.photo_id) {
        throw new Error('The workspace changed. Reopen this photo.');
      }
      this.rows = result.subjects;
      this.loaded = true;
    } catch (error) {
      if (!this.host.current(data)) return;
      this.error = error instanceof Error ? error.message : 'Unable to load identifications.';
    }
    this.host.paint();
  }

  /** @param {NavSubjectData} data */
  async loadFrame(data) {
    this.loadingFrame = true;
    try {
      const frame = await inspectorFrame(data.photo_id);
      if (!this.host.current(data)) return;
      this.frame = frame;
    } catch {
      if (!this.host.current(data)) return;
      this.frameError = 'Reconnect the original photo to verify the subject regions.';
    }
    this.loadingFrame = false;
    this.host.paint();
  }

  /** @param {NavSubjectData} data @param {boolean} detailReady */
  paint(data, detailReady) {
    const {panel, host} = this;
    panel.inert = this.pins.inert = host.busy;
    panel.setAttribute('aria-busy', String(host.saving));
    if (this.error || host.failed || (!detailReady && host.photo !== undefined)) {
      panel.replaceChildren(element('p', this.error || 'Identification unavailable. Reopen this photo.'),
        action('Reload', () => host.reload(data.photo_id)));
      this.pins.replaceChildren();
      return true;
    }
    if (!this.loaded || !detailReady || !host.reviews) return true;
    const primary = this.rows.find(s => s.detection_id != null && s.detection_id === data.primary_detection_id);
    const active = this.rows.find(s => key(s) === this.selections.get(data.photo_id)) || primary || this.rows[0];
    const row = panel.hidden ? primary || this.rows[0] : active;
    if (row && (row.frame_id || !panel.hidden)) {
      const summary = describe(row, predictions(row, data));
      host.name.textContent = host.label.textContent = summary.name;
      host.status.textContent = summary.status;
      host.notes.textContent = summary.status + (row.detection_id == null ? ' · Saved region' : '');
      host.confirm.hidden = true;
      host.change.disabled = host.busy;
      host.change.title = '';
      host.change.textContent = row.status === 'unreviewed' ? 'Identify subjects' : 'Review ID';
      host.change.onclick = () => {
        if (!host.current(data) || host.busy) return;
        this.selections.set(data.photo_id, key(row));
        this.panel.replaceChildren();
        this.switchMode(true);
      };
    }
    if (!panel.hidden) {
      if (!active) {
        panel.replaceChildren(element('h2', 'No localized subjects'),
          element('p', 'Draw a subject box or restore a region in Photo → Manage subjects. Full-image predictions apply to the whole photo.'),
          action('Manage subjects', () => this.manage()));
        this.addUndo(data);
      } else if (!this.frame && !this.frameError && this.rows.some(r => r.frame_id)) {
        panel.textContent = 'Checking the original photo…';
        if (!this.loadingFrame) this.loadFrame(data);
      } else if (this.readOnly !== lbState.readOnly || this.sourceOverlays !== _lbSourceOverlaysAvailable() ||
        !panel.querySelector('.id-rail')) {
        this.render(data, active);
      }
    }
    return Boolean(row?.frame_id || (row && !panel.hidden));
  }

  manage() {
    this.switchMode(false);
    for (const id of ['lightboxSubjects', 'lightboxSubjectTools']) {
      const section = /** @type {HTMLDetailsElement} */ (document.getElementById(id));
      section.open = true;
    }
    document.getElementById('lightboxSubjectSummary')?.scrollIntoView({block: 'nearest'});
  }

  /** @param {NavSubjectData} data @param {InspectorSubject} active */
  render(data, active) {
    const {panel, pins, rows, frame, host} = this;
    if (this.readOnly !== lbState.readOnly) this.drafts.clear();
    this.readOnly = lbState.readOnly;
    this.sourceOverlays = _lbSourceOverlaysAvailable();
    const index = rows.indexOf(active);
    const count = element('strong', 'Subject ' + (index + 1) + ' of ' + rows.length);
    const reviewed = rows.filter(r => r.status !== 'unreviewed').length;
    const header = element('div', '', 'id-header');
    header.setAttribute('aria-live', 'polite');
    header.append(count, element('span', reviewed + ' reviewed'));
    const rail = element('div', '', 'id-rail');
    rail.setAttribute('role', 'group');
    rail.setAttribute('aria-label', 'Choose a subject');
    pins.replaceChildren();
    rows.forEach((row, i) => {
      const selected = row === active;
      const select = () => this.select(data, row);
      const {name, status} = describe(row, predictions(row, data));
      const label = 'Subject ' + (i + 1) + ' · ' + status + ' · ' + name;
      const card = action('', select, 'id-subject');
      card.title = label;
      card.setAttribute('aria-label', label);
      card.setAttribute('aria-pressed', String(selected));
      if (frame && frame.frameId === row.frame_id) {
        card.append(subjectCrop(frame.image, row.box));
        pins.append(subjectPin(row, i, selected, label, select));
      }
      card.append(element('span', String(i + 1)));
      if (row.status !== 'unreviewed') {
        const mark = {confirmed: '✓', tentative: '?', unknown: '–'}[row.status];
        card.append(element('b', mark, 'id-' + row.status));
      }
      rail.append(card);
    });
    panel.replaceChildren(header, rail);
    rail.querySelector('[aria-pressed=true]')?.scrollIntoView({block: 'nearest', inline: 'nearest'});
    const matches = frame?.frameId === active.frame_id;
    const reason = active.blocked_reason || this.frameError || (!matches ? 'The original frame changed. Check the subject boxes before editing.' : '');
    if (matches && frame) this.tools(active, data, frame.image);
    if (active.detection_id == null) panel.append(element('p', 'Saved region · No matching detection. This decision stays with its original box.'));
    if (reason) panel.append(element('p', reason, 'id-warning'), action('Manage subjects', () => this.manage()));
    if (this.frameError) panel.append(action('Retry', () => host.reload(data.photo_id)));
    if (lbState.readOnly) panel.append(element('p', lbState.readOnlyMessage || 'Read-only view'));
    const guesses = predictions(active, data);
    const reviews = (host.reviews || []).filter(r => guesses.some(g => g.id === r.id));
    const view = this.drafts.get(active) || new DecisionView(active, guesses, reviews, !reason && !lbState.readOnly,
      decision => this.write(data, active, decision, view.body));
    this.drafts.set(active, view);
    panel.append(view.body);
    const next = rows.slice(index + 1).concat(rows.slice(0, index)).find(r => !r.blocked_reason && r.status === 'unreviewed');
    if (next && active.status !== 'unreviewed') panel.append(action('Next subject →', () => this.select(data, next), 'id-wide'));
    this.addUndo(data);
    const tags = host.photo?.species_assignments?.map(tag => tag.display_name || tag.species);
    if (tags?.length) panel.append(element('p', 'Photo tags · ' + tags.join(', '), 'id-tags'));
  }

  /** @param {NavSubjectData} data */
  addUndo(data) {
    const undo = this.undo;
    if (undo?.photoId === data.photo_id && !lbState.readOnly) {
      this.panel.append(action('Undo last ID', () => {
        if (this.host.current(data) && !this.host.busy && !lbState.readOnly) undoIdentification(undo.editId);
      }, 'id-link'));
    }
  }

  /** @param {InspectorSubject} active @param {NavSubjectData} data @param {HTMLImageElement} image */
  tools(active, data, image) {
    const tools = element('div', '', 'id-tools');
    this.pins.hidden = !this.showPins;
    if (_lbSourceOverlaysAvailable()) {
      const markers = action('', () => {
        this.showPins = !this.showPins;
        this.pins.hidden = !this.showPins;
        markers.textContent = this.showPins ? 'Hide markers' : 'Show markers';
      });
      markers.textContent = this.showPins ? 'Hide markers' : 'Show markers';
      tools.append(markers, action('Zoom to subject', () => {
        if (this.host.current(data)) zoomSubject(active.box);
      }));
    } else {
      const original = element('details');
      original.append(element('summary', 'View original crop'), subjectCrop(image, active.box));
      this.panel.append(original, element('p', 'Markers are hidden on the edited or paired image.'));
      return;
    }
    this.panel.append(tools);
  }

  /** @param {NavSubjectData} data @param {InspectorSubject} row */
  select(data, row) {
    if (!this.host.current(data) || this.host.busy || !this.rows.includes(row)) return;
    this.selections.set(data.photo_id, key(row));
    this.render(data, row);
    this.host.paint();
    /** @type {HTMLButtonElement | null} */ (this.panel.querySelector('button[aria-pressed=true]'))?.focus({preventScroll: true});
    if (this.panel.parentElement) this.panel.parentElement.scrollTop = 0;
    if (this.frame?.frameId === row.frame_id && vireoLightboxViewport.currentView()?.zoom > 1.01) zoomSubject(row.box);
  }

  /** @param {NavSubjectData} data @param {InspectorSubject} row
   * @param {InspectorDecision} decision @param {HTMLElement} body */
  write(data, row, decision, body) {
    if (!body.isConnected || this.panel.hidden || row.blocked_reason || this.frame?.frameId !== row.frame_id) return;
    const {reason, ...fields} = decision;
    const target = row.observation_id ? {observation_id: row.observation_id} : {detection_id: row.detection_id};
    this.host.save(data, async () => {
      try {
        /** @type {{observation_id: string; entry_id?: number; warning?: string}} */
        const result = await safeFetch(endpoint(data.photo_id), {
          method: 'PUT', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({...fields, ...target, observed_workspace_id: data.workspace_id,
            review_version: row.review_version, provenance: {method: 'direct_visual', reason: reason || ''}}),
        }, {toast: false});
        if (this.host.current(data)) {
          this.selections.set(data.photo_id, result.observation_id);
          if (result.entry_id) this.undo = {photoId: data.photo_id, editId: result.entry_id};
        }
        return {ok: true, warning: result.warning};
      } catch (error) {
        if (!this.host.current(data)) return;
        const notice = element('p', error instanceof Error ? error.message : 'Could not save identification.', 'id-warning');
        notice.setAttribute('role', 'alert');
        if (error instanceof Error && 'status' in error && error.status === 409) {
          body.replaceChildren(notice, action('Reload subjects', () => this.host.reload(data.photo_id)));
        } else {
          body.querySelector('[role=alert]')?.remove();
          body.append(notice);
        }
      }
    });
  }
}
