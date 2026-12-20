// Group Review zone moves, the Apply label, applying the burst, and the modal's keyboard.
// ES module.

import { renderAll } from './controls.js';
import { grmSnapOneToOne } from './group-loupe.js';
import { _grmVisibleItems, grmRefreshSelectedLoupe, grmSyncZoneCards } from './group-render.js';
import { grmToggleLoupeOneToOne } from './group-resolution.js';
import { closeGroupReview, grmState } from './group-session.js';
import { loadPredictions } from './loading.js';
import { toggleIdentifyEyes } from './comparison.js';
import { safeFetch, showBurstLayout, showToast, stepBurstFrame } from './shared.js';
import { state } from './state.js';

/** @param {number} photoId */ function _grmGetZone(photoId) {
  if (grmState.picks.has(photoId)) return 'picks';
  if (grmState.rejects.has(photoId)) return 'rejects';
  return 'candidates';
}

function _grmActionTargetIds() {
  /** @type {Record<number,boolean>} */ var visible = {};
  _grmVisibleItems().forEach(function(it) { visible[it.photo_id] = true; });
  /** @type {number[]} */ var ids = [];
  if (grmState.selectedIds && grmState.selectedIds.size) {
    grmState.selectedIds.forEach(function(id) {
      var photoId = parseInt(String(id), 10);
      if (visible[photoId] && ids.indexOf(photoId) === -1) ids.push(photoId);
    });
  }
  if (!ids.length && grmState.selected) {
    var selectedId = parseInt(String(grmState.selected), 10);
    if (visible[selectedId]) ids.push(selectedId);
  }
  return ids;
}

function grmMoveUp() {
  var ids = _grmActionTargetIds();
  if (!ids.length) return;
  ids.forEach(function(photoId) {
    var zone = _grmGetZone(photoId);
    if (zone === 'rejects') {
      // rejects → candidates
      grmState.rejects.delete(photoId);
      grmState.cleared.add(photoId);
    } else if (zone === 'candidates') {
      // candidates → picks
      grmState.cleared.delete(photoId);
      grmState.picks.add(photoId);
    }
    // already in picks — do nothing
  });
  grmSyncZoneCards();
}

function grmMoveDown() {
  var ids = _grmActionTargetIds();
  if (!ids.length) return;
  ids.forEach(function(photoId) {
    var zone = _grmGetZone(photoId);
    if (zone === 'picks') {
      // picks → candidates
      grmState.picks.delete(photoId);
      grmState.cleared.add(photoId);
    } else if (zone === 'candidates') {
      // candidates → rejects
      grmState.cleared.delete(photoId);
      grmState.rejects.add(photoId);
    }
    // already in rejects — do nothing
  });
  grmSyncZoneCards();
}

export function grmMovePick() {
  var ids = _grmActionTargetIds();
  if (!ids.length) return;
  ids.forEach(function(photoId) {
    grmState.rejects.delete(photoId);
    grmState.cleared.delete(photoId);
    grmState.picks.add(photoId);
  });
  grmSyncZoneCards();
}

export function grmMoveReject() {
  var ids = _grmActionTargetIds();
  if (!ids.length) return;
  ids.forEach(function(photoId) {
    grmState.picks.delete(photoId);
    grmState.cleared.delete(photoId);
    grmState.rejects.add(photoId);
  });
  grmSyncZoneCards();
}

// An explicit clear is sent as `clears` so Apply removes a saved flag; an
// untouched candidate is omitted and keeps whatever flag it already has.
export function grmMoveCandidate() {
  var ids = _grmActionTargetIds();
  if (!ids.length) return;
  ids.forEach(function(photoId) {
    grmState.picks.delete(photoId);
    grmState.rejects.delete(photoId);
    grmState.cleared.add(photoId);
  });
  grmSyncZoneCards();
}

export function grmRemoveFromGroup() {
  var ids = _grmActionTargetIds();
  if (!ids.length) return;
  ids.forEach(function(photoId) {
    // Find the prediction id
    var item = grmState.items.find(function(it) { return it.photo_id === photoId; });
    if (item) grmState.removed.add(item.id);
    grmState.picks.delete(photoId);
    grmState.rejects.delete(photoId);
    grmState.cleared.delete(photoId);
  });
  grmState.selected = _grmVisibleItems()[0]?.photo_id ?? null;
  if (grmState.selectedIds) grmState.selectedIds.clear();
  if (grmState.selected) grmState.selectedIds.add(grmState.selected);
  grmState.selectionAnchor = grmState.selected;
  grmSyncZoneCards();
  grmRefreshSelectedLoupe();
}

export function grmUpdateApplyLabel() {
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('grmApplyBtn'));
  if (!btn) return;
  var picks = grmState.picks ? grmState.picks.size : 0;
  var rejects = grmState.rejects ? grmState.rejects.size : 0;
  var speciesEl = /** @type {HTMLInputElement} */ (document.getElementById('grmSpecies'));
  var include = /** @type {HTMLInputElement} */ (document.getElementById('grmPredictions'));
  speciesEl.disabled = !include.checked || !!grmState.applying;
  include.disabled = !!grmState.applying;
  btn.disabled = !grmState.items.length || !!grmState.applying;
  var species = include.checked && speciesEl ? (speciesEl.value || '').trim() : '';
  var parts = [];
  if (picks > 0) parts.push('Flag ' + picks + (species ? ' as ' + species : ''));
  if (rejects > 0) parts.push('Reject ' + rejects);
  if (grmState.removed.size) parts.push('Ungroup ' + grmState.removed.size);
  btn.textContent = grmState.applying ? 'Saving…' : parts.length ? parts.join(' · ') + ' & Close' : 'Close';
  btn.title = include.checked ? 'Flag kept photos and accept their predictions. Reject other marked photos and their predictions.'
    : 'Apply photo flags without changing predictions or species tags.';
}

export async function grmApply() {
  if (grmState.applying || !grmState.items.length) return;
  const session = grmState;
  const include = /** @type {HTMLInputElement} */ (document.getElementById('grmPredictions')).checked;
  const species = include ? /** @type {HTMLInputElement} */ (document.getElementById('grmSpecies')).value.trim() : '';
  const overlay = /** @type {HTMLElement} */ (document.getElementById('grmOverlay'));
  overlay.inert = true;
  grmState.applying = true;
  grmUpdateApplyLabel();
  try {
    // The statuses this modal displayed when it loaded. The server applies a
    // photo's decision only while its member still holds the status shown
    // here, so a decision that landed from Browse or a second tab after the
    // burst was opened is left alone instead of being overwritten. Sending
    // the baseline (rather than letting the server refuse every decided row)
    // is what keeps a deliberate re-decision working: re-open a burst that
    // was already applied, change the split, apply — the observed status
    // still matches, so the change goes through.
    /** @type {Record<number,string>} */ var observed = {};
    (grmState.items || []).forEach(function(it) {
      observed[it.id] = it.status || 'pending';
    });
    /** @type {{already_decided?:number}} */ var applyResp = await safeFetch('/api/predictions/group/apply', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        picks: Array.from(grmState.picks),
        rejects: Array.from(grmState.rejects),
        clears: Array.from(grmState.cleared),
        removed: Array.from(grmState.removed),
        species: species,
        observed: observed,
        flags_only: !include,
      }),
    });

    if (session !== grmState) return;
    if (applyResp && applyResp.already_decided) {
      // Say what was left undone and reload rather than patching statuses
      // locally: the local patch below assumes every pick/reject landed, and
      // the page's own copy of these rows is now the stale one.
      var n = applyResp.already_decided;
      showToast(n + (n === 1 ? ' photo was' : ' photos were') +
        ' decided elsewhere after this burst was opened — ' +
        (n === 1 ? 'its prediction was' : 'their predictions were') +
        ' left as they are.', 'error');
      closeGroupReview();
      await loadPredictions();
      return;
    }

    // Update local prediction status immediately so cards reflect the
    // change — mirroring what the backend just did: picks become accepted,
    // rejects become rejected, untouched candidates stay pending. Marking
    // the whole group accepted made rejected photos show as Accepted in
    // the tabs/badges until a reload.
    var groupId = grmState.groupId;
    var model = grmState.model;
    var picks = grmState.picks;
    var rejects = grmState.rejects;
    var cleared = grmState.cleared;
    /** @param {ReviewPrediction} p */ function applyLocalStatus(p) {
      if (picks.has(p.photo_id)) p.flag = 'flagged';
      if (rejects.has(p.photo_id)) p.flag = 'rejected';
      if (cleared.has(p.photo_id)) p.flag = 'none';
      if (!include || p.group_id !== groupId || p.model !== model) return;
      if (picks.has(p.photo_id)) {
        p.status = 'accepted';
      } else if (rejects.has(p.photo_id)) {
        p.status = 'rejected';
      }
    }
    state.allPredictions.forEach(applyLocalStatus);
    state.predictions.forEach(applyLocalStatus);

    closeGroupReview();
    renderAll();
  } catch(e) {
    console.error('Apply failed:', e);
  } finally {
    overlay.inert = false;
    session.applying = false;
    if (session === grmState) grmUpdateApplyLabel();
  }
}

// Keyboard handling for the modal
export function bindBurstGroupKeyboard() {
  document.addEventListener('keydown', function(e) {
    if (!/** @type {HTMLElement} */ (document.getElementById('grmOverlay')).classList.contains('open')) return;
    // The lightbox can be opened on top of this modal ("Open in Lightbox").
    // While it's open it owns the keyboard (arrows navigate photos, Esc closes
    // it via the Keymap stack) — these shortcuts must not also fire underneath,
    // invisibly moving photos to Picks/Rejects or removing them.
    var lb = /** @type {HTMLElement} */ (document.getElementById('lightboxOverlay'));
    if (lb && lb.classList.contains('active')) return;
    if ((e.target instanceof Element ? e.target.tagName : '') === 'INPUT') return;
    // The mouse-help control is focusable so keyboard users can read its
    // popover; don't let keystrokes there (e.g. Space) fall through to the
    // review shortcuts and mutate the selected photo's state.
    if (e.target instanceof Element && e.target.closest(/** @type {'div'} */ ('.grm-mouse-help'))) return;

    if (grmState.applying) return;
    if (e.key === ' ' && e.target instanceof HTMLButtonElement) return;
    if (e.key === 'Escape') { closeGroupReview(); e.preventDefault(); return; }
    if (e.key === 'ArrowUp') { grmMoveUp(); e.preventDefault(); return; }
    if (e.key === 'ArrowDown') { grmMoveDown(); e.preventDefault(); return; }
    if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') {
      stepBurstFrame(e.key === 'ArrowLeft' ? -1 : 1);
      e.preventDefault(); return;
    }
    if (!e.ctrlKey && !e.metaKey && !e.altKey) {
      const key = e.key.toLowerCase();
      if (key === 'g' || key === 'c' || key === 'v') {
        showBurstLayout(key === 'g' ? 'grid' : key === 'c' ? 'pair' : 'single');
        e.preventDefault(); return;
      }
      if (key === 'e') { toggleIdentifyEyes(); e.preventDefault(); return; }
    }
    if (e.key === 'Delete' || e.key === 'Backspace') { grmRemoveFromGroup(); e.preventDefault(); return; }
    if (e.key === ' ') { grmMoveCandidate(); e.preventDefault(); return; }
    if (e.key === '1') { grmSnapOneToOne(); e.preventDefault(); return; }
    if (e.key && e.key.toLowerCase() === 'z') { grmToggleLoupeOneToOne(); e.preventDefault(); return; }
    if (e.key && e.key.toLowerCase() === 'p' && !e.ctrlKey && !e.metaKey && !e.altKey) { grmMovePick(); e.preventDefault(); return; }
    if (e.key && e.key.toLowerCase() === 'x' && !e.ctrlKey && !e.metaKey && !e.altKey) { grmMoveReject(); e.preventDefault(); return; }
  });
}
