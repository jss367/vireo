// Decisions: the current photo, its zone, pick/reject/review, clear, undo,
// advancing to the next unreviewed photo, and selecting a photo.
// ES module.

import { renderAll } from './render.js';
import { rapid } from './state.js';
import { comparisonItems, focusBurstFrame, stepBurstFrame, syncProvisionalFlag } from './shared.js';
import { resetRapidZoom } from './zoom.js';

export function currentPhoto() {
  if (rapid.currentIndex < 0 || rapid.currentIndex >= rapid.items.length) return null;
  return rapid.items[rapid.currentIndex];
}

/** @param {number} id @returns {RapidZone} */
export function zoneFor(id) {
  if (rapid.picks.has(id)) return 'pick';
  if (rapid.rejects.has(id)) return 'reject';
  return 'review';
}

/** @param {number} id @param {RapidZone} zone */
export function setZone(id, zone) {
  rapid.picks.delete(id);
  rapid.rejects.delete(id);
  if (zone === 'pick') rapid.picks.add(id);
  else if (zone === 'reject') rapid.rejects.add(id);
  syncProvisionalFlag(id, zone);
}

/** @param {number} id @param {RapidZone} zone @param {boolean} advance @param {boolean} reviewed */
function recordDecision(id, zone, advance, reviewed) {
  const index = rapid.items.findIndex(p => p.id === id);
  if (index < 0 || rapid.applying || !rapid.seeded) return;
  rapid.history.push({
    id, prevZone: zoneFor(id), prevReviewed: rapid.reviewed.has(id),
    prevTouched: rapid.touched.has(id), prevIndex: rapid.currentIndex,
  });
  rapid.currentIndex = index;
  setZone(id, zone);
  if (reviewed) rapid.reviewed.add(id);
  else rapid.reviewed.delete(id);
  rapid.touched.add(id);
  if (advance && advanceToNext()) return;
  resetRapidZoom();
  renderAll();
  if (advance) revealCurrent();
}

/** @param {RapidZone} zone */
export function decideCurrent(zone) {
  const photo = currentPhoto();
  if (photo) recordDecision(photo.id, zone, true, true);
}

/** @param {number} id @param {string} action */
export function decideFrame(id, action) {
  const zone = action === 'keep' ? 'pick' : action === 'reject' ? 'reject' : 'review';
  recordDecision(id, zone, false, action !== 'clear');
}

export function clearCurrent() {
  const photo = currentPhoto();
  if (photo) decideFrame(photo.id, 'clear');
}

function revealCurrent() {
  document.querySelector('#grmCandidates .current')?.scrollIntoView({block: 'nearest'});
}

export function nextUnmarkedFrame() {
  const items = comparisonItems();
  const index = items.findIndex(p => p.id === currentPhoto()?.id);
  const ordered = items.slice(index + 1).concat(items.slice(0, index));
  return ordered.find(p => !rapid.reviewed.has(p.id) || isPendingLater(p));
}

// In For later, a saved "later" frame stays reviewed (its confirmation is
// real) but is still waiting for a decision until this session touches it.
/** @param {RapidPhoto} p */
function isPendingLater(p) {
  return rapid.queue.filter === 'later' && !rapid.touched.has(p.id) &&
    zoneFor(p.id) === 'review' && p.flag_confirmation_status === 'confirmed';
}

function advanceToNext() {
  const target = nextUnmarkedFrame();
  if (!target) return false;
  focusBurstFrame(target.id);
  return true;
}

export function nextUnmarked() {
  if (!rapid.seeded || rapid.applying) return;
  advanceToNext();
}

export function undoLast() {
  if (!rapid.seeded || !rapid.history.length || rapid.applying) return;
  var entry = /** @type {RapidHistory} */ (rapid.history.pop());
  setZone(entry.id, entry.prevZone);
  if (entry.prevReviewed) rapid.reviewed.add(entry.id);
  else rapid.reviewed.delete(entry.id);
  if (entry.prevTouched) rapid.touched.add(entry.id);
  else rapid.touched.delete(entry.id);
  rapid.currentIndex = entry.prevIndex;
  resetRapidZoom();
  renderAll();
  revealCurrent();
}

/** @param {number} delta */
export function moveRapidPhoto(delta) {
  if (!rapid.seeded || rapid.applying) return;
  stepBurstFrame(delta);
}

/** @param {number} id */
export function selectPhoto(id) {
  var idx = rapid.items.findIndex(function(p) { return p.id === id; });
  if (idx >= 0) {
    rapid.currentIndex = idx;
    resetRapidZoom();
    renderAll();
  }
}
