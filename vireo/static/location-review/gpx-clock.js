// Adjust only the instant at which Vireo looks up the track position.
import { formatNumber } from './format.js';

const MAX_SHIFT = 7 * 86400;

/** @param {string} text */
function durationSeconds(text) {
  if (!text) return 0;
  if (/^\d+$/.test(text)) return Number(text);
  const parts = /^(\d{1,3}):([0-5]\d):([0-5]\d)$/.exec(text);
  return parts ? Number(parts[1]) * 3600 + Number(parts[2]) * 60 + Number(parts[3]) : NaN;
}

/** @param {number} shift */
function durationLabel(shift) {
  const total = Math.abs(shift);
  const parts = [Math.floor(total / 3600), Math.floor(total / 60) % 60, total % 60];
  return parts.map(n => String(n).padStart(2, '0')).join(':');
}

/** @param {string} time */
export function displayTime(time) {
  return time.replace('T', ' ').replace(/([+-]\d\d:\d\d)$/, ' UTC$1');
}

/** @param {GpxPreview} result */
export function previewSummary(result) {
  const [start, end] = result.track_range.map(t => displayTime(t).replace(' UTC+00:00', ''));
  const info = /** @type {HTMLElement} */ (document.getElementById('gpxTrackInfo'));
  info.textContent = 'Track in UTC · ' + start + (start === end ? '' : ' – ' + end);
  const parts = [formatNumber(result.matches.length) + ' matched'];
  if (result.clock_shift_seconds) {
    parts.push(formatNumber(result.gained) + ' newly matched', formatNumber(result.lost) + ' no longer matched');
  }
  for (const [why, count] of Object.entries(result.skipped)) parts.push(why + ' (' + formatNumber(count) + ')');
  return parts.join(' · ');
}

/** @param {() => void} invalidate */
export function bindGpxClock(invalidate) {
  /** @param {string} id */
  const el = id => /** @type {HTMLElement} */ (document.getElementById(id));
  const panel = /** @type {HTMLDetailsElement} */ (el('gpxClock'));
  const mode = /** @type {HTMLSelectElement} */ (el('gpxClockMode'));
  const duration = /** @type {HTMLInputElement} */ (el('gpxDuration'));
  const camera = /** @type {HTMLInputElement} */ (el('gpxCameraTime'));
  const actual = /** @type {HTMLInputElement} */ (el('gpxActualTime'));
  const hint = el('gpxClockHint');

  function read() {
    const compare = mode.value === 'reference';
    el('gpxReference').hidden = !compare;
    el('gpxDurationLabel').hidden = compare;
    // datetime-local's numeric values represent the entered wall times.
    // Applying the computer's time zone here could introduce a DST jump.
    const shift = compare ? (actual.valueAsNumber - camera.valueAsNumber) / 1000
      : (mode.value === 'fast' ? -1 : 1) * durationSeconds(duration.value.trim());
    const valid = Number.isInteger(shift) && Math.abs(shift) <= MAX_SHIFT;
    const label = shift ? (shift < 0 ? 'Subtract ' : 'Add ') + durationLabel(shift) : 'Off';
    el('gpxClockValue').textContent = valid ? label : 'Check times';
    hint.classList.toggle('invalid', !valid && (!compare || !!(actual.value && camera.value)));
    if (!valid) {
      hint.textContent = compare && (!camera.value || !actual.value)
        ? 'Enter both readings for the same moment in the same time zone.'
        : 'Enter a whole-second difference of up to seven days, such as 00:01:30 or 90.';
      return null;
    }
    hint.textContent = (compare ? 'Use the same time zone for both clocks. ' : '') +
      (shift ? label + ' for this track only.' : 'Use the recorded time for this track.') +
      ' Photo timestamps stay unchanged.';
    return shift;
  }

  function clear() {
    mode.value = 'slow';
    duration.value = camera.value = actual.value = '';
    read();
  }

  panel.addEventListener('input', read);
  el('gpxResetClock').addEventListener('click', () => { clear(); invalidate(); });
  let hadTrack = false;
  el('gpxFile').addEventListener('input', () => {
    el('gpxTrackInfo').textContent = '';
    if (hadTrack) clear();
    hadTrack = true;
  });
  read();
  return {
    correction() {
      const shift = read();
      if (shift === null) {
        panel.open = true;
        (mode.value === 'reference' ? (camera.value ? actual : camera) : duration).focus();
      }
      return shift;
    },
    collapse() { panel.open = false; },
    close() { clear(); panel.open = false; el('gpxTrackInfo').textContent = ''; },
  };
}
