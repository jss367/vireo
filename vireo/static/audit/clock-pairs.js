// Camera Clocks compares the adjacent frames in shot order, even when their
// displayed times run backward. Folder and camera setting are separate clues.
import { escapeAttr, escapeHtml, openClockPhoto, photoThumbnailUrl } from './shared.js';

/** @param {string | null | undefined} name @param {string | null} offset */
export function zoneLabel(name, offset) {
  if (name === 'America/Los_Angeles') return 'California time';
  if (name === 'America/Sao_Paulo') return 'Brazil time';
  if (name) return name.slice(name.lastIndexOf('/') + 1).replaceAll('_', ' ') + ' time';
  return offset ? 'UTC' + offset : 'No time zone recorded';
}

/** @param {number} minutes */
export function duration(minutes) {
  const total = Math.round(Math.abs(minutes));
  const hours = Math.floor(total / 60);
  const mins = total % 60;
  return [hours && hours + (hours === 1 ? ' hour' : ' hours'), mins && mins + ' min'].filter(Boolean).join(' ') || 'under a minute';
}

/** @param {AuditClockBreak} pair */
function title(pair) {
  switch (pair.kind) {
    case 'start': return 'Where the correction starts';
    case 'end': return 'Where the correction ends';
    case 'place_start': return 'Start of the visit to the mapped place';
    case 'place_end': return 'End of the visit to the mapped place';
    case 'previous': return 'Previous time-zone change';
    case 'next': return 'Next time-zone change';
    case 'switch': return 'Camera time zone changed';
    case 'jump': {
      const back = Date.parse(pair.before.captured + 'Z') - Date.parse(pair.after.captured + 'Z');
      return back > 0 ? 'Camera clock moved back ' + duration(back / 60000) : 'Camera clock changed';
    }
  }
}

/** @param {AuditClockBreak} pair */
function gapText(pair) {
  const {before, after} = pair;
  if (!before.offset || !after.offset || before.offset === after.offset) return '';
  const gap = Date.parse(after.captured + after.offset) - Date.parse(before.captured + before.offset);
  if (gap < 0 || !Number.isFinite(gap)) return '';
  return duration(gap / 60000) + ' apart after accounting for time zones';
}

/** Read camera wall times without converting them to the computer's zone. @param {string} captured */
function clockDate(captured) {
  return new Date(captured + 'Z').toLocaleDateString('en-US',
    {month:'short', day:'numeric', year:'numeric', timeZone:'UTC'});
}

/** @param {AuditClockPhoto} photo */
function proposedTime(photo) {
  const next = photo.proposed;
  if (!next) return '';
  const day = next.captured.slice(0, 10) === photo.captured.slice(0, 10) ? '' : clockDate(next.captured) + ' · ';
  const value = day + next.captured.slice(11) + (next.offset ? ' UTC' + next.offset : '');
  return '<span class="clock-proposed">After correction · ' + escapeHtml(value) + '</span>';
}

/** Show the part of each folder path that distinguishes the two shoots.
 * @param {AuditClockBreak} pair @param {'before'|'after'} side */
function folderLabel(pair, side) {
  if (pair.before.folder === pair.after.folder) return '';
  const path = pair[side].folder;
  const left = pair.before.folder.split(/[\\/]/);
  const right = pair.after.folder.split(/[\\/]/);
  let start = 0;
  while (start < Math.min(left.length, right.length) - 1 && left[start] === right[start]) start++;
  const label = (side === 'before' ? 'Last in ' : 'First in ') + (side === 'before' ? left : right).slice(start).join(' / ');
  return '<span class="clock-path" title="' + escapeAttr(path) + '">' + escapeHtml(label) + '</span>';
}

/** @param {AuditClockPhoto} photo @param {AuditClockBreak} pair @param {boolean} before */
function caption(photo, pair, before) {
  const zone = zoneLabel(photo.zone, photo.offset);
  const changed = pair.before.offset && pair.after.offset && pair.before.offset !== pair.after.offset;
  const role = changed ? (before ? 'Last on ' : 'First on ') : '';
  const gps = photo.gps_offset && photo.gps_zone
    ? (photo.gps_offset === photo.offset ? 'Zone matches GPS' : 'GPS suggests ' + zoneLabel(photo.gps_zone, photo.gps_offset)) : '';
  const date = clockDate(photo.captured);
  return '<span class="clock-caption">' +
    '<strong>' + escapeHtml(role + zone) + '</strong>' +
    (photo.zone ? '<span class="clock-offset">UTC' + escapeHtml(photo.offset) + '</span>' : '') +
    '<span class="clock-time">' + escapeHtml(date + ' · ' + photo.captured.slice(11)) + '</span>' +
    '<span class="clock-file">' + escapeHtml(photo.filename) +
      (gps ? '<span class="clock-gps">' + escapeHtml(gps) + '</span>' : '') + '</span>' + proposedTime(photo) +
  '</span>';
}

/** @param {AuditClockBreak} pair @param {number} index @param {'before'|'after'} side */
function frame(pair, index, side) {
  const photo = pair[side];
  return '<button type="button" class="clock-frame" data-read-only data-pair="' + index + '" data-side="' + side +
      '" title="' + escapeAttr('Open ' + photo.filename + ' in the lightbox') + '">' +
    folderLabel(pair, side) +
    '<span class="clock-image"><img loading="lazy" src="' + escapeAttr(photoThumbnailUrl(photo)) +
      '" alt="' + (side === 'before' ? 'Last photo before the break' : 'First photo after the break') + '"></span>' +
    caption(photo, pair, side === 'before') +
  '</button>';
}

/** @param {AuditClockBreak} pair @param {number} index */
function comparison(pair, index) {
  const main = pair.kind === 'jump' || pair.kind === 'switch';
  const gap = main ? gapText(pair) : '';
  return '<section class="clock-pair' + (main ? ' clock-main' : '') + '">' +
    '<div class="clock-heading"><h4>' + escapeHtml(title(pair)) + '</h4>' +
      (gap ? '<span>' + escapeHtml(gap) + '</span>' : '') + '</div>' +
    '<div class="clock-frames">' + frame(pair, index, 'before') +
      '<span class="clock-arrow" aria-hidden="true">→</span>' + frame(pair, index, 'after') +
    '</div></section>';
}

/** @param {AuditClockBreak[]} pairs @param {number} findingIndex */
export function clockPairs(pairs, findingIndex) {
  return '<div class="clock-pairs" data-finding="' + findingIndex + '">' +
    pairs.map(comparison).join('') + '</div>';
}

/** @param {HTMLElement} button @param {AuditClockResult | null} data */
export function inspectPair(button, data) {
  const group = /** @type {HTMLElement} */ (button.closest('.clock-pairs'));
  const pair = data?.findings[Number(group.dataset.finding)]?.breaks?.[Number(button.dataset.pair)];
  if (pair) openClockPhoto(button.dataset.side === 'before' ? pair.before : pair.after, [pair.before, pair.after]);
}
