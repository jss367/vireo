// Queue rows change with the session. Photo decisions update the existing
// comparison cards and inspector in place, preserving the scroll position.
import { renderComparison } from './comparison.js';
import { renderApplyState } from './apply-diff.js';
import { currentPhoto, zoneFor } from './decisions.js';
import { photoOriginalUrl, photoPreviewUrl } from './photo-urls.js';
import { sessionReasonChips } from './queue-filters.js';
import { renderQueueControls } from './queue.js';
import { escapeHtml } from './shared.js';
import { QUEUE_FILTERS, rapid } from './state.js';
import { applyRapidZoomLayout, resetRapidZoom } from './zoom.js';

/** @param {string[]} labels */
function reasonChips(labels) {
  return labels.map(label => '<span class="reason-chip">' + escapeHtml(label) + '</span>').join('');
}

export function renderBurstList() {
  renderQueueControls();
  if (!rapid.sessions.length) {
    var queue = QUEUE_FILTERS[rapid.queue.filter] || QUEUE_FILTERS.all;
    /** @type {HTMLElement} */ (document.getElementById('burstList')).innerHTML = '<div class="empty-state" style="padding:16px 4px;">' + escapeHtml(queue.empty) + '</div>';
    return;
  }
  var html = rapid.sessions.map(function(s, idx) {
    var active = idx === rapid.sessionIndex ? ' active' : '';
    var chips = reasonChips(sessionReasonChips(s));
    return '<button class="burst-row' + active + '" data-rapid-session="' + idx + '">' +
      '<span class="burst-row-main">' + escapeHtml(s.title) + '</span>' +
      '<span class="burst-row-count">' + s.ids.length + '</span>' +
      '<span class="burst-row-sub">' + escapeHtml(s.subtitle) + '</span>' +
      '<span class="burst-row-chips">' + chips + '</span>' +
      '</button>';
  }).join('');
  const list = /** @type {HTMLElement} */ (document.getElementById('burstList'));
  list.innerHTML = html;
  list.querySelector?.('.active')?.scrollIntoView({block: 'nearest'});
}

export function renderAll() {
  renderCurrent();
  renderComparison();
  const counts = {pickCount: rapid.picks.size, rejectCount: rapid.rejects.size,
    reviewCount: rapid.items.length - rapid.picks.size - rapid.rejects.size};
  for (const [id, value] of Object.entries(counts)) {
    /** @type {HTMLElement} */ (document.getElementById(id)).textContent = String(value);
  }
  const progress = /** @type {HTMLProgressElement} */ (document.getElementById('frameProgress'));
  progress.max = rapid.items.length || 1;
  progress.value = rapid.reviewed.size;
  const active = document.querySelector('.burst-row.active .burst-row-chips');
  if (active) {
    const session = rapid.sessions[rapid.sessionIndex];
    const chips = rapid.history.length ? [rapid.reviewed.size + ' of ' + rapid.items.length + ' reviewed']
      : session ? sessionReasonChips(session) : [];
    active.innerHTML = reasonChips(chips);
  }
  renderApplyState();
}

export function renderCurrent() {
  var session = rapid.sessions[rapid.sessionIndex];
  /** @type {HTMLElement} */ (document.getElementById('burstTitle')).textContent = session ? session.title : 'Review queues';
  var subtitle = /** @type {HTMLElement} */ (document.getElementById('burstSubtitle'));
  if (rapid.loadError) {
    subtitle.innerHTML = 'Failed to load burst state. <button type="button" class="rapid-inline-btn" data-rapid-retry>Retry</button>';
  } else {
    var queue = QUEUE_FILTERS[rapid.queue.filter] || QUEUE_FILTERS.all;
    var position = session ? ((rapid.sessionIndex + 1) + ' of ' + rapid.sessions.length + ' in ' + queue.label) : '';
    subtitle.textContent = session ? (position + ' - ' + session.subtitle) : '';
  }
  var p = currentPhoto();
  var img = /** @type {HTMLImageElement} */ (document.getElementById('currentPhoto'));
  var empty = /** @type {HTMLElement} */ (document.getElementById('stageEmpty'));
  var pill = /** @type {HTMLElement} */ (document.getElementById('statusPill'));
  if (!p) {
    resetRapidZoom();
    img.removeAttribute('src');
    delete img.dataset.photoId;
    img.style.display = 'none';
    empty.style.display = '';
    empty.textContent = rapid.items.length ? 'Burst complete' : 'No active photo';
    pill.style.display = 'none';
    /** @type {HTMLElement} */ (document.getElementById('filename')).textContent = rapid.items.length ? 'Ready to apply' : '-';
    /** @type {HTMLElement} */ (document.getElementById('metricQuality')).textContent = '-';
    /** @type {HTMLElement} */ (document.getElementById('metricSharpness')).textContent = '-';
    /** @type {HTMLElement} */ (document.getElementById('metricLabel')).textContent = '-';
    /** @type {HTMLElement} */ (document.getElementById('metricReviewed')).textContent = rapid.reviewed.size + '/' + rapid.items.length;
    return;
  }
  img.dataset.photoId = String(p.id);
  img.style.display = '';
  var shouldZoom = rapid.zoomed && rapid.zoomPhotoId === p.id;
  var src = shouldZoom ? photoOriginalUrl(p.id) : photoPreviewUrl(p.id);
  img.title = shouldZoom ? 'Click to fit image' : 'Click for 1:1 zoom';
  if (img.getAttribute('src') !== src) img.src = src;
  applyRapidZoomLayout();
  empty.style.display = 'none';
  var zone = zoneFor(p.id);
  pill.style.display = rapid.seeded ? '' : 'none';
  pill.className = 'status-pill ' + zone;
  pill.textContent = zone === 'pick' ? 'Pick' : zone === 'reject' ? 'Reject' : 'Review';
  /** @type {HTMLElement} */ (document.getElementById('filename')).textContent = p.filename || ('Photo ' + p.id);
  /** @type {HTMLElement} */ (document.getElementById('metricQuality')).textContent = p.quality_composite != null ? Number(p.quality_composite).toFixed(3) : '-';
  /** @type {RapidTextOutput} */ (/** @type {HTMLElement} */ (document.getElementById('metricSharpness'))).textContent = p.subject_tenengrad != null ? Math.round(p.subject_tenengrad) : '-';
  /** @type {HTMLElement} */ (document.getElementById('metricLabel')).textContent = p.label || '-';
  /** @type {HTMLElement} */ (document.getElementById('metricReviewed')).textContent = rapid.reviewed.size + '/' + rapid.items.length;
}
