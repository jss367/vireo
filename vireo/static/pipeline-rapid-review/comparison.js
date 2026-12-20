// Rapid Review keeps its staged flags and per-frame progress when comparing picks.
import { currentPhoto, decideFrame, selectPhoto } from './decisions.js';
import { photoPreviewUrl } from './photo-urls.js';
import {
  bindBurstPreviews, escapeAttr, hasGeometricEdit, renderBurstPreviews, thumbnailUrl,
} from './shared.js';
import { rapid } from './state.js';

export function renderComparison() {
  renderBurstPreviews();
  document.querySelectorAll('#grmCandidates .grm-card').forEach(node => {
    node.setAttribute('data-reviewed', String(rapid.reviewed.has(Number(node.getAttribute('data-photo-id')))));
  });
}

export function bindRapidComparison() {
  bindBurstPreviews({
    items: () => rapid.items,
    selected: () => currentPhoto()?.id ?? null,
    picks: () => rapid.picks,
    rejects: () => rapid.rejects,
    counts() {
      const remaining = rapid.items.length - rapid.reviewed.size;
      const later = rapid.reviewed.size - rapid.picks.size - rapid.rejects.size;
      const status = rapid.picks.size + ' kept · ' + rapid.rejects.size + ' rejected · ' + remaining + ' unmarked';
      return later ? status + ' · ' + later + ' for review' : status;
    },
    busy: () => rapid.applying || !rapid.seeded,
    select: selectPhoto,
    decide: decideFrame,
    thumbnail: thumbnailUrl,
    escape: escapeAttr,
    keepLayout: true, hasGeometry: hasGeometricEdit,
    preview: photoPreviewUrl, zoomed: () => rapid.zoomed,
    score: photo => photo.subject_tenengrad == null ? '' : 'S: ' + Math.round(photo.subject_tenengrad),
  });
}
