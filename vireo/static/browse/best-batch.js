// Browse hands ranking and all decisions off to the Best Batch page.
import { selection } from './selection-state.js';
import { showToast } from './shared.js';
import { getActiveSelection } from './selection.js';

function bestBatchSeedId() {
  if (selection.focusedPhotoId != null) return selection.focusedPhotoId;
  var ids = getActiveSelection();
  return ids.length ? ids[0] : null;
}

export function openBestBatchForIds(/** @type {number[]} */ ids, /** @type {number | null | undefined} */ seedId = undefined) {
  ids = Array.isArray(ids) ? ids.filter(function(id) { return id != null; }) : [];
  seedId = seedId || (ids.length ? ids[0] : bestBatchSeedId());
  if (!seedId) {
    showToast('Select a photo first.', 'error');
    return;
  }
  try {
    window.sessionStorage.setItem('vireo.bestBatchIds', JSON.stringify(ids));
    window.sessionStorage.setItem('vireo.bestBatchSeedId', String(seedId));
  } catch (e) {
    showToast('Could not open Best Batch for this selection.', 'error');
    return;
  }
  window.location.href = '/best-batch?photo_id=' + encodeURIComponent(seedId);
}
