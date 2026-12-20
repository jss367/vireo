// The right-click menu for miss cards.
// ES module.

import { state, CATEGORY_ORDER, CATEGORY_LABELS } from './state.js';
import { buildPhotoMenu, hasContextMenu, openContextMenu, speciesMenuItems } from './shared.js';
import { openMiss, openPhotoInBrowse } from './photo-open.js';
import { bulkFlagSelection, bulkUnflagSelection, flagFocusedMiss, missMemberships, unflagMiss } from './flagging.js';
import { clearSelection, setSelected } from './selection.js';
import { setFocused } from './keyboard.js';

/** @param {number} photoId @param {MissCategory} cat @param {number} idx */ function buildMissContextMenu(photoId, cat, idx) {
  const ids = Array.from(state.selection);
  const memberships = missMemberships(ids);
  const single = ids.length === 1;
  const items = buildPhotoMenu(ids, {
    browse: () => openPhotoInBrowse(photoId),
    lightbox: () => openMiss(cat, idx),
    previewClickedPhoto: true,
    flag: flag => single ? flagFocusedMiss(photoId, flag) : bulkFlagSelection(flag, ids),
  });
  if (single) items.push(...speciesMenuItems(photoId));
  const guard = {disabled: state.previewActive, disabledHint: 'Save or reset the preview first'};
  items.push({separator: true},
    {label: 'Remove this photo from ' + CATEGORY_LABELS[cat], ...guard,
      onClick: () => unflagMiss(cat, photoId)},
    {label: 'Remove ' + (single ? 'photo' : 'selection') + ' from all miss categories', ...guard,
      onClick: () => bulkUnflagSelection(memberships)});
  return [{heading: ids.length.toLocaleString() + (single ? ' photo' : ' photos selected')}, ...items];
}

export function bindMissContextMenu() {
  document.addEventListener('contextmenu', function(e) {
    if (!(e.target instanceof Element)) return;
    var card = e.target.closest(/** @type {'div'} */ ('.miss-card'));
    if (!card || !card.dataset.photoId) return;
    if (e.target.closest('.vireo-ctx-menu')) return;
    e.preventDefault();
    e.stopPropagation();
    var photoId = parseInt(card.dataset.photoId, 10);
    var cat = /** @type {MissCategory} */ (card.dataset.cat);
    var idx = parseInt(card.dataset.idx || '', 10);
    if (isNaN(photoId) || !CATEGORY_ORDER.includes(/** @type {MissCategory} */ (cat)) || isNaN(idx)) return;
    setFocused(cat, idx);
    if (!state.selection.has(photoId)) {
      clearSelection();
      setSelected(photoId, true);
    }
    if (hasContextMenu()) {
      openContextMenu(e, buildMissContextMenu(photoId, cat, idx));
    }
  });
}
