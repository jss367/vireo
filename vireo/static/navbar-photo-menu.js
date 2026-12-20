// The default menu for a catalog photo. Grids with a selection or staged
// edits call buildPhotoMenu themselves. The window listener runs after those
// handlers and covers plain thumbnails, including ones rendered after load.
import { openContextMenu, openInBrowse, openPhotoDestination } from './navbar-report-context-menu.js';
import { nativeMenuSetPhotoIdsOverride, safeFetch, showRevealFeedback, showToast } from './navbar-shared-helpers.js';
import { findSimilar } from './navbar-similar-photos.js';
import { openLightbox } from './lightbox/navigation.js';
import { closeLightbox } from './lightbox/controls.js';
import { _lbApplyFlag } from './lightbox/flags.js';
import { submitToInat, submitToInatBatch } from './lightbox/inat.js';
import { vireoEditNav } from './navbar-edit-nav.js';

/** @param {number[]} ids @param {'rating' | 'color_label'} field @param {number | string | null} value */
async function saveMetadata(ids, field, value) {
  const label = field === 'rating' ? 'Rating' : 'Color label';
  try {
    /** @type {{ok: boolean, updated: number}} */
    const result = await safeFetch('/api/batch/' + field, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: ids, [field === 'rating' ? 'rating' : 'color']: value}),
    });
    if (!result.ok || result.updated !== ids.length) {
      showToast('The server did not confirm the ' + label.toLowerCase() + ' for every photo.', 'warning');
      return;
    }
    showToast(label + ' updated', 'success');
  } catch { /* safeFetch reports the failure. */ }
}

/** @param {number[]} ids @param {number} value */
function rate(ids, value) {
  const hook = Vireo.pageHook('setRatingFor') || Vireo.pageHook('setReviewRating');
  return hook && ids.length === 1 && ids[0] ? hook(ids[0], value) : saveMetadata(ids, 'rating', value);
}

/** @param {number[]} ids @param {string | null} value */
function color(ids, value) {
  const hook = Vireo.pageHook('setColorLabelFor');
  return hook && ids.length === 1 && ids[0] ? hook(ids[0], value) : saveMetadata(ids, 'color_label', value);
}

/** @param {number} id */
async function reveal(id) {
  const hook = Vireo.pageHook('revealPhoto') || Vireo.pageHook('revealReviewPhoto');
  if (hook) return hook(id);
  try {
    showRevealFeedback(await safeFetch('/api/files/reveal', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_id: id}),
    }, {toast: false}));
  } catch (error) {
    showToast('Reveal failed: ' + (error instanceof Error ? error.message : 'Request failed'), 'error');
  }
}

/** @param {number[]} ids */
async function copyPaths(ids) {
  const hook = Vireo.pageHook('copyPhotoPaths');
  if (hook) return hook(ids);
  try {
    const paths = await Promise.all(ids.map(async id => {
      /** @type {{path?: string}} */
      const photo = await safeFetch('/api/photos/' + id, {}, {toast: false});
      if (!photo.path?.trim()) throw new Error('Missing photo path');
      return photo.path;
    }));
    await navigator.clipboard.writeText(paths.join('\n'));
    showToast(paths.length === 1 ? 'Path copied' : 'Paths copied', 'success');
  } catch {
    showToast('Could not copy the photo path. Check file and clipboard access.', 'error');
  }
}

/** @param {number} id @param {string} [filename] */
function viewPhoto(id, filename) {
  const options = Vireo.pageHook('getLightboxOpenOptions')?.(id) || undefined;
  openLightbox(id, filename || '', [{id, filename: filename || ''}], options);
}

/** @param {number} id @param {PhotoMenuOptions} options */
function editPhoto(id, options) {
  if (openPhotoDestination(id, '/edit/' + id)) {
    vireoEditNav.setList(options.editList?.() || [id], id);
    vireoEditNav.setLastPhoto(id);
  }
}

/** @param {number} id @param {PhotoDialog} action */
function openDialog(id, action) {
  if (action === 'export') {
    const open = Vireo.pageHook('openPhotoExportModal');
    if (open) return open([id]);
  } else {
    const open = Vireo.pageHook(action === 'keyword' ? 'batchAddKeyword' : 'addToCollection');
    if (open) {
      if (document.getElementById('lightboxOverlay')?.classList.contains('active')) closeLightbox();
      nativeMenuSetPhotoIdsOverride([id]);
      return open();
    }
  }
  // Browse owns these dialogs on pages without their own implementation.
  // Only open the form. The user still reviews and confirms in Browse.
  return openInBrowse(id, action);
}

/** @param {number[]} ids @param {PhotoMenuOptions} options */
function writeHint(ids, options) {
  const hint = options.readOnlyHint;
  const local = typeof hint === 'function' ? hint() : hint;
  if (local) return local;
  const getOptions = Vireo.pageHook('getLightboxOpenOptions');
  if (!getOptions) return;
  for (const id of ids) {
    const state = getOptions(id);
    if (state?.readOnly) return state.readOnlyMessage || 'This photo is read-only';
  }
}

/** @param {number[]} ids @param {PhotoMenuOptions} options */
function photoActions(ids, options) {
  // A grid keeps the captured selection. The lightbox can advance while the
  // menu is open, so it supplies the identity of the visible frame at use time.
  /** @param {(id:number, photos:number[]) => unknown} run @param {boolean} [write] */
  function action(run, write = false) {
    return () => {
      const id = options.currentId ? options.currentId() : ids[0];
      if (!id) return;
      const photos = options.currentId ? [id] : ids;
      if (write) {
        const reason = writeHint(photos, options);
        if (reason) return showToast(reason, 'warning');
      }
      return run(id, photos);
    };
  }
  return action;
}

/**
 * @param {PhotoMenuOptions} options
 * @param {ReturnType<typeof photoActions>} action
 * @param {string | undefined} reason
 * @returns {PhotoMenuItem[]}
 */
function chipRows(options, action, reason) {
  const guard = {disabled: !!reason, disabledHint: reason};
  /** @param {string | null} c @param {string} name */
  function colorChip(c, name) {
    return {...guard, label: c ? '●' : '○', color: c, colorBaseTitle: name,
      title: c && window.VireoColorLabels ? window.VireoColorLabels.title(c, name) : name,
      onClick: action((_, ids) => options.color ? options.color(c) : color(ids, c), true)};
  }
  /** @param {VireoHookFlag} value @param {string} label @param {string} title */
  function flagChip(value, label, title) {
    return {...guard, label, title, onClick: action((_, ids) => {
      if (options.flag) return options.flag(value);
      ids.forEach(id => _lbApplyFlag(id, value));
    }, true)};
  }
  return [
    {chips: [0, 1, 2, 3, 4, 5].map(n => ({...guard, label: n ? String(n) : '☆',
      title: n ? 'Rate ' + n : 'No rating',
      onClick: action((_, photos) => options.rate ? options.rate(n) : rate(photos, n), true)}))},
    {chips: [colorChip(null, 'No color'), colorChip('red', 'Red'), colorChip('yellow', 'Yellow'),
      colorChip('green', 'Green'), colorChip('blue', 'Blue'), colorChip('purple', 'Purple')]},
    {chips: [flagChip('flagged', '⚑', 'Flag as pick'), flagChip('rejected', '✕', 'Reject'),
      flagChip('none', '○', 'Clear flag')]},
  ];
}

/** @type {Window['buildPhotoMenu']} */
export function buildPhotoMenu(photoIds, options = {}) {
  const ids = [...new Set(photoIds)];
  const id = ids[0];
  if (!id || !ids.every(pid => Number.isSafeInteger(pid) && pid > 0)) return [];
  const action = photoActions(ids, options);
  const single = ids.length === 1 ? undefined : 'Select a single photo';
  const unavailable = options.unavailableHint;
  const readOnly = unavailable || writeHint(ids, options);
  const navigation = Vireo.pageHook('getLightboxBrowseDisabledHint')?.(id, typeof isTauri === 'function' && isTauri()) || undefined;
  const dialog = navigation || single;
  // A native inspection dialog would obscure a second overlay.
  /** @param {() => unknown} run */
  function overlay(run) {
    return () => {
      options.previewDialog?.close();
      return run();
    };
  }
  /** @type {PhotoMenuItem[]} */
  const items = chipRows(options, action, readOnly);
  /** @param {string} label @param {string | undefined} hint @param {() => unknown} onClick */
  function add(label, hint, onClick) {
    const reason = unavailable || hint;
    items.push({label, disabled: !!reason, disabledHint: reason, onClick});
  }
  items.push({separator: true});
  if (options.here !== 'browse') {
    add('Open in Browse', single || navigation, options.browse || action(pid => openInBrowse(pid)));
  }
  if (options.here !== 'lightbox') {
    add('Open in Lightbox', single || options.lightboxHint, overlay(options.lightbox || action(pid => viewPhoto(pid, options.filename))));
  }
  if (options.here !== 'editor') {
    add('Edit Photo', readOnly || single || options.editHint || navigation, action(options.edit || (pid => editPhoto(pid, options)), true));
  }
  add('Find Similar', single, overlay(options.similar || action(findSimilar)));
  // A library-wide duplicate can be revealed through its scoped endpoint
  // even when the workspace cannot open or modify it.
  const revealLabel = window.VIREO_REVEAL_LABEL || 'Reveal in Folder';
  if (options.reveal && unavailable) items.push({label: revealLabel, onClick: options.reveal});
  else add(revealLabel, single, options.reveal || action(reveal));
  add(ids.length === 1 ? 'Copy Path' : 'Copy Paths', undefined, options.copy || action((_, photos) => copyPaths(photos)));
  items.push({separator: true});
  add('Add Keyword…', readOnly || (options.keyword ? undefined : Vireo.pageHook('batchAddKeyword') ? single : dialog),
    action(options.keyword || (pid => openDialog(pid, 'keyword')), true));
  add('Add to Collection…', readOnly || (options.collection ? undefined : Vireo.pageHook('addToCollection') ? single : dialog),
    action(options.collection || (pid => openDialog(pid, 'collection')), true));
  add('Export…', readOnly || options.exportHint || (options.exportPhotos ? undefined : Vireo.pageHook('openPhotoExportModal') ? single : dialog),
    action(options.exportPhotos || (pid => openDialog(pid, 'export')), true));
  add('Send to iNaturalist', readOnly || options.sendHint, overlay(action(options.send || ((pid, photos) =>
    photos.length === 1 ? submitToInat(pid) : submitToInatBatch(photos)), true)));
  return items;
}

// Prefer explicit catalog identity (including a crop or a blob preview).
// Only recognize same-origin Vireo photo URLs. Video IDs, duplicate-only
// thumbnails and unrelated images must never become editable photo targets.
/** @param {Element} target */
function photoTarget(target) {
  if (target.closest('input, textarea, select, [contenteditable], .vireo-ctx-menu, .grid-card.offline, [data-photo-menu="off"], .dup-card, #lightboxOverlay')) return null;
  const image = target.closest('img');
  const card = target.closest('[data-photo-id]');
  const control = target.closest('button, a');
  if (!image && control && control !== card) return null;
  // A keeper thumbnail inside another photo's card belongs to the keeper.
  if (image?.src && image !== card) {
    let url;
    try { url = new URL(image.src, document.baseURI); } catch { return null; }
    if (url.origin !== location.origin) return null;
    const match = /^\/(?:thumbnails\/(\d+)\.jpg|photos\/(\d+)\/(?:preview|full|original|crop|focus-crop))$/.exec(url.pathname);
    if (match) return {id: Number(match[1] || match[2]), filename: image.alt};
  }
  if (card && (image || card.querySelector('img'))) {
    return {id: Number(card.getAttribute('data-photo-id')), filename: card.getAttribute('data-filename') || image?.alt};
  }
  return null;
}

/** @param {MouseEvent} event */
function onPhotoContextMenu(event) {
  if (event.defaultPrevented || !(event.target instanceof Element)) return;
  const previewDialog = event.target.closest('dialog');
  if (previewDialog && !previewDialog.hasAttribute('data-photo-preview')) return;
  const target = photoTarget(event.target);
  if (!target || !Number.isSafeInteger(target.id) || target.id < 1) return;
  event.preventDefault();
  const options = Vireo.pageHook('getPhotoMenuOptions')?.(target.id, event.target);
  // Reuse the page's ordinary click when it opens a lightbox with its own
  // list, e.g. all the photos for a species, or a Find Similar result set.
  const opener = event.target.closest('[data-photo-lightbox]');
  const lightbox = opener instanceof HTMLElement && Number(opener.dataset.photoId) === target.id
    ? () => opener.click() : undefined;
  openContextMenu(event, buildPhotoMenu([target.id], {
    filename: target.filename, lightbox, previewDialog: previewDialog || undefined, ...options,
  }));
}

window.addEventListener('contextmenu', onPhotoContextMenu);
