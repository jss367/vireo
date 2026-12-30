// The default menu for a catalog photo. Grids with a selection or staged
// edits call buildPhotoMenu themselves. The window listener runs after those
// handlers and covers plain thumbnails, including ones rendered after load.
import { openContextMenu, openInBrowse, openPhotoDestination } from './navbar-report-context-menu.js';
import { nativeMenuSetPhotoIdsOverride, safeFetch, showRevealFeedback, showToast } from './navbar-shared-helpers.js';
import { closeSimilar, findSimilar } from './navbar-similar-photos.js';
import { openLightbox } from './lightbox/navigation.js';
import { closeLightbox } from './lightbox/controls.js';
import { photoFlagTitles } from './shortcuts/labels.js';
import { _lbApplyFlag } from './lightbox/flags.js';
import { submitToInat, submitToInatBatch } from './lightbox/inat.js';
import { vireoEditNav } from './navbar-edit-nav.js';

/** @param {number[]} ids @param {'rating' | 'color_label'} field @param {number | string | null} value
 * @param {boolean} [requireEditable] */
async function saveMetadata(ids, field, value, requireEditable) {
  const label = field === 'rating' ? 'Rating' : 'Color label';
  try {
    /** @type {{ok: boolean, updated: number}} */
    const result = await safeFetch('/api/batch/' + field, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: ids, [field === 'rating' ? 'rating' : 'color']: value, require_editable: requireEditable}),
    });
    if (!result.ok || result.updated !== ids.length) {
      showToast('The server did not confirm the ' + label.toLowerCase() + ' for every photo.', 'warning');
      return false;
    }
    document.dispatchEvent(new CustomEvent('photo:metadatachanged', {
      detail: {photoIds: ids, field, value},
    }));
    showToast(label + ' updated', 'success');
    return true;
  } catch { return false; /* safeFetch reports the failure. */ }
}

/** @param {number[]} ids @param {number} value @param {boolean} [requireEditable] */
export function ratePhotos(ids, value, requireEditable) {
  const hook = Vireo.pageHook('setRatingFor') || Vireo.pageHook('setReviewRating');
  return hook && ids.length === 1 && ids[0] ? hook(ids[0], value) : saveMetadata(ids, 'rating', value, requireEditable);
}

/** @param {number[]} ids @param {string | null} value */
function color(ids, value) {
  const hook = Vireo.pageHook('setColorLabelFor');
  if (hook && ids.length === 1 && ids[0]) return hook(ids[0], value);
  const options = Vireo.pageHook('getLightboxOpenOptions');
  const requireEditable = options && ids.some(id => options(id)?.requireEditable);
  return saveMetadata(ids, 'color_label', value, requireEditable || undefined);
}

/** @param {number} id */
function reveal(id) {
  const hook = Vireo.pageHook('revealPhoto') || Vireo.pageHook('revealReviewPhoto');
  return hook ? hook(id) : revealFile('/api/files/reveal', {photo_id:id});
}

/** @param {string} url @param {object} body */
async function revealFile(url, body) {
  try {
    showRevealFeedback(await safeFetch(url, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    }, {toast: false}));
  } catch (error) {
    showToast('Reveal failed: ' + (error instanceof Error ? error.message : 'Request failed'), 'error');
  }
}

/** @param {number} id @param {PhotoMenuOptions} options @param {string} label
 * @returns {Promise<PhotoMenuItem[]>} */
async function jpegActions(id, options, label) {
  const base = '/api/photos/' + id;
  /** @type {{paired_jpeg:boolean, jpeg_export:string|null}} */
  let targets;
  try {
    targets = await safeFetch(base + '/reveal-targets', {}, {toast:false});
  } catch {
    // The original command is still usable if the optional lookup failed.
    return [];
  }
  const current = () => !options.currentId || options.currentId() === id;
  if (!current()) return [];
  /** @type {PhotoMenuItem[]} */
  const items = [];
  if (targets.paired_jpeg) items.push({
    label:label.replace(' in ', ' paired JPEG in '),
    onClick:() => current() && revealFile('/api/files/reveal', {photo_id:id, target:'paired_jpeg'}),
  });
  const exportId = targets.jpeg_export;
  if (exportId) items.push({
    label:label.replace(' in ', ' latest JPEG export in '),
    onClick:() => current() && revealFile(base + '/exports/' + encodeURIComponent(exportId) + '/reveal', {}),
  });
  return items;
}

/** @param {number[]} ids */
export async function copyPaths(ids) {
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
  // A new tab inherits a snapshot of sessionStorage at window.open().
  vireoEditNav.setList(options.editList?.() || [id], id);
  vireoEditNav.setLastPhoto(id);
  openPhotoDestination(id, '/edit/' + id);
}

/** @param {number[]} ids @param {PhotoDialog} action @param {PhotoMenuOptions} options */
export function openDialog(ids, action, options = {}) {
  const reason = writeHint(ids, options);
  if (reason) return showToast(reason, 'warning');
  if (action === 'export') {
    const open = Vireo.pageHook('openPhotoExportModal');
    if (open) {
      options.closePreview?.();
      return open(ids);
    }
  } else {
    const open = Vireo.pageHook(action === 'keyword' ? 'batchAddKeyword' : 'addToCollection');
    if (open) {
      options.closePreview?.();
      if (document.getElementById('lightboxOverlay')?.classList.contains('active')) closeLightbox();
      nativeMenuSetPhotoIdsOverride(ids);
      return open();
    }
  }
  // Browse owns these dialogs on pages without their own implementation.
  // Only open the form. The user still reviews and confirms in Browse.
  if (ids.length === 1 && ids[0]) return openInBrowse(ids[0], action);
  showToast('Select a single photo to open this dialog in Browse.', 'warning');
}

/**
 * Why these photos refuse a write, if they do. A rating, flag or color label
 * is a `mark`, which a read-only photo still takes when its page says so.
 * @param {number[]} ids @param {PhotoMenuOptions} options @param {boolean} [mark]
 */
function writeHint(ids, options, mark = false) {
  const hint = options.readOnlyHint;
  const local = typeof hint === 'function' ? hint() : hint;
  const open = typeof options.marksEditable === 'function' ? options.marksEditable() : options.marksEditable;
  if (local) return mark && open ? undefined : local;
  const getOptions = Vireo.pageHook('getLightboxOpenOptions');
  if (!getOptions) return;
  for (const id of ids) {
    const state = getOptions(id);
    if (state?.readOnly && !(mark && state.marksEditable)) return state.readOnlyMessage || 'This photo is read-only';
  }
}

/** @param {number[]} ids @param {PhotoMenuOptions} options */
function photoActions(ids, options) {
  // A grid keeps the captured selection. The lightbox can advance while the
  // menu is open, so it supplies the identity of the visible frame at use time.
  /** @param {(id:number, photos:number[]) => unknown} run @param {boolean | 'mark'} [write] */
  function action(run, write = false) {
    return () => {
      const id = options.currentId ? options.currentId() : ids[0];
      if (!id) return;
      const photos = options.currentId ? [id] : ids;
      if (write) {
        const reason = writeHint(photos, options, write === 'mark');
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
 * @param {boolean} staged
 * @returns {PhotoMenuItem[]}
 */
function chipRows(options, action, reason, staged) {
  const guard = {disabled: !!reason, disabledHint: reason};
  // A chip shows only a glyph, so its tooltip and accessible name say what a
  // click does.
  /** @param {string | null} c @param {string} name */
  function colorChip(c, name) {
    return {...guard, label: c ? '●' : '○', color: c, colorBaseTitle: name,
      title: c && window.VireoColorLabels ? window.VireoColorLabels.title(c, name) : name,
      onClick: action((_, ids) => options.color ? options.color(c) : color(ids, c), 'mark')};
  }
  /** @param {VireoHookFlag} value @param {string} label @param {string} title */
  function flagChip(value, label, title) {
    return {...guard, label, title, onClick: action((_, ids) => {
      if (options.flag) return options.flag(value);
      ids.forEach(id => _lbApplyFlag(id, value));
    }, 'mark')};
  }
  const colors = {chips: [colorChip(null, 'Clear color label'), colorChip('red', 'Set red label'),
    colorChip('yellow', 'Set yellow label'), colorChip('green', 'Set green label'),
    colorChip('blue', 'Set blue label'), colorChip('purple', 'Set purple label')]};
  if (options.hasToolbarActions) return [colors];
  const flags = photoFlagTitles(staged);
  return [
    {chips: [0, 1, 2, 3, 4, 5].map(n => ({...guard, label: n ? String(n) : '☆',
      title: n ? 'Rate ' + n + (n === 1 ? ' star' : ' stars') : 'Clear rating',
      onClick: action((_, photos) => options.rate ? options.rate(n) : ratePhotos(photos, n), 'mark')}))},
    colors,
    {chips: [flagChip('flagged', '⚑', flags.pick), flagChip('rejected', '✕', flags.reject),
      flagChip('none', '○', flags.clear)]},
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
  const navigation = Vireo.pageHook('getLightboxBrowseDisabledHint')?.(id, typeof isVireoDesktop === 'function' && isVireoDesktop()) || undefined;
  // A local dialog can handle a selection. A handoff to Browse requires
  // one photo and permission to leave the current view.
  /** @param {unknown} local */
  function dialogHint(local) {
    return readOnly || (local ? undefined : single || navigation);
  }
  // A preview such as Compare would obscure a second overlay.
  /** @param {() => unknown} run */
  function overlay(run) {
    return () => {
      options.closePreview?.();
      return run();
    };
  }
  /** @type {PhotoMenuItem[]} */
  const items = chipRows(options, action, unavailable || writeHint(ids, options, true), options.stagesFlags ?? !!Vireo.pageHook('stagesPhotoFlags')?.(id));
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
    const clicked = single && options.previewClickedPhoto && options.lightbox;
    add(clicked ? 'Inspect this photo' : 'Inspect', (clicked ? undefined : single) || options.lightboxHint,
      overlay(options.lightbox || action(pid => viewPhoto(pid, options.filename))));
  }
  if (ids.length > 1 && options.editBatch) {
    add('Edit selected photos…', readOnly || options.editHint, action(options.editBatch, true));
  } else if (options.here !== 'editor' && !options.hasToolbarActions) {
    add('Edit photo', readOnly || single || options.editHint || navigation, action(options.edit || (pid => editPhoto(pid, options)), true));
  }
  add('Find similar', single, overlay(options.similar || action(findSimilar)));
  // A library-wide duplicate can be revealed through its scoped endpoint
  // even when the library cannot open or modify it.
  const revealLabel = window.VIREO_REVEAL_LABEL || 'Reveal in folder';
  if (options.reveal && unavailable) items.push({label: revealLabel, onClick: options.reveal});
  else if (!single && !unavailable) items.push({label:revealLabel, onClick:options.reveal || action(reveal),
    relatedItems:() => jpegActions(id, options, revealLabel)});
  else add(revealLabel, single, options.reveal || action(reveal));
  add(ids.length === 1 ? 'Copy path' : 'Copy paths', undefined, options.copy || action((_, photos) => copyPaths(photos)));
  items.push({separator: true});
  add('Add keyword…', dialogHint(options.keyword || Vireo.pageHook('batchAddKeyword')),
    action(options.keyword || ((_, photos) => openDialog(photos, 'keyword', options)), true));
  add('Add to collection…', dialogHint(options.collection || Vireo.pageHook('addToCollection')),
    action(options.collection || ((_, photos) => openDialog(photos, 'collection', options)), true));
  add(options.exportLabel || 'Export…', options.exportHint || dialogHint(options.exportPhotos || Vireo.pageHook('openPhotoExportModal')),
    action(options.exportPhotos || ((_, photos) => openDialog(photos, 'export', options)), true));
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
  const closePreview = event.target.closest('#similarOverlay') ? closeSimilar : undefined;
  openContextMenu(event, buildPhotoMenu([target.id], {
    filename: target.filename, lightbox, ...options,
    closePreview: () => {
      previewDialog?.close();
      closePreview?.();
      options?.closePreview?.();
    },
  }));
}

window.addEventListener('contextmenu', onPhotoContextMenu);
