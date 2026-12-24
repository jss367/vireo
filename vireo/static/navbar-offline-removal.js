// A removal is retried only after explicit approval of the files the server
// identified. Saving is a separate operation and always leaves the rows intact.

import { safeFetch, showToast } from './navbar-shared-helpers.js';

/** @typedef {{photo_ids: number[], names: string[], version: string}} OfflineWarning */

/** @param {OfflineWarning} warning */
async function saveOfflineCopies(warning) {
  const title = 'Save offline copies';
  const enterPath = () => Vireo.prompt({title, label: 'Destination folder path', confirmLabel: 'Save'});
  const destination = typeof pickDirectory === 'function' && typeof isVireoDesktop === 'function' && isVireoDesktop()
    ? await pickDirectory(title).catch(enterPath)
    : await enterPath();
  if (!destination) return;
  if (warning.photo_ids.length > 1) showToast('Saving offline copies…', 'info');
  const result = /** @type {{folder: string}} */ (await safeFetch('/api/batch/save-offline', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({destination, photo_ids: warning.photo_ids, version: warning.version}),
  }));
  await Vireo.alert({
    title: 'Offline copies saved',
    message: 'These photos are still in Vireo. Review the saved files before removing them.',
    details: [result.folder],
  });
}

/** @param {OfflineWarning} warning */
async function reviewCopies(warning) {
  const count = warning.photo_ids.length;
  const single = count === 1;
  const details = warning.names.slice();
  if (count > details.length) details.push('And ' + (count - details.length) + ' more');
  let save = false;
  const remove = await Vireo.confirm({
    title: single ? 'This may be your only copy' : 'These may be your only copies',
    message: (single
      ? 'Vireo couldn’t verify the original or a related file. Removing this photo will permanently delete its offline files.'
      : 'Vireo couldn’t verify originals or related files for ' + count + ' photos. Removing them will permanently delete their offline files.')
      + '\n\nSave a copy to keep the offline files, including any XMP sidecars and paired photos. Choosing Remove Anyway removes the full selection.',
    details, danger: true, confirmLabel: 'Remove Anyway',
    alternative: {label: single ? 'Save a Copy…' : 'Save Copies…', choose: () => { save = true; }},
  });
  if (save) await saveOfflineCopies(warning);
  return remove;
}

/** @template [T=unknown] @param {string} url @param {RequestInit} init @returns {Promise<T | null>} */
export async function requestRemoval(url, init) {
  try {
    return await safeFetch(url, init, {toast: false});
  } catch (error) {
    if (!(error instanceof Error) || !('code' in error) || error.code !== 'offline_copies_at_risk' ||
        !('body' in error)) {
      showToast(error instanceof Error ? error.message : 'Removal failed', 'error');
      throw error;
    }
    const warning = /** @type {OfflineWarning} */ (error.body);
    if (!await reviewCopies(warning)) return null;
    const body = typeof init.body === 'string' ? JSON.parse(init.body) : {};
    return safeFetch(url, {
      ...init, headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({...body, offline_confirmation: warning.version}),
    });
  }
}
