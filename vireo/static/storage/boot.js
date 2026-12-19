// Page startup: the module the template loads. Registers the page hook,
// binds the template's controls and the delegated listeners on rendered
// markup, and loads the page.

import { clearEmbeddingCache, clearPreviewCache, recheckThumbnails } from './caches.js';
import { loadStorageConfig, saveStorageConfig, updateWorkingCopyLimitState } from './config.js';
import {
  closeStorageModal, deleteAllFiles, deleteSelectedFiles, openStorageModal, selectAllFiles,
  updateSelectedInfo,
} from './files-modal.js';
import { closeHfCacheModal, openHfCacheModal, removeInstalledHfCache, removeUnusedHfCache } from './hf-cache.js';
import { closeMasksModal, deleteInactiveMasks, deleteStaleMasks, openMasksModal } from './masks.js';
import { renderStorageCards } from './overview.js';
import {
  cleanupStorage, clearSafeCaches, loadStoragePanel, openStorageFolder, refreshStoragePage, storageEl,
} from './panel.js';
import { saveRetainedStoragePolicy } from './retained.js';
import {
  applyWorkingCopyLimit, closeWorkingCopyLimitModal, confirmWorkingCopyLimit,
} from './working-copy-limit.js';
import { registerPageHooks } from './shared.js';

// vireo-release-originals.js reloads the overview after a release job.
registerPageHooks({loadStoragePanel: loadStoragePanel});

/**
 * The template's controls name their handlers in
 * `data-storage-on="event:name ..."` instead of inline on*= attributes. Each
 * handler runs with the element it is bound to; an unknown name throws so a
 * typo fails loudly.
 *
 * @type {Record<string, (event: Event, element: HTMLElement) => unknown>}
 */
const STORAGE_HANDLERS = {
  refreshStoragePage: function() { return refreshStoragePage(); },
  clearSafeCaches: function() { return clearSafeCaches(); },
  renderStorageCards: function() { renderStorageCards(); },
  /** @param {Event} _event @param {HTMLElement} el */
  thumbSizeInput: function(_event, el) {
    storageEl('cfgThumbSizeVal').textContent = /** @type {HTMLInputElement} */ (el).value + 'px';
    saveStorageConfig();
  },
  /** @param {Event} _event @param {HTMLElement} el */
  thumbQualityInput: function(_event, el) {
    storageEl('cfgThumbQualityVal').textContent = /** @type {HTMLInputElement} */ (el).value;
    saveStorageConfig();
  },
  /** @param {Event} _event @param {HTMLElement} el */
  previewQualityInput: function(_event, el) {
    storageEl('cfgPreviewQualityVal').textContent = /** @type {HTMLInputElement} */ (el).value;
    saveStorageConfig();
  },
  saveStorageConfig: function() { saveStorageConfig(); },
  clearPreviewCache: function() { return clearPreviewCache(); },
  recheckThumbnails: function() { return recheckThumbnails(); },
  updateWorkingCopyLimitState: function() { updateWorkingCopyLimitState(); },
  applyWorkingCopyLimit: function() { return applyWorkingCopyLimit(); },
  clearEmbeddingCache: function() { return clearEmbeddingCache(); },
  /** @param {Event} _event @param {HTMLElement} el */
  saveRetainedStoragePolicy: function(_event, el) {
    return saveRetainedStoragePolicy(/** @type {HTMLButtonElement} */ (el));
  },
  /** @param {Event} event */
  cancelWorkingCopyLimitModal: function(event) {
    event.preventDefault();
    closeWorkingCopyLimitModal();
  },
  /** @param {Event} event @param {HTMLElement} el */
  workingCopyLimitBackdrop: function(event, el) { if (event.target === el) closeWorkingCopyLimitModal(); },
  closeWorkingCopyLimitModal: function() { closeWorkingCopyLimitModal(); },
  confirmWorkingCopyLimit: function() { confirmWorkingCopyLimit(); },
  /** @param {Event} event @param {HTMLElement} el */
  masksBackdrop: function(event, el) { if (event.target === el) closeMasksModal(); },
  closeMasksModal: function() { closeMasksModal(); },
  /** @param {Event} event @param {HTMLElement} el */
  storageModalBackdrop: function(event, el) { if (event.target === el) closeStorageModal(); },
  closeStorageModal: function() { closeStorageModal(); },
  selectAllShownFiles: function() { selectAllFiles(true); },
  selectNoFiles: function() { selectAllFiles(false); },
  deleteSelectedFiles: function() { return deleteSelectedFiles(); },
  deleteAllFiles: function() { return deleteAllFiles(); },
  /** @param {Event} event @param {HTMLElement} el */
  hfCacheBackdrop: function(event, el) { if (event.target === el) closeHfCacheModal(); },
  closeHfCacheModal: function() { closeHfCacheModal(); },
  removeUnusedHfCache: function() { return removeUnusedHfCache(); },
  removeInstalledHfCache: function() { return removeInstalledHfCache(); },
};

function bindStorageMarkup() {
  document.querySelectorAll('[data-storage-on]').forEach(function(node) {
    var el = /** @type {HTMLElement} */ (node);
    (el.dataset.storageOn || '').split(/\s+/).filter(Boolean).forEach(function(spec) {
      var parts = spec.split(':');
      var found = STORAGE_HANDLERS[parts[1] || ''];
      if (!found) throw new Error('Unknown Storage handler: ' + spec);
      var handler = found;
      el.addEventListener(parts[0] || '', function(event) { handler(event, el); });
    });
  });
}

/** @param {string} id @param {string} selector @param {(target: HTMLElement, event: Event) => void} action */
function delegateStorageClick(id, selector, action) {
  storageEl(id).addEventListener('click', function(event) {
    var target = event.target instanceof Element ? event.target.closest(selector) : null;
    if (target instanceof HTMLElement && !(target instanceof HTMLButtonElement && target.disabled)) action(target, event);
  });
}

/** Buttons in rendered markup carry data attributes; these delegated listeners survive re-renders. */
function bindStorageRenderedMarkup() {
  for (const id of ['storageLocations', 'storageBreakdown']) {
    delegateStorageClick(id, '[data-storage-location]', function(button) {
      openStorageFolder(button.dataset.storageLocation || '');
    });
  }
  delegateStorageClick('storageBreakdown', '[data-storage-cleanup]', function(button) {
    if (button instanceof HTMLButtonElement) cleanupStorage(button);
  });
  delegateStorageClick('storageGrid', '[data-storage-review]', function(button) {
    var category = encodeURIComponent(button.dataset.storageReview || '');
    var breakdown = document.getElementById('storage-breakdown-' + category);
    if (!(breakdown instanceof HTMLDetailsElement)) return;
    var retained = document.getElementById('storage-retained-' + category);
    var details = breakdown;
    if (retained instanceof HTMLDetailsElement && retained.dataset.listedRoot === breakdown.dataset.categoryRoot &&
        retained.dataset.listedBytes === breakdown.dataset.categoryBytes) {
      details = retained;
    }
    details.open = true;
    var summary = details.querySelector('summary');
    if (summary) {
      summary.focus({preventScroll: true});
      summary.scrollIntoView({block: 'center'});
    }
  });
  delegateStorageClick('storageGrid', '[data-storage-manage]', function(button) {
    var target = button.dataset.storageManage || '';
    if (target === 'working-copy-limit') {
      var limit = storageEl('cfgWorkingCopyCacheMaxGb');
      limit.focus({preventScroll: true});
      limit.scrollIntoView({block: 'center'});
      return;
    }
    if (target === 'hf-cache') openHfCacheModal();
    else if (target === 'settings') window.location.href = '/settings?category=identification#manage-models';
    else openStorageModal(target);
  });
  delegateStorageClick('masksCard', '[data-masks-action]', function(button) {
    var action = button.dataset.masksAction;
    if (action === 'manage') openMasksModal();
    else if (action === 'delete-inactive') deleteInactiveMasks();
    else if (action === 'delete-stale') deleteStaleMasks();
  });
  storageEl('modalFiles').addEventListener('change', function(event) {
    if (event.target instanceof HTMLInputElement && event.target.type === 'checkbox') updateSelectedInfo();
  });
}

bindStorageMarkup();
bindStorageRenderedMarkup();
document.addEventListener('DOMContentLoaded', function() { refreshStoragePage(true); });
document.addEventListener('DOMContentLoaded', function() { loadStorageConfig(); });
