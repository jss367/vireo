// The detailed grid replaces its sidebar rows after a save. Restore the
// opener only once the replacement row is present.
import { state } from './state.js';
import { openRuleEditor, safeFetch } from './shared.js';
import { loadCollectionCounts, loadCollections, renderCollectionList } from './sidebar-collections.js';
export { hideCollectionModal, collectionEditingId, _previewTimer, serializeCollectionRules } from './shared.js';

export async function editCollection(/** @type {number} */ cid, /** @type {HTMLElement | null | undefined} */ returnFocus = undefined) {
  var collection = state.collectionsById[cid];
  if (!collection) {
    var list = await safeFetch('/api/collections', {}, {toast: false});
    renderCollectionList(list || []);
    collection = state.collectionsById[cid];
  }
  if (collection) showCollectionModal(collection, returnFocus);
}

export function showCollectionModal(/** @type {BrowseCollection|null} */ collection, /** @type {HTMLElement|null|undefined} */ returnFocus) {
  return openRuleEditor(collection,returnFocus,saved => {
    if (!saved) return;
    const refresh = loadCollections();
    loadCollectionCounts();
    if (collection) void restoreCollectionRowFocus(collection.id,refresh);
  });
}

async function restoreCollectionRowFocus(/** @type {number} */ editedId, /** @type {Promise<unknown>} */ refresh) {
  // Track user-initiated focus moves after hideCollectionModal
  // restored focus to the opener. If the user navigates to another
  // control (including another collection row that then gets detached
  // by a superseding render) before the eventual render fires, don't
  // clobber their choice — the row detachment silently moves
  // activeElement to body (no focusin event), which the orphaned
  // predicate below would otherwise mistake for the opener itself
  // being detached and jerk focus back to the edited row.
  var restoredOpener = document.activeElement;
  var userMovedFocus = false;
  var onFocusIn = function(/** @type {FocusEvent} */ e) {
    if (e.target !== restoredOpener) userMovedFocus = true;
  };
  document.addEventListener('focusin', onFocusIn, true);
  var removeFocusListener = function() {
    document.removeEventListener('focusin', onFocusIn, true);
  };
  await refresh;
  // If another loadCollections() (e.g. a concurrent folder-
  // health refresh) is still pending when this one resolves,
  // reconcileCollectionLoadRenders() defers our render until the newer
  // generation settles — so the pre-save row stays connected past this
  // await and the orphaned check below reads false. The later
  // superseding render then detaches the row with no remaining
  // restoration path. Watch #collectionList for child-list mutations
  // and recheck orphaning after each render until the pre-save row is
  // orphaned and the replacement row for editedId has been drawn.
  var tryRestoreCollectionRowFocus = function() {
    if (userMovedFocus) return true;
    var active = document.activeElement;
    var orphaned = !active || active === document.body ||
        !(active instanceof HTMLElement) || !active.isConnected;
    if (!orphaned) return false;
    var replacement = /** @type {HTMLElement | null} */ (document.querySelector(
      '#collectionList .tree-item[data-collection-id="' + editedId + '"]'));
    if (replacement && typeof replacement.focus === 'function') {
      replacement.focus({preventScroll: true});
      return true;
    }
    return false;
  };
  if (tryRestoreCollectionRowFocus()) {
    removeFocusListener();
  } else {
    watchCollectionListUntilRestored(tryRestoreCollectionRowFocus, removeFocusListener);
  }
}

function watchCollectionListUntilRestored(/** @type {() => boolean} */ tryRestore, /** @type {() => void} */ removeFocusListener) {
  var list = /** @type {HTMLElement} */ (document.getElementById('collectionList'));
  if (list && typeof MutationObserver === 'function') {
    /** @type {MutationObserver | undefined} */ var observer;
    /** @type {number | undefined} */ var ticker;
    var tornDown = false;
    var teardown = function() {
      if (tornDown) return;
      tornDown = true;
      if (observer) observer.disconnect();
      if (ticker) clearInterval(ticker);
      removeFocusListener();
    };
    observer = new MutationObserver(function() {
      if (tryRestore()) teardown();
    });
    observer.observe(list, {childList: true});
    // Anchor observer lifetime to load-state settlement
    // rather than a fixed 5s wall-clock. Stay alive while any
    // superseding collectionLoadGen render is still pending
    // (reconcileCollectionLoadRenders() hasn't advanced the
    // decision gen to the latest requested gen yet); disconnect
    // once all have settled. A 30s hard cap guards against a
    // pathologically never-settling load holding the observer
    // past page interaction.
    var hardCapAt = Date.now() + 30000;
    ticker = setInterval(function() {
      var pending = (
        typeof state.collectionLoadGen === 'number' &&
        typeof state.collectionRenderDecisionGen === 'number' &&
        state.collectionLoadGen > state.collectionRenderDecisionGen
      );
      if (!pending || Date.now() > hardCapAt) teardown();
    }, 500);
  } else {
    removeFocusListener();
  }
}
