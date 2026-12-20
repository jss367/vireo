/* Browse: photo loading: the loaded window, paging, reset-and-reload. ES module (see
   browse/README.md). */
import { pagination } from './pagination.js';
import { selection } from './selection-state.js';
import { browseLimits, state } from './state.js';
import { browseWindowSequence, claimBrowseWindow, observeBrowseWindow } from './window-requests.js';
import { VireoFilter, speciesNavigation, safeFetch, searchLaneHeaders } from './shared.js';
import {
  anchorRestoreIsPending, anchorSelectionIsCurrent, captureBrowseViewportAnchor,
  captureSelectedPhotoAnchor, clearActiveSelectionAndDetail, loadUntilPhotoRendered,
  restoreBrowseViewportAnchor, restorePhotoAnchor,
} from './anchors.js';
import { _refreshBatchInspectorIfActive, loadInatStatus } from './batch-actions.js';
import { updateBatchBar } from './batch-bar.js';
import { loadCalendarData } from './calendar.js';
import {
  abandonDetailFocusForBatch, closeDetail, hideDetailPanel, loadDetail, loadSummary, showGridSummaryCount,
} from './detail.js';
import { fetchColorLabels } from './edit-actions.js';
import {
  appendGridPhotos, getGridCard, loadedBrowseStackCoverForPhoto, prependGridPhotos,
  refreshGridCards, renderGrid, updateGridTail,
} from './grid.js';
import {
  browsePhotoIsAvailable, refreshBrowseLightboxCounter, syncBrowseAvailableLightboxPhotos,
} from './lightbox.js';
import { ensureViewportHydrated, rearmInfiniteScrollObserver } from './scroll.js';
import { findBrowsePhoto } from './selection-panel.js';
import { renderVideoCards } from './media-grid.js';
import { buildBrowseIdsRequest, clearSelection, refreshCardSelectionVisuals } from './selection.js';
import {
  clearOfflineCollectionState, hasCollectionAvailabilityScope, syncSidebarHighlights,
  updateOfflineCollectionState,
} from './sidebar-collections.js';
import { browseStackCoverIdForPhoto, browseStackMemberIds, browseStacksEnabled } from './stacks.js';
import { updateFilterSummary, updateScrollPosition } from './view-controls.js';

/* ---------- Photo Loading ---------- */

/* Request ownership comes from window-requests.js. Claim before replacing
   a dataset and observe before extending it. Check the returned predicate
   after each await before changing the grid or releasing its loading flag. */
async function refreshBrowseWindowInPlace() {
  var windowIsCurrent = claimBrowseWindow();
  selection.invalidate();
  var finishLoad = pagination.beginLoad();
  /** @type {BrowseWindowRefresh} */
  var refresh = {
    windowIsCurrent: windowIsCurrent, firstPage: pagination.earliestPage, page: pagination.earliestPage,
    nextPhotos: [], data: undefined, nextMembers: {}, matchingIds: null,
    scrollContainer: null, previousOverflowAnchor: undefined,
  };
  var succeeded = false;
  try {
    // Keep expanded stacks open when their surviving members still form a
    // stack, even if its cover changed. Hydrate them before the atomic paint
    // so a loading tray cannot temporarily shrink the grid under the user.
    if (!await stageExpandedStacks(refresh)) return null;
    if (!commitRefreshedWindow(refresh)) return null;
    succeeded = true;
    return true;
  } catch (e) {
    // safeFetch reports the error. Leave the existing grid and selection
    // usable rather than replacing them with a partial response.
    return windowIsCurrent() ? false : null;
  } finally {
    if (refresh.scrollContainer) refresh.scrollContainer.style.overflowAnchor = refresh.previousOverflowAnchor || '';
    if (windowIsCurrent()) {
      finishLoad();
      if (succeeded) {
        rearmInfiniteScrollObserver();
        requestAnimationFrame(ensureViewportHydrated);
      }
    }
  }
}

// The last page the refreshed window must hold to cover what is on screen
// and what is selected.
function refreshNeededEndPage(/** @type {number} */ firstPage) {
  var viewport = /** @type {HTMLElement} */ (document.getElementById('gridContainer')).getBoundingClientRect();
  var anchor = captureBrowseViewportAnchor();
  // No real card on screen means the user reached the placeholder tail;
  // retain the loaded prefix beneath that position rather than truncating it.
  var lastIndex = anchor ? Math.max(0, anchor.index) : Math.max(0, state.photos.length - 1);
  var cards = /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('#grid > .grid-card'));
  for (var i = lastIndex; i < cards.length; i++) {
    var card = cards[i]; if (!card) continue; if (card.getBoundingClientRect().top >= viewport.bottom) break;
    lastIndex = i;
  }
  // Keep selected photos too, including selected members of a stack. The
  // rest of the historical tail can return through ordinary lazy loading.
  state.photos.forEach(function(photo, index) {
    if (photo.id === selection.focusedPhotoId || selection.batchIds.has(photo.id)
        || (photo.browse_stack && photo.browse_stack.photo_ids.some(function(id) {
          return id === selection.focusedPhotoId || selection.batchIds.has(id);
        }))) lastIndex = Math.max(lastIndex, index);
  });
  // One extra page provides room for rows to fill the gaps after removals.
  return Math.max(firstPage, Math.min(pagination.currentPage - 1,
    firstPage + Math.floor(lastIndex / pagination.perPage) + 1));
}

async function stageNeededPages(/** @type {BrowseWindowRefresh} */ refresh) {
  // Re-evaluate the live viewport after every await. A user can scroll
  // farther while either pages or expanded stack members are being fetched.
  while (refresh.windowIsCurrent() && refresh.page <= refreshNeededEndPage(refresh.firstPage)
      && (!refresh.data || (refresh.page - 1) * pagination.perPage < refresh.data.total)) {
    var chunk = Math.max(1, Math.min(Math.floor(500 / pagination.perPage), refreshNeededEndPage(refresh.firstPage) - refresh.page + 1));
    while ((refresh.page - 1) % chunk !== 0) chunk--;
    var request = buildBrowsePageRequest((refresh.page - 1) / chunk + 1, pagination.perPage * chunk);
    refresh.data = await /** @type {Promise<BrowsePage>} */ (safeFetch(request.url, request.options));
    if (!refresh.windowIsCurrent()) return false;
    if (refresh.data.total === 0) {
      refresh.firstPage = 1;
      refresh.page = 1;
      refresh.nextPhotos = [];
      break;
    }
    // A batch removal may have eliminated the entire focused window.
    // Fetch the new last page instead of leaving a nonempty library blank.
    if (refresh.page === refresh.firstPage && refresh.page > 1 && !refresh.data.photos.length && refresh.data.total > 0) {
      refresh.firstPage = Math.max(1, Math.ceil(refresh.data.total / pagination.perPage));
      refresh.page = refresh.firstPage;
      continue;
    }
    refresh.nextPhotos = refresh.nextPhotos.concat(refresh.data.photos);
    refresh.page += chunk;
    if ((refresh.page - 1) * pagination.perPage >= refresh.data.total || !refresh.data.photos.length) break;
  }
  return refresh.windowIsCurrent();
}

function expandedStackMemberIds() {
  /** @type {Set<number>} */ var ids = new Set();
  state.photos.forEach(function(photo) {
    if (state.expandedBrowseStacks.has(photo.id) && photo.browse_stack) {
      photo.browse_stack.photo_ids.forEach(function(id) { ids.add(id); });
    }
  });
  return ids;
}

// Stage the pages the refresh needs, the members of every stack that stays
// open, and the selected ids that still match. False when a newer window
// took over.
async function stageExpandedStacks(/** @type {BrowseWindowRefresh} */ refresh) {
  while (true) {
    if (await stageNeededPages(refresh) !== true || !refresh.windowIsCurrent()) return false;
    // Recheck after each request so opening another stack while waiting
    // doesn't cause that newly opened tray to collapse on commit.
    var expandedIds = expandedStackMemberIds();
    const photo = refresh.nextPhotos.find(function(candidate) {
      return candidate.browse_stack && !refresh.nextMembers[candidate.id]
        && candidate.browse_stack.photo_ids.some(function(id) { return expandedIds.has(id); });
    });
    if (!photo) {
      // Selected IDs outside this page may still match: Select all includes
      // unloaded photos, and a confidence change can move a selected photo
      // to another page. Check membership without loading the whole grid.
      /** @type {Set<number>} */ var stagedIds = new Set();
      refresh.nextPhotos.forEach(function(candidate) {
        if (!browsePhotoIsAvailable(candidate)) return;
        stagedIds.add(candidate.id);
        if (candidate.browse_stack) candidate.browse_stack.photo_ids.forEach(function(id) {
          stagedIds.add(id);
        });
      });
      if (refresh.matchingIds === null && refresh.data && refresh.data.total > 0 && Array.from(selection.batchIds).some(function(id) {
        return !stagedIds.has(id);
      })) {
        var idsRequest = buildBrowseIdsRequest();
        /** @type {BrowseIdsResponse} */ var idsData = await safeFetch(idsRequest.url, idsRequest.options);
        if (!refresh.windowIsCurrent()) return false;
        refresh.matchingIds = new Set(idsData.photo_ids || idsData.ids || []);
        // Scrolling, selection, or stack expansion may have changed while
        // waiting. Stage any newly needed pages before the atomic paint.
        continue;
      }
      break;
    }
    var memberIds = photo.browse_stack?.photo_ids || [];
    /** @type {BrowsePhoto[]} */ var members = [];
    for (var offset = 0; offset < memberIds.length; offset += 500) {
      var memberData = await safeFetch('/api/photos/by-ids', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({photo_ids: memberIds.slice(offset, offset + 500)}),
      });
      if (!refresh.windowIsCurrent()) return false;
      members = members.concat(memberData.photos || []);
    }
    refresh.nextMembers[photo.id] = members.map(function(member) {
      return member.id === photo.id ? photo : member;
    });
  }
  return true;
}

// Replace the grid with the staged window in one synchronous step. False
// when nothing was staged.
function commitRefreshedWindow(/** @type {BrowseWindowRefresh} */ refresh) {
  // Capture position and selection at commit time: scrolling or clicking
  // during the request must not be undone by its eventual response.
  var container = /** @type {HTMLElement} */ (document.getElementById('gridContainer'));
  var scrollTop = container.scrollTop;
  // Only the synchronous replacement owns scroll position. Other updates,
  // such as a stack finishing loading above the viewport, still need the
  // browser's normal scroll anchoring.
  refresh.scrollContainer = container;
  refresh.previousOverflowAnchor = container.style.overflowAnchor;
  container.style.overflowAnchor = 'none';
  var stillExpandedIds = expandedStackMemberIds();
  state.expandedBrowseStacks.clear();
  refresh.nextPhotos.forEach(function(photo) {
    if (photo.similarity != null) photo._similarity = photo.similarity;
    if (refresh.nextMembers[photo.id] && photo.browse_stack?.photo_ids.some(function(id) {
      return stillExpandedIds.has(id);
    })) state.expandedBrowseStacks.add(photo.id);
  });
  state.browseStackMembers = refresh.nextMembers;
  state.browseStackErrors = {};
  state.browseStackHydrationRequests = {};
  state.browseStackExpansionRequests = {};
  state.browseStackCoverRecheck.clear();
  // The lightbox shares this array; retain its identity across the refresh.
  state.photos.length = 0;
  refresh.nextPhotos.forEach(function(photo) { state.photos.push(photo); });
  if (!refresh.data) return false;
  pagination.setTotals(refresh.data);
  pagination.place(refresh.firstPage, refresh.page, state.photos.length);
  syncBrowseAvailableLightboxPhotos();

  var availableIds = refresh.matchingIds || new Set();
  if (refresh.matchingIds === null) state.photos.forEach(function(photo) {
    if (!browsePhotoIsAvailable(photo)) return;
    availableIds.add(photo.id);
    if (photo.browse_stack) photo.browse_stack.photo_ids.forEach(function(id) {
      availableIds.add(id);
    });
  });
  selection.batchIds.forEach(function(id) {
    if (!availableIds.has(id)) selection.removeFromBatch(id);
  });
  if (selection.focusedPhotoId != null && !availableIds.has(selection.focusedPhotoId)) closeDetail();
  const selectedCover = loadedBrowseStackCoverForPhoto(selection.focusedPhotoId);
  selection.reanchor(state.photos.findIndex(function(photo) {
    return photo.id === selection.focusedPhotoId || (selectedCover && photo.id === selectedCover.id);
  }));
  if (selection.focusedPhotoId == null && selection.batchIds.size === 0) hideDetailPanel();

  renderGrid({ preserveThumbnails: true });
  updateGridTail();
  updatePreviousPhotosButton();
  updateOfflineCollectionState(refresh.data);
  if (VireoFilter && VireoFilter.setResultTotal) VireoFilter.setResultTotal(pagination.underlyingTotal);
  if (VireoFilter && VireoFilter.setVisualInfo) VireoFilter.setVisualInfo(refresh.data.visual || null);
  updateFilterSummary();
  updateBatchBar();
  _refreshBatchInspectorIfActive();
  refreshBrowseLightboxCounter();
  // Setting this synchronously prevents an intermediate frame at the top.
  // The browser only clamps it when the remaining results are too short.
  container.scrollTop = scrollTop;
  updateScrollPosition();
  var refreshIds = state.photos.map(function(photo) { return photo.id; });
  loadInatStatus(refreshIds).then(function() {
    if (refresh.windowIsCurrent()) refreshGridCards(refreshIds);
  });
  fetchColorLabels(refreshIds).then(function() {
    if (refresh.windowIsCurrent()) refreshGridCards(refreshIds);
  });
  return true;
}

// Both normal Browse and photo deep links initialize the shared filter bar.
// Keep their reload behavior identical for every way of removing filters.
export function browseFilterReloadOptions(/** @type {BrowseFilterChange | undefined} */ info) {
  var reason = info && info.reason;
  // Removing a filter should keep the photo in view. A removal in an
  // OR/NOT expression can also exclude it, so ask the server for its new
  // position instead of scanning the catalog to find it.
  if (['quickSearchCleared', 'filtersCleared', 'filterRemoved', 'filtersPaused'].includes(reason || '')) {
    return { preserveAnchor: true, focusAnchor: true, preserveViewport: true };
  }
  // Loading a saved expression replaces the result set wholesale, so the
  // anchor's old position says nothing about where it landed — or whether
  // the expression contains it at all. Ask the server, the same way a
  // re-sort does; paging towards it would walk the replacement result set.
  if (reason === 'expressionLoaded') {
    return { preserveAnchor: true, focusAnchor: true };
  }
  // A membership-change refresh re-runs the expression already on screen.
  if (reason === 'expressionRefreshed') return { preserveScroll: true };
}

/* The photos a focused reload may be placed by, in lookup-sized chunks.

   The card the user is holding comes first; for a stack the other frames
   they picked follow, because any of them places the same card. Chunked to
   what one lookup accepts, and never emptied by that bound — the frames
   past the first chunk are asked about in a further lookup, not discarded.
   Empty when the reload has no anchor to place or is not a focused one. */
function browseFocusCandidateChunks(/** @type {BrowseAnchor | null} */ anchor, /** @type {boolean} */ focusAnchor) {
  if (!anchor || !focusAnchor) return [];
  var candidates = [anchor.photoId];
  if (anchor.stackSelection && anchor.stackIds) {
    anchor.stackIds.forEach(function(id) {
      if (id != null && id !== anchor.photoId) candidates.push(id);
    });
  }
  var chunks = [];
  for (var at = 0; at < candidates.length; at += browseLimits.maxFocusCandidates) {
    chunks.push(candidates.slice(at, at + browseLimits.maxFocusCandidates));
  }
  return chunks;
}

/* Drop the loaded window — the pages, their stack caches, and the paging
   cursors — so the next load starts a fresh contiguous window. Selection,
   collection scope and anchors are the caller's business. */
function clearBrowseLoadedWindow() {
  pagination.reset();
  state.expandedBrowseStacks.clear();
  state.browseStackMembers = {};
  state.browseStackErrors = {};
  state.browseStackHydrationRequests = {};
  state.browseStackExpansionRequests = {};
  state.browseStackCoverRecheck.clear();
  state.photos = [];
  updatePreviousPhotosButton();
}

/** @param {BrowseFilterChange | undefined} info */
export function onBrowseFilterChange(info) {
  // Switching media only changes which cards we show in the loaded window.
  if (info?.reason === 'mediaType') {
    closeDetail();
    clearSelection();
    renderVideoCards();
    document.getElementById('gridContainer')?.scrollTo(0, 0);
    rearmInfiniteScrollObserver();
    requestAnimationFrame(ensureViewportHydrated);
    return;
  }
  if (state.timelineMode) loadCalendarData();
  if (state.activeCollectionId && !state.dashboardCollectionScope) state.activeCollectionId = null;
  // Any user-driven change to the filter chips means the bar no
  // longer represents the saved collection verbatim — drop the
  // handle so a later membership refresh doesn't silently revert
  // the user's edits back to the collection's saved expression.
  // Our own filterByCollection() → loadExpression() fires onChange
  // with reason 'expressionLoaded' (opening) or 'expressionRefreshed'
  // (membership-change refresh); both paths set openedCollectionId
  // above, so leave it alone.
  if (state.openedCollectionId && info &&
      info.reason !== 'expressionLoaded' &&
      info.reason !== 'expressionRefreshed') {
    state.openedCollectionId = null;
    clearOfflineCollectionState();
  }
  resetAndLoad(browseFilterReloadOptions(info));
  // Summary panel (photo count, classified, top species) is a separate
  // endpoint from the grid; without this the filter changes the grid
  // but leaves the summary showing pre-filter numbers.
  loadSummary();
}

/* Leave collection mode when applying non-collection filters (sort, rating,
   date, keyword, folder) so the summary stays in sync with the visible grid.
   Dashboard-scoped collections are the exception: there the collection is an
   explicit composable restriction that filters combine WITH, so it must
   survive filter-driven reloads (dashboard drill-down deep links). Every
   reload follows a scope change somewhere (a sidebar click, a chip edit
   dropping the opened collection, a deleted folder or collection), so the
   sidebar highlights are repainted here too. */
function settleSidebarScopeForReload(/** @type {boolean | undefined} */ preserveCollection) {
  if (!state.dashboardCollectionScope && !preserveCollection) state.activeCollectionId = null;
  syncSidebarHighlights();
}

export async function resetAndLoad(/** @type {BrowseReloadOptions} */ options = {}) {
  // Membership edits keep the current window on screen until its replacement
  // is complete. A reset followed by anchor restoration still paints page 1
  // while the remaining pages load, even if the final position is correct.
  if (options && options.preserveScroll && state.photos.length && pagination.ready) {
    return refreshBrowseWindowInPlace();
  }
  var reload = beginBrowseReload(options);
  speciesNavigation.refresh();
  if (reload.anchor || reload.scrollAnchor) state.anchorScanDepth++;
  try {
    var status = await loadReloadWindow(reload);
    if (status !== true) return status;
    var anchor = reload.anchor;
    if (!anchor) {
      if (reload.scrollAnchor) {
        await restoreBrowseViewportAnchor(reload.scrollAnchor, reload.isCurrent);
      }
      return true;
    }
    return await restoreReloadAnchor(reload, anchor);
  } finally {
    if (reload.focusAnchor) {
      state.focusReloadInFlight = Math.max(0, state.focusReloadInFlight - 1);
      // Only clear the shared anchor once no focused reload is still in
      // flight — otherwise the first reload's ``finally`` (it exits early
      // when a newer reload has invalidated its window) would drop the
      // anchor the newer reload is still relying on.
      if (state.focusReloadInFlight === 0) state.pendingFocusAnchor = null;
    }
    if (reload.anchor || reload.scrollAnchor) {
      state.anchorScanDepth = Math.max(0, state.anchorScanDepth - 1);
      if (state.anchorScanDepth === 0) {
        rearmInfiniteScrollObserver();
        requestAnimationFrame(ensureViewportHydrated);
      }
    }
  }
}

// Clear the grid for a reload and record what it should put back: the
// anchors to restore and the test for whether this reload is still wanted.
function beginBrowseReload(/** @type {BrowseReloadOptions} */ options) {
  /** @type {BrowseReload} */
  var reload = {
    preserveAnchor: !!(options && options.preserveAnchor),
    // Callers that need the current collection scope to survive a reset
    // (folder-health refresh) pass ``preserveCollection: true``. Without it
    // the default clear below would drop a normal (non-dashboard) collection
    // and send the user back to the unscoped workspace grid.
    preserveCollection: !!(options && options.preserveCollection),
    preserveScroll: !!(options && options.preserveScroll),
    // ``focusAnchor``: resolve the anchor's new position server-side instead of
    // paging forward until it shows up. Re-sorts and filter removals can move
    // the photo far from its old index, or remove it from the results entirely.
    focusAnchor: !!(options && options.focusAnchor),
    anchor: null, scrollAnchor: null, restoreEpoch: null,
    isCurrent: function() { return false; },
  };
  reload.anchor = captureReloadAnchor(reload, options);
  reload.restoreEpoch = reload.anchor ? ++state.anchorRestoreEpoch : null;
  // Membership-change reloads (``preserveScroll``) can arrive after an edit
  // that removed the selected photo from the filter — untagging its only
  // matching keyword, say. Capture the viewport anchor alongside the
  // selected-photo one so that when the paged scan below runs out of
  // budget without finding the id, we can still hold position instead of
  // resetting to ``scrollTop = 0``.
  reload.scrollAnchor = reload.preserveScroll
    ? captureBrowseViewportAnchor()
    : null;
  clearBrowseLoadedWindow();
  var resetWindowIsCurrent = claimBrowseWindow();
  selection.invalidate();
  pagination.cancelLoad();
  // Dataset is about to change; any prior selection (multi-select Set or
  // single-focus id) points at photos that may not exist in the new view.
  // Leaving them set would let updateBatchBar() keep showing "N selected"
  // and arm batch actions (delete/export/develop) against stale ids.
  selection.clear();
  settleSidebarScopeForReload(reload.preserveCollection);
  var preservedCollectionId = reload.preserveCollection ? state.activeCollectionId : null;
  if (reload.anchor) hideDetailPanel();
  else closeDetail();
  /** @type {HTMLElement} */ (document.getElementById('grid')).innerHTML = '';
  /** @type {HTMLElement} */ (document.getElementById('gridContainer')).scrollTop = 0;
  reload.isCurrent = function() {
    if (!resetWindowIsCurrent()) return false;
    if (state.activeCollectionId == null) return true;
    if (state.dashboardCollectionScope) return true;
    // Explicitly preserved collection: the reset is still current as long as
    // the caller-chosen scope hasn't been replaced by a newer sidebar click.
    if (reload.preserveCollection && state.activeCollectionId === preservedCollectionId) return true;
    return false;
  };
  return reload;
}

function captureReloadAnchor(/** @type {BrowseReload} */ reload, /** @type {BrowseReloadOptions} */ options) {
  // Try the single-photo anchor whenever a caller has asked us to keep the
  // user's place — ``preserveAnchor`` (explicit) or ``preserveScroll`` (the
  // membership-change fallback that has no photo of its own to focus on).
  // ``captureSelectedPhotoAnchor`` declines when a multi-selection is
  // active, so the batch-tagging case still falls through to the viewport
  // anchor below; when a single photo is selected and the edit did not
  // remove it, restoring the selection and detail panel matches the
  // documented fallback behavior.
  var anchor = (reload.preserveAnchor || reload.preserveScroll)
    ? captureSelectedPhotoAnchor()
    : null;
  // A reload arriving while a focused one is still in flight has nothing to
  // capture from the DOM — the older reload cleared the selection and tore
  // down the cards synchronously before its await. The target it was aiming
  // at is still the target, so forward it rather than dropping back to page 1.
  //
  // What decides whether the anchor may be forwarded is the *scope*, not who
  // is asking. A sidebar folder/keyword/collection click bumps
  // ``browseScopeGen``, and the photo then belongs to the view the user left
  // — keeping it there would resurrect a selection the scope change
  // deliberately cleared. Everything else is the same dataset: a second sort
  // change, and equally a folder-health refresh or a cleared quick search,
  // both of which ask to keep the user's place via ``preserveAnchor`` and
  // would otherwise invalidate the in-flight sort and lose its selection for
  // good.
  if (state.pendingFocusAnchor && state.pendingFocusAnchorScopeGen !== state.browseScopeGen) {
    state.pendingFocusAnchor = null;
  }
  // A reset that isn't focused and asks for no preservation is an intentional
  // selection clear — applying or narrowing a filter, for example. That path
  // does not bump ``browseScopeGen`` (the folder/collection are unchanged),
  // so the scope-generation guard above cannot see it; without dropping the
  // holder here, a following focused sort would adopt the stale anchor and
  // resurrect a selection the intervening reset just cleared, whenever the
  // photo still matched the new filter.
  if (!reload.focusAnchor && !reload.preserveAnchor && !reload.preserveScroll) {
    state.pendingFocusAnchor = null;
  }
  if (!anchor && (reload.focusAnchor || reload.preserveAnchor) && state.pendingFocusAnchor) {
    anchor = state.pendingFocusAnchor;
  }
  // A person browsing without a single selection still has a place in the
  // grid. Focus the first visible card without turning it into a selection.
  if (!anchor && options && options.preserveViewport) {
    anchor = captureBrowseViewportAnchor();
    if (anchor) anchor.viewportOnly = true;
  }
  if (reload.focusAnchor) {
    state.pendingFocusAnchor = anchor;
    state.pendingFocusAnchorScopeGen = state.browseScopeGen;
    state.focusReloadInFlight++;
  }
  return anchor;
}

// Load the reset window's first page. Resolves to true when the reload
// should go on, otherwise to the status resetAndLoad returns.
async function loadReloadWindow(/** @type {BrowseReload} */ reload) {
  var anchor = reload.anchor;
  // A stack anchor offers every frame the user picked, so the reload can
  // be placed by one it kept even when the frame we aimed at is gone.
  // One lookup takes a bounded number of
  // candidates — they become bound parameters in one ``IN`` clause — and
  // nothing bounds how many frames a burst holds, so the frames past that
  // are asked about in a further lookup rather than dropped: a saved
  // expression can keep exactly the tail of a long burst (the few frames
  // the user rated, say) and that is still the selection it should
  // restore. Only a chunk that places nothing costs another request, so
  // every stack short enough to ask about at once — which is all of them,
  // in practice — is one request.
  var focusChunks = browseFocusCandidateChunks(anchor, /** @type {boolean} */ reload.focusAnchor);
  var initialLoadStatus;
  for (var chunkAt = 0; chunkAt < Math.max(1, focusChunks.length); chunkAt++) {
    var chunk = focusChunks[chunkAt];
    if (chunkAt > 0) {
      // Start the replacement window clean, exactly as this reset did.
      clearBrowseLoadedWindow();
      /** @type {HTMLElement} */ (document.getElementById('grid')).innerHTML = '';
    }
    initialLoadStatus = await loadPhotos(
      chunk ? { focusPhotoId: chunk[0], focusPhotoIds: chunk.slice(1) } : undefined
    );
    if (initialLoadStatus !== true) return initialLoadStatus;
    if (!reload.isCurrent()) return null;
    if (!chunk || state.browseResolvedFocusPhotoId != null) break;
  }
  // The frame the server placed the page by becomes the anchor: it is the
  // card the restore selects around and the one the scroll holds onto.
  // Resolved to the top-level card it is part of, because the anchor is a
  // lookup target as well as a selection: handed a hidden frame,
  // ``loadUntilPhotoRendered`` would expand that stack's tray to reach it,
  // so a plain re-sort would leave the collapsed stack the user selected
  // standing open.
  if (anchor && reload.focusAnchor && state.browseResolvedFocusPhotoId != null) {
    var resolvedCover = anchor.stackSelection
      ? loadedBrowseStackCoverForPhoto(state.browseResolvedFocusPhotoId)
      : null;
    anchor.photoId = resolvedCover
      ? resolvedCover.id
      : state.browseResolvedFocusPhotoId;
  }
  return true;
}

async function restoreReloadAnchor(/** @type {BrowseReload} */ reload, /** @type {BrowseAnchor} */ anchor) {
  function anchorScanShouldContinue() {
    return reload.isCurrent() && state.anchorRestoreEpoch === reload.restoreEpoch;
  }
  // A focused load has already been served the anchor's page: the server
  // resolved its position under the same grouping the page fetch uses, so
  // there is nothing left to search for. Budget 0 confines the lookup to
  // the pages in hand — still enough to expand a stack tray around a
  // hidden member — instead of paging towards a photo that is either
  // already here or not in this result set at all.
  //
  // ``preserveScroll`` membership refreshes are the one anchored reload
  // that still pages: they re-run the query already on screen after an
  // edit that may have moved the anchor out of it, so the anchor's old
  // position plus a page is a sound bound — and a bound there must be, or
  // a 60k-photo result set that no longer contains the photo costs ~1,200
  // sequential requests to find that out.
  var anchorScanBudget = reload.focusAnchor
    ? 0
    : Math.max(anchor.index || 0, 0) + pagination.perPage;
  var card = await loadUntilPhotoRendered(
    anchor.photoId,
    anchorScanShouldContinue,
    { resolveStackMember: true, budget: anchorScanBudget }
  );
  if (!reload.isCurrent()) return null;

  if (!anchorRestoreIsPending(anchor, reload.restoreEpoch)) return true;
  if (!card) {
    clearActiveSelectionAndDetail();
    if (reload.scrollAnchor) {
      await restoreBrowseViewportAnchor(reload.scrollAnchor, reload.isCurrent);
    }
    return true;
  }
  return restoreReloadSelection(reload, anchor);
}

async function restoreReloadSelection(/** @type {BrowseReload} */ reload, /** @type {BrowseAnchor} */ anchor) {
  // Offline placeholders can hold the viewport without becoming a
  // selection or enabling any photo actions.
  if (anchor.viewportOnly) {
    requestAnimationFrame(function() {
      if (!reload.isCurrent() || !anchorRestoreIsPending(anchor, reload.restoreEpoch)) return;
      restorePhotoAnchor(anchor);
      updateScrollPosition();
    });
    return true;
  }

  // The anchor may have been rendered as an offline placeholder — e.g. a
  // folder-health refresh with ``showOfflineCollectionPhotos`` on keeps the
  // just-went-missing photo in the reloaded dataset with ``folder_status``
  // set to a non-``ok``/``partial`` value. Restoring the selection there
  // would let updateBatchBar() expose Develop/Export/Delete against a
  // supposedly read-only photo.
  var anchorPhoto = findBrowsePhoto(anchor.photoId);
  var anchorCoverId = browseStackCoverIdForPhoto(anchor.photoId);
  var anchorGridId = anchorCoverId == null ? anchor.photoId : anchorCoverId;
  var anchorIndex = state.photos.findIndex(function(p) { return p.id === anchorGridId; });
  if (anchorIndex < 0 || !anchorPhoto || !browsePhotoIsAvailable(anchorPhoto)) {
    clearActiveSelectionAndDetail();
    if (reload.scrollAnchor) {
      await restoreBrowseViewportAnchor(reload.scrollAnchor, reload.isCurrent);
    }
    return true;
  }

  // A selected stack comes back as a selected stack — as the frames the
  // user actually picked, intersected with the group the reload came back
  // with. Adopting the reloaded group's membership wholesale would widen
  // the selection whenever an edit merged a neighbouring frame into the
  // burst: undo/redo re-runs the query and ``afterHistoryChange`` folds the
  // pre-action ids back in on top, so a later batch export or delete would
  // act on a frame the user never selected. The
  // intersection is also why the ids cannot simply be replayed: a frame
  // this reload dropped from the group is no longer part of the card the
  // user is looking at, and a stack with only some of its frames selected
  // paints the partial mark that says exactly that.
  var currentStackIds = anchor.stackSelection
    ? browseStackMemberIds(anchorGridId)
    : null;
  var restoredStackIds = currentStackIds
    ? currentStackIds.filter(function(id) {
        return !!anchor?.stackIds?.includes(id);
      })
    : null;
  if (restoredStackIds && !restoredStackIds.length) restoredStackIds = null;
  if (anchor.stackSelection && !restoredStackIds) {
    // The group did not survive the reload — Stacks switched off
    // mid-flight, or the frames no longer group. Hold the position
    // without inventing a single-photo selection the user never made:
    // Delete/Export/Develop act on whatever is selected.
    requestAnimationFrame(function() {
      if (!reload.isCurrent()) return;
      if (!anchorRestoreIsPending(anchor, reload.restoreEpoch)) return;
      restorePhotoAnchor(anchor);
      updateScrollPosition();
    });
    return true;
  }

  if (restoredStackIds) {
    selection.selectBatch(restoredStackIds, anchorIndex);
    abandonDetailFocusForBatch();
  } else {
    selection.focus(anchor.photoId, anchorIndex);
  }
  refreshCardSelectionVisuals();
  updateBatchBar();
  if (anchor.detailVisible) loadDetail(anchor.photoId);
  requestAnimationFrame(function() {
    if (!reload.isCurrent()) return;
    if (!anchorSelectionIsCurrent(anchor, reload.restoreEpoch)) return;
    restorePhotoAnchor(anchor);
    updateScrollPosition();
  });
  return true;
}

/** @returns {BrowseRuleGroup | null} */
export function getBrowseRules() {
  if (!VireoFilter || !VireoFilter.getRules) return null;
  var rules = VireoFilter.getRules(); if (!rules) return null;
  var count = Array.isArray(rules) ? rules.length : (rules.rules || []).length;
  return count ? rules : null;
}

/* How many photos of the current dataset sit before ``photos[0]``. Normally 0
   — Browse loads a contiguous prefix — but a ?photo_id=... deep link starts at
   the target's page, so everything that reasons about how much of the dataset
   is on screen (tail runway, allLoaded gate, position readout) has to add it
   back. */
export function updatePreviousPhotosButton() {
  var banner = /** @type {HTMLElement} */ (document.getElementById('loadPreviousPhotosBanner'));
  if (!banner) return;
  var offset = pagination.offset;
  if (pagination.earliestPage <= 1 || offset <= 0) {
    banner.style.display = 'none';
    return;
  }
  var textEl = /** @type {HTMLElement} */ (document.getElementById('loadPreviousPhotosText'));
  if (textEl) {
    // With Stacks on the grid pages logical items, not photos, so this
    // offset counts cards — and a single card can stand for a whole burst.
    // Calling them photos would undercount, badly: fifty earlier stacks can
    // be hundreds of frames. Say what the number actually counts
    // (CORE_PHILOSOPHY, "no black boxes").
    var noun = browseStacksEnabled()
      ? (offset === 1 ? 'card' : 'cards')
      : (offset === 1 ? 'photo' : 'photos');
    var verb = offset === 1 ? 'isn’t' : 'aren’t';
    textEl.textContent =
      offset.toLocaleString() + ' earlier ' + noun + ' ' + verb +
      ' loaded — this grid starts at #' + (offset + 1).toLocaleString() + '.';
  }
  banner.style.display = 'block';
}

export async function loadPreviousPhotos() {
  if (pagination.loading || pagination.earliestPage <= 1) return false;
  // Do not prepend an offset page read from a newer database snapshot to the
  // focused page. Ingestion/deletion between those requests can overlap or
  // skip the boundary. Restarting at page 1 hands control back to the normal
  // contiguous lazy loader while keeping this user-requested transition
  // bounded to one configured-size page.
  pagination.reset();
  updatePreviousPhotosButton();
  return resetAndLoad();
}

/* ``requestOptions.focusPhotoId`` asks the server for the page that photo sits
   on rather than the requested one (see ``loadPhotos``). Only the rules
   endpoint can express it, so the returned request reports back which id it
   actually carries — a saved-collection page has to fall back to loading from
   the top rather than silently believing page 1 holds the photo. */
function buildBrowsePageRequest(/** @type {number} */ page, /** @type {number} */ requestPerPage, /** @type {BrowseLoadOptions | null} */ requestOptions = null) {
  var focusPhotoId = (requestOptions && requestOptions.focusPhotoId != null)
    ? requestOptions.focusPhotoId
    : null;
  // The other frames of a focused stack card. Any of them places the same
  // card, so a reload that dropped the frame we asked about first can still
  // be placed by one it kept — in the same request, rather than one retry
  // per frame.
  //
  // Trimmed to what one lookup accepts. Every candidate becomes a bound
  // parameter in one ``IN`` clause, so an over-long list would come back a
  // 400 — and this request runs after the window has been cleared, which
  // would leave the grid empty and the selection gone. Callers that have
  // more frames than this send the rest in a
  // further lookup (``browseFocusCandidateChunks``); the trim here is what
  // makes *this request* valid, not where the extra frames go.
  var focusPhotoIds = (requestOptions && requestOptions.focusPhotoIds
      ? requestOptions.focusPhotoIds
          .filter(function(id) { return id != null && id !== focusPhotoId; })
          .slice(0, browseLimits.maxFocusCandidates - (focusPhotoId == null ? 0 : 1))
      : []);
  if (state.activeCollectionId && !state.dashboardCollectionScope) {
    var cparams = new URLSearchParams();
    cparams.set('page', String(page));
    cparams.set('per_page', String(requestPerPage));
    cparams.set('sort', /** @type {HTMLSelectElement} */ (document.getElementById('sortSelect')).value);
    if (browseStacksEnabled()) cparams.set('stacks', '1');
    if (focusPhotoId != null) cparams.set('focus_photo_id', String(focusPhotoId));
    if (focusPhotoIds.length) {
      cparams.set('focus_photo_ids', focusPhotoIds.join(','));
    }
    return {
      url: '/api/collections/' + state.activeCollectionId + '/photos?' + cparams.toString(),
      options: {},
      focusPhotoId: focusPhotoId,
    };
  }

  /** @type {BrowseQueryBody} */ var body = {
    rules: getBrowseRules() || [],
    sort: /** @type {HTMLSelectElement} */ (document.getElementById('sortSelect')).value,
    page: page,
    per_page: requestPerPage,
    stacks: browseStacksEnabled(),
  };
  const group = /** @type {HTMLSelectElement | null} */ (document.getElementById('groupBy'))?.value;
  if (group && ['day', 'place', 'species', 'folder'].includes(group)) body.group_by = group;
  if (hasCollectionAvailabilityScope()) {
    body.include_availability = true;
    if (state.showOfflineCollectionPhotos) body.include_offline = true;
  }
  var visual = VireoFilter && VireoFilter.getVisual ? VireoFilter.getVisual() : null;
  if (visual) body.visual = visual;
  if (state.activeFolderId) body.folder_id = state.activeFolderId;
  if (state.activeCollectionId && state.dashboardCollectionScope) body.collection_id = state.activeCollectionId;
  if (focusPhotoId != null) body.focus_photo_id = focusPhotoId;
  if (focusPhotoIds.length) body.focus_photo_ids = focusPhotoIds;
  // Every caller builds this right after claiming or observing the grid
  // window, and a response from an older ``loadEpoch`` is always dropped, so
  // the server may abandon one as soon as a newer epoch's request arrives.
  var headers = Object.assign(
    { 'Content-Type': 'application/json' },
    searchLaneHeaders('grid', browseWindowSequence())
  );
  return {
    url: '/api/photos/query',
    options: {
      method: 'POST',
      headers: headers,
      body: JSON.stringify(body),
    },
    focusPhotoId: focusPhotoId,
  };
}

/* Ask the server for the result's size again, leaving the loaded rows alone.
   For a change whose effect on the total the page cannot work out from the
   rows it holds: a delete that also removed a row this window never loaded.
   A failed request leaves the total as it is; the next page request brings
   the server's count. When the totals change while the request is in flight
   (another delete, or a page load), its answer may predate that change, so
   it is dropped and the server is asked again. */
export async function refreshBrowseTotals() {
  var windowIsCurrent = observeBrowseWindow();
  var revision = pagination.totalsRevision;
  var request = buildBrowsePageRequest(1, 1);
  /** @type {BrowsePage | undefined} */ var data;
  try {
    data = await /** @type {Promise<BrowsePage>} */ (safeFetch(request.url, request.options, { toast: false }));
  } catch (e) {
    return false;
  }
  if (!data || !windowIsCurrent()) return false;
  if (pagination.totalsRevision !== revision) return refreshBrowseTotals();
  pagination.setTotals(data);
  if (VireoFilter && VireoFilter.setResultTotal) VireoFilter.setResultTotal(pagination.underlyingTotal);
  updateFilterSummary();
  refreshBrowseLightboxCounter();
  return true;
}

/* Extend a focused deep-link window upward by one page. Unlike the explicit
   "Browse from beginning" action, this preserves the user's viewport: the
   first previously-loaded card remains at the same screen position while the
   new cards are inserted above it. */
export async function prependPreviousPhotos(/** @type {BrowseLoadOptions} */ options = {}) {
  if (pagination.loading || pagination.earliestPage <= 1) return false;
  var finishLoad = pagination.beginLoad();
  var windowIsCurrent = observeBrowseWindow();
  var loadSucceeded = false;
  var requestedPage = pagination.earliestPage - 1;
  var request = buildBrowsePageRequest(requestedPage, pagination.perPage);

  try {
    /** @type {BrowsePage} */ var data = await safeFetch(request.url, request.options, {
      toast: !(options && options.silent),
    });
    if (!windowIsCurrent()) return null;

    pagination.setTotals(data);
    if (VireoFilter && VireoFilter.setResultTotal) VireoFilter.setResultTotal(pagination.underlyingTotal);
    if (VireoFilter && VireoFilter.setVisualInfo) {
      VireoFilter.setVisualInfo(data.visual || null);
    }
    (data.photos || []).forEach(function(p) {
      if (p.similarity != null) p._similarity = p.similarity;
    });

    // Offset paging can overlap by a row if an ingestion/deletion lands
    // between the focused init snapshot and this request. Never duplicate a
    // card in the live window; the next dataset reset will reconcile ordering.
    var loadedIds = new Set(state.photos.map(function(p) { return String(p.id); }));
    var preceding = (data.photos || []).filter(function(p) {
      var key = String(p.id);
      if (loadedIds.has(key)) return false;
      loadedIds.add(key);
      return true;
    });

    // Capture at response time, not request time: the user can continue
    // scrolling while the network request is in flight, and the prepend must
    // preserve the position they reached rather than undoing that movement.
    var oldFirstPhoto = state.photos.length ? state.photos[0] : null;
    var oldFirstCard = oldFirstPhoto ? getGridCard(oldFirstPhoto.id) : null;
    var oldFirstTop = oldFirstCard ? oldFirstCard.getBoundingClientRect().top : null;

    // Keep the array identity stable. The shared lightbox holds this same
    // object while it is open, so mutating it lets Previous navigation see
    // the newly prepended page without closing and reopening the viewer.
    Array.prototype.unshift.apply(state.photos, preceding);
    syncBrowseAvailableLightboxPhotos();
    pagination.prepend(requestedPage, state.photos.length);
    prependGridPhotos(preceding);
    updatePreviousPhotosButton();
    updateGridTail();
    updateFilterSummary();
    refreshBrowseLightboxCounter();

    // Adding rows changes scrollHeight. Compensate by the anchor's exact
    // layout delta so there is no visual jump, even with a responsive number
    // of grid columns.
    if (oldFirstPhoto && oldFirstTop != null) {
      var movedFirstCard = getGridCard(oldFirstPhoto.id);
      if (movedFirstCard) {
        /** @type {HTMLElement} */ (document.getElementById('gridContainer')).scrollTop +=
          movedFirstCard.getBoundingClientRect().top - oldFirstTop;
      }
    }

    if (preceding.length > 0) {
      var refreshIds = preceding.map(function(p) { return p.id; });
      loadInatStatus(refreshIds).then(function() {
        if (windowIsCurrent()) refreshGridCards(refreshIds);
      });
      fetchColorLabels(refreshIds).then(function() {
        if (windowIsCurrent()) refreshGridCards(refreshIds);
      });
    }
    loadSucceeded = true;
  } catch(e) {
    if (!windowIsCurrent()) return null;
  } finally {
    if (windowIsCurrent()) {
      finishLoad();
      if (loadSucceeded && state.anchorScanDepth === 0) {
        rearmInfiniteScrollObserver();
        requestAnimationFrame(ensureViewportHydrated);
      }
    }
  }
  return loadSucceeded;
}

export async function loadPhotos(/** @type {BrowseLoadOptions} */ options = {}) {
  if (pagination.loading) return null;
  if (pagination.allLoaded) return true;
  var finishLoad = pagination.beginLoad();
  // Extends the window its caller (resetAndLoad / bootstrap / deep link /
  // the intersection observer) already owns — observe, never claim.
  var windowIsCurrent = observeBrowseWindow();
  var loadSucceeded = false;
  var showLoading = !(options && options.silent) && state.photos.length === 0;
  var loadingState = /** @type {HTMLElement} */ (document.getElementById('loadingState'));
  if (showLoading && loadingState) {
    loadingState.textContent = 'Loading...';
    loadingState.style.display = 'block';
  }

  // ``options.focusPhotoId`` turns this into a focused load: the server
  // reports which page of the current query that photo lands on and returns
  // that page instead of the requested one. Multi-page chunking would make
  // the returned ``focus_page`` ambiguous (it counts perPage-sized pages),
  // so a focused load always asks for exactly one page.
  //
  // ``options.focusPhotoIds`` names the other photos that would do just as
  // well — the frames of a selected stack, which all share their card's
  // position. The server places the first of them the result set still
  // contains and names it in ``focus_photo_id``; the caller reads which
  // one answered from ``browseResolvedFocusPhotoId``.
  var focusPhotoId = (options && options.focusPhotoId != null)
    ? options.focusPhotoId
    : null;
  var focusPhotoIds = (options && options.focusPhotoIds) || null;
  if (focusPhotoId != null) state.browseResolvedFocusPhotoId = null;
  var chunk = tailLoadChunk(focusPhotoId);
  var reqPage = (pagination.currentPage - 1) / chunk + 1;
  var reqPerPage = pagination.perPage * chunk;

  var request = buildBrowsePageRequest(
    reqPage, reqPerPage,
    focusPhotoId == null
      ? null
      : { focusPhotoId: focusPhotoId, focusPhotoIds: focusPhotoIds }
  );

  try {
    /** @type {BrowsePage} */ var data = await /** @type {Promise<BrowsePage>} */ (safeFetch(request.url, request.options));
    if (!windowIsCurrent()) return null;  // grid was reset mid-flight; drop stale response
    applyLoadedPage(data, request, chunk, windowIsCurrent);
    loadSucceeded = true;
  } catch(e) {
    if (!windowIsCurrent()) return null;
    if (showLoading && loadingState) {
      loadingState.textContent = 'Error loading photos.';
    }
  } finally {
    if (windowIsCurrent()) {
      finishLoad();
      if (showLoading && loadingState) loadingState.style.display = 'none';
      // Re-check the scan depth live (not a load-start snapshot): a stale
      // scan can drain during our fetch, and its own hydration rAF then
      // bails on loading=true. In that overlap this load is the current
      // view's only chance to re-arm.
      if (loadSucceeded && state.anchorScanDepth === 0) {
        rearmInfiniteScrollObserver();
        // Chain: keep loading while the viewport is at or past the loading
        // boundary (rAF so the freshly appended cards have a layout first).
        requestAnimationFrame(ensureViewportHydrated);
      }
    }
  }
  return loadSucceeded;
}

// When placeholder cells are already visible, the user is actively
// waiting on this load — fetch several pages in one request. Chunks must
// stay aligned to perPage-sized pages so page/per_page arithmetic holds
// (server caps per_page at 500).
function tailLoadChunk(/** @type {number | null} */ focusPhotoId) {
  var chunk = 1;
  var tailEl = document.getElementById('gridTail');
  if (focusPhotoId == null && tailEl && tailEl.firstElementChild) {
    var contRect = /** @type {HTMLElement} */ (document.getElementById('gridContainer')).getBoundingClientRect();
    if (tailEl.firstElementChild.getBoundingClientRect().top < contRect.bottom) {
      var pagesLoaded = pagination.currentPage - 1;
      if (pagination.perPage * 4 <= 500 && pagesLoaded % 4 === 0) chunk = 4;
      else if (pagination.perPage * 2 <= 500 && pagesLoaded % 2 === 0) chunk = 2;
    }
  }
  return chunk;
}

function applyLoadedPage(
  /** @type {BrowsePage} */ data,
  /** @type {ReturnType<typeof buildBrowsePageRequest>} */ request,
  /** @type {number} */ chunk,
  /** @type {() => boolean} */ windowIsCurrent
) {
  pagination.setTotals(data);
  // Availability totals are photo counts, so they are read from the same
  // response that feeds ``totalUnderlyingPhotos`` — never from the
  // stack-collapsed ``data.total``.
  updateOfflineCollectionState(data);
  showGridSummaryCount(data);
  if (VireoFilter && VireoFilter.setResultTotal) VireoFilter.setResultTotal(pagination.underlyingTotal);
  if (VireoFilter && VireoFilter.setVisualInfo) {
    VireoFilter.setVisualInfo(data.visual || null);
  }
  (data.photos || []).forEach(function(p) {
    if (p.similarity != null) p._similarity = p.similarity;
  });
  // A focused load can come back from the middle of the dataset. Anchor
  // the loaded window on that page — the same shape a ?photo_id deep link
  // produces — so ``loadedWindowOffset`` keeps reporting how much of the
  // result set sits above the grid and the "N earlier photos aren't
  // loaded" banner says so out loud. Without a resolved position the
  // server served the page we asked for, so leave the window alone.
  var focusedPage = null;
  if (request.focusPhotoId != null && (data.photos || []).length > 0
      && typeof data.focus_index === 'number' && Number.isInteger(data.focus_index) && data.focus_index >= 0
      && typeof data.focus_page === 'number' && Number.isInteger(data.focus_page) && data.focus_page >= 1) {
    focusedPage = data.focus_page;
    // Which candidate the server placed the page by. Usually the one we
    // asked about first; a stack whose leading frames this result set
    // dropped answers with a frame it kept.
    state.browseResolvedFocusPhotoId = typeof data.focus_photo_id === 'number' && Number.isInteger(data.focus_photo_id)
      ? data.focus_photo_id
      : request.focusPhotoId;
  }
  var firstNewIdx = state.photos.length;

  if (data.photos.length > 0) {
    // Keep the array identity stable. The shared lightbox navigates the
    // same object and can therefore continue into this newly loaded page.
    Array.prototype.push.apply(state.photos, data.photos);
    syncBrowseAvailableLightboxPhotos();
    // A deep-link window starts partway in, so it is exhausted when it
    // reaches the end of the dataset — not when it holds ``totalPhotos``
    // rows, which it never would.
  }
  pagination.append(state.photos.length, chunk, focusedPage, data.photos.length === 0);
  if (focusedPage !== null) updatePreviousPhotosButton();

  if (firstNewIdx === 0) renderGrid();
  else appendGridPhotos(data.photos, firstNewIdx);
  updateGridTail();
  updateFilterSummary();
  refreshBrowseLightboxCounter();

  // Refresh appended cards once async metadata resolves — appendGridPhotos
  // only renders each page once, so badges/labels would otherwise stay
  // missing until an unrelated full grid render.
  if (data.photos.length > 0) {
    var refreshIds = data.photos.map(function(p) { return p.id; });
    loadInatStatus(refreshIds).then(function() {
      if (windowIsCurrent()) refreshGridCards(refreshIds);
    });
    fetchColorLabels(refreshIds).then(function() {
      if (windowIsCurrent()) refreshGridCards(refreshIds);
    });
  }
}
