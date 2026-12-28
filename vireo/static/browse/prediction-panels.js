/* Browse: prediction panels for the detail and selection views. ES module (see
   browse/README.md). */
import { selection } from './selection-state.js';
import { PREDICTION_COLLAPSE_AT, state } from './state.js';
import { formatPredictionConfidence, openPredictionInReview, photoPredictions, selectionPredictionRowHtml } from './shared.js';
import { openLightbox, safeFetch, showToast, speciesNavigation } from './shared.js';
import { _refreshBrowseKeywordState } from './batch-actions.js';
import { updateBatchBar } from './batch-bar.js';
import { loadDetail, showUndoToast } from './detail.js';
import { refreshPendingSyncBanner } from './edit-actions.js';
import { refreshGridCards } from './grid.js';
import { browsePhotoIsAvailable } from './lightbox.js';
import { resetAndLoad } from './loading.js';
import { observeBrowseWindow } from './window-requests.js';
import { panelLoaders } from './panel-loaders.js';
import { panelRequests } from './panel-requests.js';
import { selectionPanel } from './selection-panel-state.js';
import { findBrowsePhoto, loadSelectionKeywordSuggestions } from './selection-panel.js';
import { getActiveSelection, refreshCardSelectionVisuals } from './selection.js';
import {
  MUTATION_KEYWORD, MUTATION_PREDICTION, refreshActiveCollectionAfterMembershipChange,
  scheduleCollectionCountsRefresh, sortSelectRanksOnPredictionConfidence,
} from './sidebar-collections.js';
import { loadKeywords } from './sidebar-keywords.js';
import { hydrateBrowseStackCoverMembers } from './stacks.js';

export async function loadDetailPredictions(/** @type {number} */ photoId) {
  return panelLoaders.detailPredictions.load(photoId);
}

function toggleDetailPredictions() {
  state.detailPredictionsExpanded = !state.detailPredictionsExpanded;
  if (state._detailPredictionData) {
    renderDetailPredictions(state._detailPredictionData.data, state._detailPredictionData.photoId);
  }
}

// Every button this panel renders is wired through here, by one delegated
// listener on the panel container, and its markup carries integers only: an
// index into `detailPredictionGroups` and a photo id. See the comment on
// `detailPredictionGroups` for what interpolating a species name into an
// inline handler attribute did to Say's Phoebe.
function handleDetailPredictionClick(/** @type {MouseEvent} */ ev) {
  var btn = ev.target instanceof Element
    ? /** @type {HTMLElement | null} */ (ev.target.closest('[data-prediction-action]')) : null;
  if (!btn) return;
  var action = btn.getAttribute('data-prediction-action');
  if (action === 'toggle') { toggleDetailPredictions(); return; }
  if (action === 'review') {
    openPredictionInReview(Number(btn.getAttribute('data-photo-id')));
    return;
  }
  // The array is rebuilt on every render alongside the markup that indexes
  // into it, so a missing entry means the panel repainted under the click.
  // Doing nothing is the honest outcome: the row the user aimed at is gone.
  var group = state.detailPredictionGroups[
    Number(btn.getAttribute('data-prediction-group'))
  ];
  if (!group || state.detailPredictionGroupsPhotoId == null) return;
  if (action === 'accept') {
    acceptDetailPredictions(
      group.ids, state.detailPredictionGroupsPhotoId, group.species,
    );
  } else if (action === 'reject') {
    rejectDetailPredictions(group.ids, state.detailPredictionGroupsPhotoId);
  }
}

var detailPredictionsClickBound = false;

export function renderDetailPredictions(/** @type {DetailPredictionsResponse} */ data, /** @type {number} */ photoId) {
  var list = /** @type {HTMLElement} */ (document.getElementById('detailPredictions'));
  if (!list) return;
  // The container is static in the template and only its children are
  // replaced, so one delegated listener outlives every repaint.
  if (!detailPredictionsClickBound) {
    detailPredictionsClickBound = true;
    list.addEventListener('click', handleDetailPredictionClick);
  }
  // Cleared before any early return: buttons from the previous render are
  // about to be replaced, and a leftover table would let a click resolve to
  // a row this render decided not to show.
  state.detailPredictionGroups = [];
  state.detailPredictionGroupsPhotoId = photoId;
  state._detailPredictionData = { data: data, photoId: photoId };
  const result = photoPredictions(/** @type {BrowseDetailPredictionPayload} */ (data),photoId,
    state.detailPredictionsExpanded,PREDICTION_COLLAPSE_AT);
  state.detailPredictionGroups = result.groups;
  list.innerHTML = result.html;
}

// Everything the prediction panels display is DERIVED state: a row's
// `effective_category` (ambiguous or not) and a selection row's
// `keyworded_count` / `missing_photo_ids` are all recomputed by the server
// from the photos' CURRENT species keywords and prediction_review status. So
// the panels go stale on far more than accept/reject — any keyword add,
// remove or retype, and any undo/redo, invalidates them too. An "Accept on 38"
// button left over from before the user keyworded 10 of those photos states a
// falsehood, which CORE_PHILOSOPHY.md's "no black boxes" forbids outright.
//
// Rather than bolt a reload onto each mutation site (which is how this drifted
// in the first place), panel freshness hangs off the chokepoints every
// mutation already passes through:
//   * `_refreshBrowseKeywordState` — every keyword write in Browse calls it,
//     because card badges have to be refetched anyway;
//   * `refreshBrowseSidebarPanels` — the shared history refresh hook repaints
//     the whole sidebar after undo/redo reverses keywords and predictions;
//   * `_afterPredictionMutation` / `rejectDetailPredictions` — status writes.
// A future keyword mutation path therefore gets panel freshness for free.
//
// `opts.skipDetail` is for callers about to run a full `loadDetail`, which
// re-fetches the photo AND its predictions: without it one accept would issue
// two identical prediction requests.
export function refreshPredictionPanels(/** @type {BrowsePredictionRefreshOptions} */ opts = {}) {
  opts = opts || {};
  // Drop the cache key first: `loadSelectionPredictions` early-returns when
  // the key matches, and the selection itself has not changed here — only the
  // state its rows are computed from.
  panelRequests.predictions.invalidate();
  var selection = getActiveSelection();
  if (selection.length > 1) loadSelectionPredictions(selection);
  // Only one of the two panels is on screen at a time: a multi-selection
  // replaces the single-photo detail with the batch inspector. Guarding on
  // the selection as well as the pointer keeps a stale `detailPhotoId` from
  // repainting the departed anchor's rows underneath a batch selection.
  else if (!opts.skipDetail && state.detailPhotoId != null) {
    loadDetailPredictions(state.detailPhotoId);
  }
}

// Undo/redo lives in the shared navbar and writes straight to the database:
// undoing a `prediction_accept` returns the row to pending AND strips the
// keyword it added. Both halves of that revert have a panel in Browse's right
// sidebar, so an undo that repainted only the prediction panels left the
// Keywords section listing a keyword the database no longer holds — the same
// falsehood in the other direction.
//
// Undo/redo is the one mutation source Browse cannot route through its own
// call sites: the navbar writes and then calls the refresh hook. So this repaints the
// sidebar wholesale rather than naming the panel that happens to be wrong
// today, and a panel added to that sidebar later is refreshed by default
// instead of silently going stale until someone notices.
function refreshBrowseSidebarPanels() {
  var selection = getActiveSelection();
  // Single photo: `loadDetail` re-fetches the photo AND its predictions in one
  // request, so it refreshes both halves. Tell the prediction half to skip its
  // own fetch — the `skipDetail` de-duplication `_afterPredictionMutation`
  // already relies on.
  var reloadingDetail = selection.length <= 1 && state.detailPhotoId != null;
  refreshPredictionPanels({skipDetail: reloadingDetail});
  // Multi-selection: the batch inspector's keyword suggestions are computed
  // from the selection's current keywords, and its loader early-returns on an
  // unchanged selection key — which is exactly this case, since the selection
  // did not move, only the state behind it.
  if (selection.length > 1) {
    panelRequests.keywords.invalidate();
    loadSelectionKeywordSuggestions(selection);
  } else if (reloadingDetail && state.detailPhotoId != null) {
    loadDetail(state.detailPhotoId);
  }
}

export async function afterHistoryChange() {
  // History can change membership and ordering, including photos outside the
  // loaded page. Re-run the current query for both toolbar and keyboard actions.
  var previousSelection = new Set(selection.batchIds);
  var cachedMemberIds = new Set();
  Object.values(state.browseStackMembers).forEach(function(members) {
    members.forEach(function(photo) { cachedMemberIds.add(photo.id); });
  });
  // ``focusAnchor``: an undone rating or keyword can move the anchored card
  // anywhere in the current sort, and paging to find it walks the catalog.
  // The ids this function restores below all belong
  // to the anchored card — ``captureSelectedPhotoAnchor`` only anchors a
  // single photo or a single stack — so the focused window holds them.
  // Undo/redo can restore or remove species keywords without changing the
  // scope, so force the species facet to refetch; resetAndLoad's unforced
  // refresh then matches the new request key and only re-renders.
  speciesNavigation.refresh(true);
  var loaded = await resetAndLoad({
    preserveAnchor: true, focusAnchor: true, preserveCollection: true,
  });
  if (loaded === false) throw new Error('Could not reload Browse');
  if (loaded !== true) return;
  // resetAndLoad has cleared selection; the reload settled with the grid
  // interactive. If the user clicks another card while we hydrate uncached
  // stack members below, selectPhoto() bumps anchorRestoreEpoch — the same
  // signal every other async selection path (Select all, keyword suggestions,
  // batch-delete companion count) uses to know its captured ids no longer
  // reflect what the user wants. Snapshot the epoch here so the restore
  // below can bail out instead of folding the pre-undo ids back into the
  // fresh selection, which would replace a new single-card pick or merge
  // into a new batch.
  var restoreEpoch = state.anchorRestoreEpoch;
  var windowIsCurrent = observeBrowseWindow();
  for (var cover of state.photos.slice()) {
    var memberIds = cover.browse_stack && cover.browse_stack.photo_ids;
    // Selected members count as much as cached ones. A stack selected by a
    // click on its collapsed card has never been expanded, so its hidden
    // frames are in `previousSelection` and in no member cache; without
    // hydrating them, the restore below finds only the cover and the whole
    // stack quietly shrinks to one frame across an undo.
    if (memberIds && memberIds.some(function(id) {
      return cachedMemberIds.has(id) || previousSelection.has(id);
    })) {
      var status = await hydrateBrowseStackCoverMembers(cover, windowIsCurrent);
      if (!windowIsCurrent()) return;
      if (status === 'unresolved') throw new Error('Could not reload stack members');
    }
  }
  if (state.anchorRestoreEpoch === restoreEpoch) {
    // Restore only selections that still belong to the refreshed query.
    previousSelection.forEach(function(id) {
      var photo = findBrowsePhoto(id);
      if (photo && browsePhotoIsAvailable(photo)) selection.addToBatch(id);
    });
  }
  refreshCardSelectionVisuals();
  updateBatchBar();
  refreshBrowseSidebarPanels();
  scheduleCollectionCountsRefresh();
  refreshPendingSyncBanner();
}

// Accepting writes a keyword, so every surface that counts keywords has to be
// told — the same fan-out applySelectionKeyword performs. refreshPendingSyncBanner
// matters especially: an accept queues a pending XMP change.
async function _afterPredictionMutation(/** @type {number[]} */ photoIds, /** @type {BrowsePredictionMutationOptions | undefined} */ opts) {
  opts = opts || {};
  var reloadingDetail = !!(
    opts.reloadDetail
    && opts.photoId != null
    && state.detailPhotoId === opts.photoId
  );
  panelRequests.keywords.invalidate();
  // Refreshes the grid's keyword state AND, through it, both prediction
  // panels: the accept changed the photos' species keywords, so the surviving
  // rows' ambiguity and keyworded counts have both moved. `skipDetail` keeps
  // one accept from issuing two identical prediction requests, since
  // `loadDetail` below re-fetches the photo AND its predictions.
  await _refreshBrowseKeywordState(photoIds, { skipDetail: reloadingDetail });
  var selection = getActiveSelection();
  if (selection.length > 1) loadSelectionKeywordSuggestions(selection);
  if (reloadingDetail && opts.photoId != null) loadDetail(opts.photoId);
  loadKeywords();
  scheduleCollectionCountsRefresh();
  refreshActiveCollectionAfterMembershipChange([MUTATION_KEYWORD, MUTATION_PREDICTION]);
  refreshPendingSyncBanner();
  // Only when the call actually accepted something. batch-accept returns
  // success with `accepted: 0` for a payload whose rows have all been decided
  // or become ambiguous since the panel rendered, and records no undoable
  // edit — so an unconditional toast would advertise, and Ctrl+Z would
  // reverse, some older unrelated edit.
  if (opts.accepted !== 0) showUndoToast();
}

// A stale panel can submit rows the server then declines to accept: decided
// elsewhere, no longer unambiguous against the photos' current keywords, or
// superseded by a later classification run.
// The refreshed panel shows the survivors, but the gap between "Accept on 35"
// and 33 accepts has to be named, not left for the user to notice — the same
// rule that made the button disclose its count in the first place.
function _reportSkippedAccepts(/** @type {BrowsePredictionMutation | null} */ data) {
  if (!data) return;
  var parts = [];
  if (data.already_decided) {
    parts.push(data.already_decided + ' already decided elsewhere');
  }
  if (data.skipped_ambiguous) {
    parts.push(data.skipped_ambiguous +
      ' now conflicting with keywords — resolve in Review');
  }
  // Named separately from the conflict case on purpose: nothing is wrong with
  // these photos and there is nothing to resolve. Classification re-ran with a
  // different label set, so the row this panel rendered is no longer the
  // current one — the refresh below replaces it.
  if (data.skipped_superseded) {
    parts.push(data.skipped_superseded +
      ' replaced by a newer classification run');
  }
  // Photo left the library between the parse-time ownership check and the
  // batch's lock (folder removed from the library, etc.). Its own name
  // because the user's next step is neither Review nor a re-run — a panel
  // refresh drops the photo from view.
  if (data.skipped_out_of_workspace) {
    parts.push(data.skipped_out_of_workspace +
      ' no longer in this library');
  }
  // Another tab ungrouped or edited the row, so its current consensus
  // species is not the one this button labelled. Reported so the gap between
  // "Accept on 35 Bald Eagle" and 33 accepts is spoken, not swallowed.
  if (data.skipped_species_drifted) {
    parts.push(data.skipped_species_drifted +
      ' species changed since the panel loaded');
  }
  if (!parts.length) return;
  var accepted = data.accepted || 0;
  showToast((accepted ? 'Accepted ' + accepted + ' photo' +
    (accepted === 1 ? '' : 's') + '; skipped ' : 'Nothing accepted: ') +
    parts.join(', '), 'warning');
}

async function acceptDetailPredictions(/** @type {number[]} */ predictionIds, /** @type {number} */ photoId, /** @type {string | undefined} */ expectedSpecies) {
  if (!predictionIds || !predictionIds.length) return;
  var data;
  try {
    data = await safeFetch('/api/predictions/batch-accept', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        prediction_ids: predictionIds,
        // The species the button labelled — passed so the server can refuse
        // rows whose grouping (and therefore consensus) drifted after the
        // panel rendered but before the accept lands.
        expected_species: expectedSpecies || null,
      }),
    });
  } catch(e) { return; }
  await _afterPredictionMutation(
    [photoId],
    { photoId: photoId, reloadDetail: true, accepted: (data || {}).accepted },
  );
  _reportSkippedAccepts(data);
}

// The reject side of _reportSkippedAccepts. batch-reject skips the same
// already-decided and superseded rows, and a stale panel's Reject dropping
// rows without saying so is the same silent gap on the other button.
function _reportSkippedRejects(/** @type {BrowsePredictionMutation | null} */ data) {
  if (!data) return;
  var parts = [];
  if (data.already_decided) {
    parts.push(data.already_decided + ' already decided elsewhere');
  }
  if (data.skipped_superseded) {
    parts.push(data.skipped_superseded +
      ' replaced by a newer classification run');
  }
  // As on acceptance, the photo left the library between the parse-time ownership check and the batch's lock, so
  // the response is `rejected: 0, skipped_out_of_workspace: 1`. Named
  // separately for the same reason — silence here is a click that visibly
  // did nothing, and the user hunting for a broken button.
  if (data.skipped_out_of_workspace) {
    parts.push(data.skipped_out_of_workspace +
      ' no longer in this library');
  }
  if (!parts.length) return;
  var rejected = data.rejected || 0;
  showToast((rejected ? 'Rejected ' + rejected + '; skipped ' :
    'Nothing rejected: ') + parts.join(', '), 'warning');
}

async function rejectDetailPredictions(/** @type {number[]} */ predictionIds, /** @type {number} */ photoId) {
  if (!predictionIds || !predictionIds.length) return;
  var data;
  try {
    data = await safeFetch('/api/predictions/batch-reject', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({prediction_ids: predictionIds}),
    });
  } catch(e) { return; }
  _reportSkippedRejects(data);
  // A reject changes no keywords, so only the prediction rows need repainting.
  if (data.rejected) showUndoToast();
  refreshPredictionPanels();
  // A rejection can change membership in prediction-status collections
  // (e.g. "pending predictions"): refresh counts and re-evaluate the
  // active collection so the grid and counts don't lag behind the DB.
  // The accept path fans out the same way via _afterPredictionMutation.
  scheduleCollectionCountsRefresh();
  // Rejection changes prediction status but writes no keywords, so a
  // keyword/species/count filter cannot notice this edit; naming
  // ``MUTATION_KEYWORD`` here forced ``dependsOnMutation`` to reload those
  // grids anyway, clearing the selection and detail panel for a result set
  // that could not have changed.
  refreshActiveCollectionAfterMembershipChange([MUTATION_PREDICTION]);
  refreshPredictionConfidenceBadges([photoId]);
}

/* The reject path's badge refresh. Rejecting writes no keywords, so it
   deliberately does not go through _refreshBrowseKeywordState — but it does
   change the photo's top prediction, and with the Prediction confidence card
   field on, the badge would otherwise keep showing the score the user just
   threw away. Accepts get the same value for free
   from the /by-ids fetch _refreshBrowseKeywordState already makes.

   Skipped when the card field is off (nothing displays the number) and when
   the active sort ranks on confidence (the caller reloads the whole grid,
   which replaces these cards outright). */
async function refreshPredictionConfidenceBadges(/** @type {number[]} */ photoIds) {
  if (state.cardFields.indexOf('prediction_confidence') === -1) return;
  if (sortSelectRanksOnPredictionConfidence()) return;
  var ids = Array.from(new Set(photoIds || [])).filter(function(id) {
    return !!findBrowsePhoto(id);
  });
  if (!ids.length) return;
  try {
    var data = await safeFetch('/api/photos/by-ids', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: ids}),
    }, {toast: false});
    var touched = /** @type {number[]} */ ([]);
    (data.photos || []).forEach(function(/** @type {BrowsePhoto} */ updated) {
      var local = findBrowsePhoto(updated.id);
      if (!local || local.prediction_confidence_is_stack_lead) return;
      local.prediction_confidence = updated.prediction_confidence === undefined
        ? null : updated.prediction_confidence;
      touched.push(updated.id);
    });
    if (touched.length) refreshGridCards(touched);
  } catch (e) {
    // The reject itself succeeded; a stale badge until the next reload is
    // not worth a toast on top of the ones _reportSkippedRejects may show.
  }
}

export async function loadSelectionPredictions(/** @type {number[]} */ ids) {
  return panelLoaders.predictions.load(ids);
}

export function toggleSelectionPredictions() {
  var data = selectionPanel.predictions.toggle();
  if (data) {
    renderSelectionPredictions(data.predictions, data.selectedCount, data.meta);
  }
}

export function renderSelectionPredictions(/** @type {SelectionPredictionSuggestion[]} */ predictions, /** @type {number} */ selectedCount, /** @type {SelectionPredictionMeta} */ meta) {
  var list = /** @type {HTMLElement} */ (document.getElementById('selectionPredictions'));
  if (!list) return;
  meta = meta || {};
  selectionPanel.predictions.reset();
  selectionPanel.predictions.remember(predictions, selectedCount, meta);
  // The floor is the user's own setting, so hidden rows get counted out loud
  // rather than vanishing into an empty-looking panel.
  var hidden = meta.below_threshold_count || 0;
  var hiddenNote = hidden
    ? '<div class="prediction-below-threshold">' + hidden +
      (hidden === 1 ? ' prediction is' : ' predictions are') +
      ' below your relative species score threshold (' +
      formatPredictionConfidence(meta.threshold || 0) + ').</div>'
    : '';
  // The endpoint's borrowed-suppression counter, and the two-way empty
  // state it fed, were retired with the server-side bucket suppression that
  // produced it: a bucket can no longer be dropped for borrowed evidence,
  // so the count would always read zero and the two empty-state sentences
  // would always resolve to the same one. See
  // ``api_selection_prediction_suggestions``.
  if (!predictions.length) {
    list.innerHTML = '<div class="selection-empty">' +
      'No pending predictions on the selected photos.</div>' + hiddenNote;
    return;
  }

  // Sorted strongest-first by the endpoint, so the collapse keeps the species
  // most worth acting on and names the rest.
  var shown = selectionPanel.predictions.isExpanded()
    ? predictions
    : predictions.slice(0, PREDICTION_COLLAPSE_AT);
  selectionPanel.predictions.replaceRows(shown);
  var collapsed = predictions.length - shown.length;

  var html = shown.map(function(p, /** @type {number} */ idx) {
    return selectionPredictionRowHtml(p, idx, selectedCount);
  }).join('');
  if (collapsed > 0) {
    html += '<button class="prediction-toggle" data-selection-action="prediction-toggle">Show ' +
      collapsed + ' more predicted species</button>';
  } else if (selectionPanel.predictions.isExpanded() && predictions.length > PREDICTION_COLLAPSE_AT) {
    html += '<button class="prediction-toggle" data-selection-action="prediction-toggle">Show fewer</button>';
  }
  list.innerHTML = html + hiddenNote;
}

// "Show N photos" — open just the photos a prediction row counts, so the
// user can judge the detection before accepting anything. Deliberately
// read-only: nothing here changes the selection, the grid, or any keyword.
export async function showSelectionPredictionPhotos(/** @type {number} */ idx, /** @type {HTMLButtonElement | undefined} */ button = undefined) {
  var row = selectionPanel.predictions.getRow(idx);
  var ids = row ? row.photoIds : [];
  if (!ids.length) return;
  // Both the selection and the latest Show click must still own this result.
  var panelIsCurrent = panelRequests.predictions.observe();
  const request = panelRequests.predictionPhotos.begin(); if (!request) return;
  var label = button ? button.textContent : '';
  if (button) {
    button.disabled = true;
    button.textContent = 'Loading…';
  }
  var fetched = /** @type {BrowsePhoto[]} */ ([]);
  try {
    // /api/photos/by-ids caps each POST at 500 ids, and a selection can
    // carry up to 1,000 photos, so chunk rather than silently truncating.
    for (var offset = 0; offset < ids.length; offset += 500) {
      var data = await safeFetch('/api/photos/by-ids', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({photo_ids: ids.slice(offset, offset + 500)}),
      });
      if (!panelIsCurrent() || !request.isCurrent()) return;
      fetched = fetched.concat(data.photos || []);
    }
  } catch (e) {
    return;
  } finally {
    if (button) {
      button.disabled = false;
      button.textContent = label;
    }
  }
  if (!panelIsCurrent() || !request.isCurrent()) return;
  if (!fetched.length) {
    showToast('Could not open those photos — they are no longer in this library.', 'warning');
    return;
  }
  // by-ids drops photos that left the library between the panel's render
  // and this click. Say so rather than opening a lightbox whose counter
  // quietly reads "1 / 1" under a button that promised 2.
  if (fetched.length < ids.length) {
    showToast('Showing ' + fetched.length + ' of ' + ids.length +
      ' photos — the rest are no longer in this library.', 'warning');
  }
  var first = fetched[0]; if (first) openLightbox(first.id, first.filename || '', fetched);
}

export async function acceptSelectionPrediction(/** @type {number} */ idx, /** @type {boolean} */ onAll = false, /** @type {HTMLButtonElement | undefined} */ button = undefined) {
  var row = selectionPanel.predictions.getRow(idx);
  if (!row) return;
  var ids = row.acceptableIds;
  if (!onAll && !ids.length) return;
  var expectedSpecies = row.species;
  var selection = getActiveSelection();
  if (!expectedSpecies || !selection.length) return;
  // Restore whatever label the button was rendered with rather than a
  // hardcoded one: "Accept on all" now carries the selection count, and a
  // fixed string here would quietly drop the number on every button that
  // finished a request.
  var restoreLabel = button ? button.textContent : null;
  if (button) {
    button.disabled = true;
    button.textContent = 'Accepting…';
  }
  var data;
  try {
    data = await safeFetch('/api/predictions/batch-accept', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        prediction_ids: ids,
        // Name the species the button will apply. If another tab shifted
        // the row's consensus after this panel rendered, the server skips
        // the drifted row rather than tagging with something the user was
        // never shown.
        expected_species: expectedSpecies || null,
        photo_ids: onAll ? selection : undefined,
      }),
    });
  } catch(e) { return; }
  finally {
    if (button) {
      button.disabled = false;
      button.textContent = restoreLabel;
    }
  }
  await _afterPredictionMutation(
    selection, { accepted: (data || {}).accepted },
  );
  _reportSkippedAccepts(data);
}
