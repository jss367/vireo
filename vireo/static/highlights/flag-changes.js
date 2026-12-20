// The lightbox's flag changes: a reject leaves the grid (with Undo), an
// un-reject reloads, and a pick or unpick refetches its bucket so the order
// matches the server's.
// ES module.

import { advanceHighlightLightboxAfterReject, showHighlightUndo } from './lightbox.js';
import { loadHighlights } from './loading.js';
import { findAllHighlightPhotoContainers, findHighlightPhoto, refetchBucketFromZero } from './ordering.js';
import { curationFilterAffectedByReject, removeRejectedPhotoFromModel } from './rejects.js';
import { render } from './render.js';
import { lightboxPhotoList } from './shared.js';
import { state } from './state.js';

/** @param {Event} e */
export function onHighlightFlagChanged(e) {
  var detail = /** @type {CustomEvent<HighlightsFlagChange>} */ (e).detail;
  if (!detail || detail.photoId == null) return;
  if (detail.flag === 'rejected') {
    var photo = findHighlightPhoto(detail.photoId);
    var rejected = photo || lightboxPhotoList()?.find(function(p) { return p.id === detail.photoId; });
    if (rejected) showHighlightUndo(rejected, detail.previousFlag || rejected.flag || 'none');
    advanceHighlightLightboxAfterReject(detail.photoId);
    // Track before mutating: during an in-flight restore reload the photo may
    // not be in state.currentData yet, so removeRejectedPhotoFromModel returns false
    // — but the id must still be remembered so the reload's prune drops it.
    // Stamp the current load seq so only reloads issued no later than now prune
    // it (a reload issued afterward already reflects the rejection server-side).
    state.rejectedFromGrid.add(detail.photoId);
    state.rejectedAtLoadSeq[detail.photoId] = state.highlightsLoadSeq;
    // A highlight filter set to yes/no may need to hide the bucket when the
    // rejected photo is its last highlight: eligible_only server-side drops
    // that stored row, but the local prune path leaves
    // has_highlight_selection stale. Reload authoritatively so the visible
    // buckets match the backend's filter state. Check every bucket entry: a
    // two-species photo may be a highlight only in a bucket other than the
    // one the lightbox was opened from, and findHighlightPhoto returns the
    // preferred entry whose is_highlighted would then be false even though
    // another bucket's state goes stale.
    var hits = findAllHighlightPhotoContainers(detail.photoId);
    var filterAffected = hits.some(function(h) { return curationFilterAffectedByReject(h.photo); });
    // A comparison opened from the explanation may be past the loaded
    // page. Refresh its link and the full row count after rejecting it.
    // In a row that shows some burst by one photo, any photo may be what
    // holds a burst together: rejecting the one that stands for it, one under
    // it, or a pick or highlight between two others changes which photos the
    // server shows first and their counts. A row with no photo moved down
    // cannot gain one by losing a photo.
    var burstRows = burstRowsHolding(hits);
    if (!photo || filterAffected || state.currentData?.scope === 'collection') {
      removeRejectedPhotoFromModel(detail.photoId);
      loadHighlights();
    } else if (removeRejectedPhotoFromModel(detail.photoId)) {
      render();
      refetchBurstRows(burstRows);
    }
  } else if (state.rejectedFromGrid.has(detail.photoId)) {
    // A previously-rejected photo was un-rejected — it re-qualifies for
    // highlights, so refetch to restore it (and the Save-as-Collection list)
    // in its correct bucket. Tracking the set keeps this scoped to genuine
    // reappearances, not every Pick/Unflag on a photo still in the grid.
    state.rejectedFromGrid.delete(detail.photoId);
    delete state.rejectedAtLoadSeq[detail.photoId];
    loadHighlights();
  } else if (state.currentData?.scope === 'collection') {
    // A flag can change smart collection membership, including its last species row.
    loadHighlights();
  } else {
    handleHighlightPickChange(detail);
  }
}

// An unidentified photo belongs to exactly one row. A named photo
// with two species can be loaded in one row and past the loaded page of the
// other, so the rows come from the species every entry names
// (`bucket_species_list`) and not only from the rows it was found in.
/** @param {HighlightsPhotoHit[]} hits @returns {HighlightsSection[]} */
function burstRowsHolding(hits) {
  var other = hits.find(function(hit) { return !hit.bucket; });
  if (other) return other.section.burst_mate_count ? [other.section] : [];
  /** @type {Set<string>} */
  var names = new Set();
  hits.forEach(function(hit) {
    if (hit.bucket) names.add(hit.bucket.species);
    (hit.photo.bucket_species_list || []).forEach(function(name) { names.add(name); });
  });
  return ((state.currentData && state.currentData.buckets) || []).filter(function(bucket) {
    return names.has(bucket.species) && !!bucket.burst_mate_count;
  });
}

// The rejected photo is already off the grid; this replaces each row's loaded
// photos with the server's order, so the burst it left is led by the photo
// the server now puts first and pagination continues from that order.
/** @param {HighlightsSection[]} rows */
function refetchBurstRows(rows) {
  if (!rows.length) return;
  Promise.allSettled(rows.map(function(row) { return refetchBucketFromZero(row, row.species == null); }))
    .then(function(results) {
      if (results.some(function(r) { return r.status === 'fulfilled' && r.value; })) render();
    });
}

/**
 * Pick/Unpick from the lightbox: the visible row is a slice(0, perRow) of
 * bucket.photos, and the backend applies the +0.08 highlight_score bonus +
 * picked_first ordering + `apply_highlight_preferences` before serving that
 * ordering. Rather than mirror all of that in JS (which has already produced
 * a stream of ordering bugs against highlights, the score clamp,
 * best_timestamp, and the has_more offset), refetch the bucket
 * authoritatively so the client window is always what a full reload would
 * produce.
 * @param {HighlightsFlagChange} detail
 */
function handleHighlightPickChange(detail) {
  var prev = detail.previousFlag || findHighlightPhoto(detail.photoId)?.flag || 'none';
  var next = detail.flag || 'none';
  if (prev === next) return;
  if (prev !== 'flagged' && next !== 'flagged') return;
  var hits = findAllHighlightPhotoContainers(detail.photoId);
  if (!hits.length) {
    // Eviction path: a prior unpick's refetchBucketFromZero can drop a photo
    // out of the loaded window when it was only visible because picked_first
    // promoted it. If the lightbox is still open on that photo and the user
    // re-picks, we no longer have a bucket reference for a targeted refetch —
    // reload everything so the fresh picked_first ordering brings the photo
    // back into a bucket window (and the Save-as-Collection payload).
    loadHighlights();
    return;
  }
  // Mutate the shared photo reference immediately so any UI that reads
  // photo.flag between now and the refetch resolving (e.g. the still-open
  // lightbox controls) reflects the new pick state; the refetch then replaces
  // the bucket's photo array with the server-authoritative order. A photo
  // with two species sits in two buckets; refetch each so both rows show the
  // pick and their server order.
  var refetches = hits.map(function(hit) {
    hit.photo.flag = next;
    return refetchBucketFromZero(hit.section, hit.bucket === null);
  });
  // A photo can also sit in a bucket whose loaded window doesn't contain it
  // (the bucket has more than perRow photos and the picked photo was past the
  // window). The server's picked_first ordering now promotes the photo into
  // that bucket's loaded prefix, so the window would stay stale until the next
  // full reload, and the Save-as-Collection payload for that bucket would omit
  // it. Every entry lists all of the photo's buckets, confirmed or predicted
  // (bucket_species_list), so refetch each one not already refetched above.
  var hitBucketSpecies = new Set();
  /** @type {Set<string>} */
  var memberBuckets = new Set();
  hits.forEach(function(hit) {
    if (hit.bucket) hitBucketSpecies.add(hit.bucket.species);
    (hit.photo.bucket_species_list || []).forEach(function(name) { memberBuckets.add(name); });
  });
  var allBuckets = (state.currentData && state.currentData.buckets) || [];
  allBuckets.forEach(function(bucket) {
    if (hitBucketSpecies.has(bucket.species)) return;
    if (!memberBuckets.has(bucket.species)) return;
    refetches.push(refetchBucketFromZero(bucket, false));
  });
  // Render after every refetch settles so the Pick badge/outline and the
  // bucket ordering become visible together. Rendering before the refetch
  // exposes a transient stale order: tests and collection saves can observe
  // the picked class while the photo is still in its old position. Use
  // allSettled instead of all: a Promise.all().catch() renders on the first
  // rejection, and a sibling that then resolves and mutates target.photos
  // would leave that bucket visually stale without a second render.
  Promise.allSettled(refetches).then(function(results) {
    // Render when any refetch applied, and also when one failed: the pick
    // flag was already set on the loaded entries above, so the cards must
    // show it even if the server's new order could not be fetched.
    var shouldRender = results.some(function(r) {
      return r.status === 'rejected' || r.value;
    });
    if (shouldRender) render();
  });
}
