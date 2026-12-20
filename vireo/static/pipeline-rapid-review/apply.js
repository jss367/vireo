// Applying a burst: the flags-only /group/apply request, the species
// requests to /api/encounters/species, the cache save, and the next burst.
// ES module.

import {
  rapidApplyLabelParts, rapidComputeApplyDiff, rapidPlural, rapidSpeciesSetDiff, renderApplyState, speciesToApply,
} from './apply-diff.js';
import { zoneFor } from './decisions.js';
import { openSession, refreshRapidReviewFromServer, showEmptyQueue } from './loading.js';
import { rebuildFilteredSessions } from './queue-filters.js';
import { findNearestFilteredIndex } from './queue.js';
import { renderAll, renderBurstList } from './render.js';
import { buildSessions, photoSpeciesList } from './sessions.js';
import { safeFetch, showToast } from './shared.js';
import { rapidFrameHasKeyword, rapidOnSpeciesInput } from './species-keywords.js';
import {
  encounterConfirmedList, joinSpecies, locateBurstByPhotoIds, overrideSpeciesList,
  speciesKey,
} from './species-list.js';
import { rapid } from './state.js';

function updateSummaryFromPhotos() {
  var summary = /** @type {Required<RapidSummary>} */ (/** @type {RapidResults} */ (rapid.results).summary || {});
  summary.keep_count = 0;
  summary.review_count = 0;
  summary.reject_count = 0;
  (/** @type {RapidResults} */ (rapid.results).photos || []).forEach(function(p) {
    if (p.label === 'KEEP') summary.keep_count++;
    else if (p.label === 'REJECT') summary.reject_count++;
    else summary.review_count++;
  });
  /** @type {RapidResults} */ (rapid.results).summary = summary;
}

// The flags and species endpoints have already committed. save-cache checks
// the grouping signature. On a mismatch or a lost reply, read server truth.
async function verifyAppliedRapidResults() {
  try {
    await safeFetch('/api/pipeline/save-cache', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(/** @type {RapidResults} */ (rapid.results)),
    }, { toast: false });
    return true;
  } catch {
    showToast('Your decisions were applied. Refreshing the review to verify its current state.', 'warning');
    await refreshRapidReviewFromServer();
    return false;
  }
}

/** @param {boolean} openNext @param {boolean} [leaving] */
export async function applyCurrent(openNext, leaving = false) {
  if (!rapid.seeded || rapid.applying || rapid.sessionIndex < 0) return false;
  if (!rapidApplyLabelParts(rapidComputeApplyDiff()).length) {
    if (openNext && rapid.sessionIndex + 1 < rapid.sessions.length) await openSession(rapid.sessionIndex + 1);
    else if (openNext) showEmptyQueue(true);
    return true;
  }
  return applyBurstChanges(openNext, leaving || openNext);
}

/** @param {boolean} openNext @param {boolean} preserveDraft */
async function applyBurstChanges(openNext, preserveDraft) {
  rapid.applying = true;
  renderApplyState();
  var targetList = speciesToApply();
  var species = joinSpecies(targetList);
  var picks = Array.from(rapid.picks).filter(id => rapid.touched.has(id));
  var rejects = Array.from(rapid.rejects).filter(id => rapid.touched.has(id));
  var candidates = Array.from(rapid.touched).filter(id => zoneFor(id) === 'review');
  // Snapshot the burst before any requests can rebuild the queue.
  var sessionIndex = rapid.sessionIndex;
  var session = /** @type {RapidSession} */ (rapid.sessions[sessionIndex]);
  var items = rapid.items.slice();
  var candidateSet = new Set(candidates);
  var pickSet = new Set(picks);
  var rejectSet = new Set(rejects);
  // Capture the species THIS burst is ALREADY confirmed as, BEFORE any
  // optimistic local mutation below. Mirrors the burst-group modal's
  // initialConfirmedSpecies (pipeline_review.html openGroupReview): prefer a
  // confirmed burst override, else the encounter's confirmed species, else ''
  // (unconfirmed). The species POST is gated on an ACTUAL change against this
  // baseline — applying cull-only changes to a burst already tagged as X must
  // NOT re-post X, because /api/encounters/species records a keyword_add
  // edit-history entry per submitted frame even when tag_photo is an
  // INSERT-OR-IGNORE no-op, and undoing that no-op add would strip the
  // existing species keywords.
  var alreadyConfirmedList = /** @type {string[]} */ ([]);
  var snapEnc = (/** @type {RapidResults} */ (rapid.results).encounters || [])[session.encIdx];
  if (snapEnc) {
    var snapBursts = (snapEnc.bursts && snapEnc.bursts.length) ? snapEnc.bursts : null;
    var snapBurst = snapBursts ? snapBursts[session.burstIdx] : null;
    var snapOvr = snapBurst && (Array.isArray(snapBurst) ? undefined : snapBurst.species_override);
    if (snapOvr && Array.isArray(snapOvr.species_list)) {
      // Authoritative whatever the confirmed flag (see overrideIsExplicit):
      // a confirmed list, a mixed burst's edited baseline, or the empty
      // sentinel after its last species was removed.
      alreadyConfirmedList = overrideSpeciesList(snapOvr);
    } else if (snapOvr && snapOvr.confirmed === true && snapOvr.species) {
      alreadyConfirmedList = [snapOvr.species];
    } else {
      // The encounter's list regardless of species_confirmed: a mixed
      // encounter (one frame [A, B], another [A]) still records its
      // dominant prior species as the list, and that is exactly what the
      // server treats as the burst's current set (burst_species_list). An
      // empty baseline here would make a flag-only apply re-post A and
      // then overwrite every cached frame with [A], erasing B.
      alreadyConfirmedList = encounterConfirmedList(snapEnc);
    }
  }
  // Gate the species POST on ACTUAL species/tag work, mirroring
  // rapidComputeApplyDiff(): post when the confirmed species changes
  // (speciesChanged) OR when one or more current-burst frames are missing the
  // species keyword (tagNeeded). The latter covers a burst already confirmed as
  // X that still has untagged frames (e.g. legacy data that only tagged picks):
  // the Apply button advertises "Tag N", so the POST must run to write those
  // keywords — /api/pipeline/group/apply above is flags-only and never tags.
  // Skipping the POST when there is NO species change AND nothing left to tag
  // avoids the destructive no-op keyword_add (an undoable add that, when undone,
  // strips the existing species keywords). Per-photo keyword state is reliably
  // seeded client-side (rapid.initialSpeciesKeywords / keywordStateSpecies; see
  // openSession + the keyword-state refresh), so the tagNeeded signal is real,
  // not invented.
  //
  // The field edits the burst's species SET. Turn the set difference into
  // /api/encounters/species requests:
  //   * a dropped species paired with a new one → replace (previous_species
  //     names which entry to swap, so a two-species burst keeps its other
  //     subject);
  //   * the first species on an unconfirmed burst → plain confirm, so the
  //     server still replaces any dominant prior tag it finds in the cache;
  //   * any further new species → add (never untags, never detaches);
  //   * a dropped species with no replacement → remove;
  //   * a kept species some frames still lack → add (re-tag only).
  // Order matters for auto-detach, which only a replace can trigger and
  // which the server judges against the burst's list at that moment:
  // unpaired removes go first so the replace sees the shrunken set (turning
  // [A, B] into [C] must detach: remove B, then replace A→C leaves nothing
  // shared with the encounter), then replacements, then adds (which can
  // only widen overlap and never detach).
  var setDiff = rapidSpeciesSetDiff(targetList, alreadyConfirmedList);
  var speciesRequests = /** @type {RapidSpeciesRequest[]} */ ([]);
  var pairCount = Math.min(setDiff.added.length, setDiff.removed.length);
  for (var rmi = pairCount; rmi < setDiff.removed.length; rmi++) {
    speciesRequests.push({ species: /** @type {string} */ (setDiff.removed[rmi]), remove: true });
  }
  for (var pi = 0; pi < pairCount; pi++) {
    speciesRequests.push({ species: /** @type {string} */ (setDiff.added[pi]), previous_species: /** @type {string} */ (setDiff.removed[pi]) });
  }
  for (var ai = pairCount; ai < setDiff.added.length; ai++) {
    if (!alreadyConfirmedList.length && ai === 0) {
      speciesRequests.push({ species: /** @type {string} */ (setDiff.added[ai]) });
    } else {
      speciesRequests.push({ species: /** @type {string} */ (setDiff.added[ai]), add: true });
    }
  }
  setDiff.kept.forEach(function(name) {
    var tagNeeded = items.some(function(p) { return !rapidFrameHasKeyword(p.id, name, targetList); });
    if (!tagNeeded) return;
    // A lone kept species on a single-species burst is the legacy re-tag
    // path (plain confirm of the same species); with two species on the
    // burst a plain confirm would be read as replacing the primary.
    if (alreadyConfirmedList.length === 1 && targetList.length === 1) {
      speciesRequests.push({ species: name });
    } else {
      speciesRequests.push({ species: name, add: true });
    }
  });
  var speciesPostNeeded = speciesRequests.length > 0;

  try {
    var resp = await safeFetch('/api/pipeline/group/apply', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        picks: picks,
        rejects: rejects,
        candidates: candidates,
      }),
    });
    items.forEach(function(p) {
      if (!pickSet.has(p.id) && !rejectSet.has(p.id) && !candidateSet.has(p.id)) return;
      p.flag_confirmation_status = 'confirmed';
      p.flag = pickSet.has(p.id) ? 'flagged' : rejectSet.has(p.id) ? 'rejected' : 'none';
      p.label = p.flag === 'flagged' ? 'KEEP' : p.flag === 'rejected' ? 'REJECT' : 'REVIEW';
    });
    if (resp && resp.photos) {
      Object.keys(resp.photos).forEach(function(pidStr) {
        var pid = parseInt(pidStr, 10);
        var p = rapid.photoMap[pid];
        if (p) {
          p.flag = /** @type {RapidKeywordRow} */ (/** @type {Record<string,RapidKeywordRow>} */ (resp.photos)[pidStr]).flag;
          // /group/apply is flags-only, so has_species_keyword is always
          // false here in production; confirmed species comes from the
          // adopted /api/encounters/species response below. Kept only because
          // some rapid-review tests still mock the old response shape.
          if (species && /** @type {RapidKeywordRow} */ (/** @type {Record<string,RapidKeywordRow>} */ (resp.photos)[pidStr]).has_species_keyword) {
            // Merge, never overwrite: a mixed frame may carry a species the
            // burst as a whole does not, and a flag-only apply never touched
            // it. Only species this apply drops from the burst's set go.
            var mirrorKeys = /** @type {Record<string,boolean>} */ ({});
            targetList.forEach(function(name) { mirrorKeys[speciesKey(name)] = true; });
            setDiff.removed.forEach(function(name) { mirrorKeys[speciesKey(name)] = true; });
            var mirrorExtras = photoSpeciesList(p).filter(function(name) {
              return !mirrorKeys[speciesKey(name)];
            });
            var mirrored = targetList.concat(mirrorExtras);
            p.confirmed_species_list = mirrored.slice();
            p.confirmed_species = mirrored[0] || null;
          }
        }
      });
    }
    // /group/apply is flags-only; persist the species through the same
    // unified endpoint the grid uses so confirmation actually lands server-side
    // (tags all burst frames, handles species replacement + auto-detach).
    // The server OWNS confirmation: it sets species_confirmed on the
    // correct encounter and returns the authoritative structure via
    // spResp.encounters. We do not write enc.confirmed_species/species_confirmed
    // locally — after an auto-detach the encounter indices shift, so the cached
    // session.encIdx may point at a different (or out-of-bounds) encounter, and
    // a local write would corrupt it and then be persisted by save-cache below.
    if (speciesPostNeeded) {
      var burstPhotoIds = items.map(function(p) { return p.id; });
      var burstIndex = session.burstIdx;
      // The server normalizes spellings (Say’s Phoebe → Say's Phoebe) and
      // dedupes by keyword identity; each response carries the authoritative
      // list, and the last one is what the burst actually holds.
      var confirmedSpeciesList = null;
      // Each request is its own server transaction (keywords + cache), so a
      // failure part-way leaves the earlier changes applied. Rather than
      // pretend atomicity, stop at the first failure, keep the server's
      // truth for what did land, and say exactly which changes did not.
      var speciesFailure = null;
      var appliedRequests = /** @type {RapidSpeciesRequest[]} */ ([]);
      for (var ri = 0; ri < speciesRequests.length; ri++) {
      var spResp;
      try {
        spResp = await safeFetch('/api/encounters/species', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify(Object.assign({
            photo_ids: burstPhotoIds,
            burst_index: burstIndex,
          }, /** @type {RapidSpeciesRequest} */ (speciesRequests[ri]))),
        });
      } catch (err) {
        speciesFailure = { index: ri, error: err };
        break;
      }
      appliedRequests.push(/** @type {RapidSpeciesRequest} */ (speciesRequests[ri]));
      // Adopt the authoritative structure (the endpoint may auto-detach on a
      // species mismatch), so the save-cache below doesn't clobber its restructure.
      if (spResp && Array.isArray(spResp.species_list)) {
        confirmedSpeciesList = spResp.species_list.filter(Boolean);
      }
      if (spResp && spResp.encounters) {
        /** @type {RapidResults} */ (rapid.results).encounters = spResp.encounters;
        if (spResp.summary) /** @type {RapidResults} */ (rapid.results).summary = spResp.summary;
        // A detach moves the burst; the next request must follow it.
        var located = locateBurstByPhotoIds(spResp.encounters, burstPhotoIds);
        if (located) burstIndex = located.burstIdx;
        // Rebuild the sidebar sessions from the server's authoritative
        // encounters rather than trying to patch the old layout in place.
        // buildSessions() derives each session's encIdx/burstIdx, species
        // (via burstSpecies, which reads enc.confirmed_species /
        // burst.species_override) and hasBurstOverride straight from the
        // adopted payload, so this single rebuild covers BOTH cases the old
        // count heuristic tried to distinguish:
        //   - no detach: the server set confirmed_species on the encounter, so
        //     sibling bursts pick up the just-confirmed species (the Apply-Next
        //     pre-fill hint) for free.
        //   - auto-detach (count-changing OR count-equal merge into an adjacent
        //     same-species encounter): the shifted encIdx/burstIdx and divergent
        //     species are reflected exactly, so the sidebar and openClassic()
        //     navigate server truth instead of stale indices.
        rapid.allSessions = buildSessions(/** @type {RapidResults} */ (rapid.results));
      }
      }
      // Only now that the species calls have SUCCEEDED do we mirror the
      // confirmation onto the local photos. The endpoint tags EVERY frame in
      // `items` (picks and non-picks alike), so mark them all — marking only
      // picks would leave non-pick frames in the "Needs species" queue / without
      // a confirmed-species chip until a reload. Doing this before the call
      // (or in the label loop above) would leave the cache claiming confirmation
      // even when /api/encounters/species fails, hiding the burst from "Needs
      // species" locally until reload (the catch path doesn't roll it back).
      // Persist the server-normalized list (not the raw field text) so the
      // cache never claims a spelling or a duplicate the database lacks.
      // Merge rather than overwrite: a frame may carry a species the burst as
      // a whole does not (a mixed burst), and the server never touched it —
      // only species this apply removed or replaced away are dropped.
      var touchedKeys = /** @type {Record<string,boolean>} */ ({});
      appliedRequests.forEach(function(req) {
        if (req.remove) touchedKeys[speciesKey(req.species)] = true;
        if (req.previous_species) touchedKeys[speciesKey(req.previous_species)] = true;
      });
      if (appliedRequests.length) {
        var serverList = confirmedSpeciesList || (speciesFailure ? null : targetList);
        items.forEach(function(p) {
          if (!serverList) return;
          var serverKeys = /** @type {Record<string,boolean>} */ ({});
          serverList.forEach(function(name) { serverKeys[speciesKey(name)] = true; });
          var extras = photoSpeciesList(p).filter(function(name) {
            var key = speciesKey(name);
            return !serverKeys[key] && !touchedKeys[key];
          });
          var merged = serverList.concat(extras);
          p.confirmed_species_list = merged.slice();
          p.confirmed_species = merged[0] || null;
        });
      }
      if (speciesFailure) {
        var failedReq = /** @type {RapidSpeciesRequest} */ (speciesRequests[speciesFailure.index]);
        var failedWhat = failedReq.remove
          ? 'removing "' + failedReq.species + '"'
          : failedReq.previous_species
            ? 'replacing "' + failedReq.previous_species + '" with "' + failedReq.species + '"'
            : 'adding "' + failedReq.species + '"';
        var remaining = speciesRequests.length - speciesFailure.index;
        var applied = appliedRequests.length;
        var msg = 'Species change failed while ' + failedWhat + '. '
          + (applied ? applied + ' earlier ' + rapidPlural(applied, 'change') + ' stayed applied; ' : '')
          + remaining + ' ' + rapidPlural(remaining, 'change') + ' not applied. '
          + (preserveDraft ? 'Review your species edit and retry.' : 'The field now shows what the server holds.');
        showToast(msg, 'error');
      }
    }
    updateSummaryFromPhotos();
    if (!await verifyAppliedRapidResults()) return false;
    rapid.applying = false;
    return finishApply(session, sessionIndex, openNext, !!speciesFailure, preserveDraft ? species : null);
  } catch (e) {
    rapid.applying = false;
    renderApplyState();
    return false;
  }
}

/**
 * @param {RapidSession} session @param {number} sessionIndex
 * @param {boolean} openNext @param {boolean} failed
 * @param {string | null} draft Species text to restore after a failed edit.
 */
async function finishApply(session, sessionIndex, openNext, failed, draft) {
  const active = rapid.sessions[rapid.sessionIndex];
  const later = rapid.sessions.slice(sessionIndex + 1);
  rebuildFilteredSessions();
  const moved = !!active && rapid.sessionIndex !== sessionIndex;
  const keep = moved ? active : session;
  const ids = new Set(keep.ids);
  const index = rapid.sessions.findIndex(row => row.ids.some(id => ids.has(id)));
  if (failed) {
    // Earlier transactions may have succeeded. Re-read the affected burst
    // before allowing another save, even if its queue membership changed.
    if (index < 0) {
      rapid.queue.filter = 'all';
      rapid.queue.multiOnly = false;
      rebuildFilteredSessions();
    }
    const retry = rapid.sessions.findIndex(row => row.ids.some(id => ids.has(id)));
    if (retry < 0) {
      showEmptyQueue();
      return false;
    }
    const opened = openSession(retry);
    // Keep the photographer's species edit when they were trying to leave.
    if (draft !== null && !moved) {
      /** @type {HTMLInputElement} */ (document.getElementById('speciesInput')).value = draft;
      rapidOnSpeciesInput();
    }
    await opened;
    return false;
  }
  if (moved && index >= 0) {
    rapid.sessionIndex = index;
    renderBurstList();
    renderAll();
  } else if (openNext) {
    // Follow the next surviving member of the original queue across
    // detachments, using photo identity instead of encounter indexes.
    const byPhoto = new Map();
    rapid.sessions.forEach((row, i) => row.ids.forEach(id => byPhoto.set(id, i)));
    for (const row of later) {
      const target = row.ids.map(id => byPhoto.get(id)).find(i => i != null && i !== index);
      if (target != null) {
        await openSession(target);
        return true;
      }
    }
    showEmptyQueue(true);
  } else {
    const target = index >= 0 ? index : findNearestFilteredIndex(session.rawIndex);
    if (target >= 0) await openSession(target);
    else showEmptyQueue();
  }
  return true;
}

/** @param {number[]} ids */
export function openClassic(ids) {
  const session = locateBurstByPhotoIds(rapid.results?.encounters || [], ids);
  window.location.href = session
    ? '/pipeline/review?enc=' + session.encIdx + '&burst=' + session.burstIdx
    : '/pipeline/review';
}
