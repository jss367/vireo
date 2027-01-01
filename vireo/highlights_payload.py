"""Highlights and Life List payload builders.

Pure functions (a ``Database`` in, JSON-ready dicts out) behind the
Highlights page, the Life List page and the site export/publish, which
renders both payloads. The highlight-bucket helpers (scoring, curation
ordering, search and curation-state filters) are shared by both builders
and by the ``web.highlights`` routes; ``photo_highlight_entries`` backs the
photo-detail highlight badges in ``web.photos``.
"""

import math
import re
from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from datetime import datetime
from operator import itemgetter

import nearby_species
from db import text_search_match
from photo_payload import attach_edit_recipes, attach_location_names
from repositories.species_navigation import required_species_groups, shared_group
from scoring import detail_measurement, eye_measurement_reliable, subject_focus_claimable
from species_memberships import (
    HighlightMembership,
    candidate_subjects,
    photo_species_memberships,
    primary_subject,
    set_aside_reason,
    species_match_key,
    subject_is_background_like,
    subject_is_chosen,
    subject_is_whole_frame,
    undecided_pair,
)
from species_preference import Preferences, choice_note
from species_presence import IN_FRAME, OUTSIDE_CROP, SUBJECT, Presence, species_presence


class _Ranks:
    """One metric's values across a bucket, for ranking each photo in it.

    Sorted once, so ranking every photo of a bucket costs ``n log n``; a
    species bucket at library scope can hold thousands of photos.
    """

    def __init__(self, values):
        self._sorted = sorted(v for v in values if v is not None)

    def __len__(self):
        return len(self._sorted)

    def rank01(self, value):
        """The share of the bucket's values below ``value`` (ties count
        half): 0.0 for a missing value, 0.5 when the bucket has one."""
        valid = self._sorted
        if value is None:
            return 0.0
        if len(valid) <= 1:
            return 0.5 if valid else 0.0
        below = bisect_left(valid, value)
        equal = bisect_right(valid, value) - below
        return (below + 0.5 * equal) / len(valid)

    def quantile(self, q):
        """The value ``q`` of the way up the bucket's sorted values, None
        when the bucket has none."""
        valid = self._sorted
        if not valid:
            return None
        return valid[min(len(valid) - 1, int(q * len(valid)))]


# A species bucket holds photos from several encounters, and the eye window
# and the proxy-scale gradients it is ranked on do not compare across them: a
# frame shot through fog or a fogged lens can hold the sharpest eye window of
# the bucket while its subject shows a fraction of the detail the clear frames
# do. ``subject_detail`` is measured with the subject at one fixed scale, so
# it does compare (docs/comparable-quality.md). The bucket's reference is the
# detail its sharpest photos reach (this quantile, so one outlier does not set
# it), and a photo holding less than ``LOW_DETAIL_SHARE`` of it has its focus
# term limited to that share and says so in its reasons.
DETAIL_REFERENCE_QUANTILE = 0.90
LOW_DETAIL_SHARE = 0.25
LOW_DETAIL_REASON = "low subject detail"


def _highlight_exposure_score(photo):
    clip_high = photo.get("subject_clip_high") or 0.0
    clip_low = photo.get("subject_clip_low") or 0.0
    y_median = photo.get("subject_y_median")
    if y_median is None:
        return 0.5
    clip_penalty = math.exp(-6.0 * clip_high - 3.0 * clip_low)
    lum_penalty = math.exp(-abs((y_median / 255.0) - 0.45) / 0.30)
    return max(0.0, min(1.0, clip_penalty * lum_penalty))


def _highlight_area_score(subject_size):
    if subject_size is None or subject_size <= 0:
        return 0.0
    return min(1.0, math.sqrt(subject_size) * 2.0)


def _species_is_subject(photo):
    """False for an entry in the bucket of a species the photo is not a
    picture of (``species_presence``): another bird is its subject, or the
    crop leaves this species out. Unidentified photos default to subject."""
    return photo.get("species_presence", SUBJECT) == SUBJECT


#: The reason an entry carries when its quality score was measured on a
#: region that looks like scenery (``_scored_region_is_background``).
BACKGROUND_REGION_REASON = "scored on a background-like region"


def _scored_region_is_background(row, species, canonicalize_species=None):
    """True when the region the photo's measurements come from looks like
    scenery and the classifier did not name ``species`` in it.

    The mask, and so every quality measurement, is made on the photo's
    primary subject. When the classifier scored that region like background
    (``subject_is_background_like``) and named another species there, the
    photo's score describes a leaf or a branch, not the animal the user
    tagged: the detector missed the animal and boxed something else. A
    region the user chose as the subject is theirs, and a region whose
    prediction is ``species`` is supported by the classifier; neither
    counts. A photo with no localized, classified region has no such score.
    """
    localized = [
        s for s in candidate_subjects(row) if not subject_is_whole_frame(s)
    ]
    main = primary_subject(localized)
    if (main is None or subject_is_chosen(main)
            or not subject_is_background_like(main)):
        return False
    name = main["species"]
    if canonicalize_species is not None:
        name = canonicalize_species(name) or name
    return species_match_key(name) != species_match_key(species)


#: The reason an entry carries when its photo's measurements describe
#: another bird: the species is not the photo's subject, or it is one of two
#: subjects and Process measured the other (``Presence.measured``).
OTHER_BIRD_REASON = "scored on another bird"
#: The reason an entry carries when its subject mask covers no pixels
#: (``empty_subject_mask`` on the candidate row).
EMPTY_MASK_REASON = "no subject found by segmentation"


def _no_subject_measured(photo):
    """True when the photo's stored measurements describe no subject of this
    entry: the scored region looks like scenery, or segmentation found no
    subject and the mask they were read through has no pixels."""
    return bool(
        photo.get("scored_region_is_background") or photo.get("empty_subject_mask")
    )


def _has_measurements(photo):
    """Whether Process measured the photo's subject. The quality score is
    written by a later step than the focus and exposure measurements, so a
    photo can have the measurements the ranking uses and no score yet."""
    return any(photo.get(key) is not None for key in ("quality_score", "subject_tenengrad"))


def _animal_located(row):
    """Whether the detector boxed an animal in the photo (the row's
    ``animal_located``). A box no classifier has read counts. Boxes the
    classifier found background-like do not."""
    if not row.get("animal_located"):
        return False
    read = [s for s in candidate_subjects(row) if not subject_is_whole_frame(s)]
    return not read or any(subject_is_chosen(s) or not subject_is_background_like(s) for s in read)


def _measures_subject(photo):
    """Whether the photo was measured on this entry's species. False for a
    photo with no measurements, for one measured on a background-like
    region, for one whose subject mask is empty and for one measured on
    another of its subjects. Those follow the measured photos, the ones with
    a located animal first, then by capture time."""
    return (
        _has_measurements(photo)
        and not _no_subject_measured(photo)
        and not photo.get("scored_on_other_subject")
    )


def _ranked_subject(photo):
    """Only compare measurements of this entry's species on a real subject."""
    return (
        _species_is_subject(photo)
        and not _no_subject_measured(photo)
        and not photo.get("scored_on_other_subject")
    )


def _pick_counts(photo):
    """Whether the photo's pick flag is a pick of this entry's species. The
    flag belongs to the photo, so it speaks for the bird the photo is of and
    not for every species in the frame."""
    return photo.get("flag") == "flagged" and _species_is_subject(photo)


def _highlight_score_bucket(photos, picked_first=False, *, include_score_parts=True):
    """Attach highlight scores and compact reason labels to one species bucket.

    Species views put Picks of this subject first. A caller comparing
    quality alone can request the baseline without that preference.
    """
    ranked = [p for p in photos if _ranked_subject(p)]
    subject_values = _Ranks(p.get("subject_tenengrad") for p in ranked)
    # Only eyes measured on a subject large enough for the eye window
    # (``focus_evidence``) are ranked as eyes; the others rank on the subject.
    eye_values = _Ranks(p.get("eye_tenengrad") for p in ranked if p.get("eye_reliable"))
    bg_values = _Ranks(p.get("bg_tenengrad") for p in ranked)
    bg_sep_values = [p.get("bg_separation") for p in ranked if p.get("bg_separation") is not None]
    noise_values = _Ranks(p.get("noise_estimate") for p in ranked)
    max_bg_sep = max(bg_sep_values) if bg_sep_values else None
    detail_values = _Ranks(detail_measurement(p) for p in ranked)
    detail_reference = detail_values.quantile(DETAIL_REFERENCE_QUANTILE)

    for p in photos:
        detail_rank = _detail_rank(p, detail_values)
        focus, focus_label = _highlight_focus(
            p, eye_values, subject_values, detail_rank, detail_reference,
        )

        exposure = _highlight_exposure_score(p)
        crop = p.get("crop_complete")
        crop_score = crop if crop is not None else 0.5
        if max_bg_sep and p.get("bg_separation") is not None:
            bg_sep = 1.0 - min(1.0, p.get("bg_separation") / max_bg_sep)
        else:
            bg_sep = 0.5
        composition = 0.55 * crop_score + 0.45 * bg_sep
        area = _highlight_area_score(p.get("subject_size"))
        if p.get("noise_estimate") is not None and noise_values:
            noise = 1.0 - noise_values.rank01(p.get("noise_estimate"))
        elif p.get("bg_tenengrad") is not None and bg_values:
            noise = 1.0 - bg_values.rank01(p.get("bg_tenengrad"))
        else:
            noise = 0.5

        rich_available = _ranked_subject(p) and (
            detail_rank is not None
            or any(p.get(k) is not None for k in (
                "subject_tenengrad", "eye_tenengrad", "crop_complete",
                "subject_clip_high", "subject_y_median", "noise_estimate",
            ))
        )
        if rich_available:
            score = (
                0.42 * focus
                + 0.18 * exposure
                + 0.16 * composition
                + 0.10 * area
                + 0.08 * noise
            )
            quality = p.get("quality_score")
            # A missing score is unknown, so the other parts carry its weight.
            score = score / 0.94 if quality is None else score + 0.06 * quality
        else:
            score = (p.get("quality_score") or 0.0) if _measures_subject(p) else 0.0

        rating = p.get("rating") or 0
        if rating >= 4:
            score += 0.04 + 0.02 * (rating - 4)
        elif rating == 3:
            score += 0.015
        # Baseline BEFORE the pick bonus, so the client can recompute
        # highlight_score on a lightbox pick/unpick via clamp(base + bonus)
        # instead of subtracting the bonus from the already-clamped value —
        # which loses precision when the raw score exceeded 1.0 pre-clamp
        # (e.g. base 0.97 → cached 1.0 → subtract 0.08 → 0.92, but the
        # correct unpicked value is 0.97).
        base_score_pre_pick = score
        if _pick_counts(p):
            score += 0.08

        reasons = _highlight_reasons(
            p, rating, focus, focus_label, rich_available, exposure, crop, area,
        )

        p["highlight_score"] = round(max(0.0, min(1.0, score)), 4)
        p["highlight_base_score"] = round(
            max(0.0, min(1.0, base_score_pre_pick)), 4
        )
        if include_score_parts:
            p["score_parts"] = {
                "focus": round(focus, 3),
                "exposure": round(exposure, 3),
                "composition": round(composition, 3),
                "subject": round(area, 3),
                "noise": round(noise, 3),
            }
        p["reasons"] = reasons[:3]

    _sort_highlight_bucket(photos, picked_first)


def _detail_share(p, detail_reference):
    """The photo's subject detail as a share of ``detail_reference`` when
    that is under ``LOW_DETAIL_SHARE``, else None. None too when either was
    never measured: an unmeasured photo is not called low on detail."""
    detail = detail_measurement(p)
    if detail is None or not detail_reference:
        return None
    share = detail / detail_reference
    return share if share < LOW_DETAIL_SHARE else None


def _detail_rank(p, detail_values):
    """A subject needs a peer for a rank. A measured zero earns no focus,
    even if all peers also measured zero."""
    if len(detail_values) < 2 or not _ranked_subject(p):
        return None
    detail = detail_measurement(p)
    if detail is None or detail == 0:
        return detail
    return detail_values.rank01(detail)


def _subject_focus(p, subject_values, detail_rank):
    """Frame-scale gradients favor small subjects, but still compare a
    subject with its own background at the same scale."""
    subject_t = p.get("subject_tenengrad")
    if detail_rank is not None:
        if detail_rank == 0:
            return 0.0, "subject detail"
        rank = detail_rank
        label = "subject detail"
    elif subject_t is not None:
        rank = subject_values.rank01(subject_t)
        label = "focus"
    else:
        return p.get("quality_score") or 0.0, "focus"

    bg_t = p.get("bg_tenengrad")
    if subject_t is None or bg_t is None:
        return rank, label
    ratio = math.log((subject_t + 1e-8) / (bg_t + 1e-8))
    bg_term = 1.0 / (1.0 + math.exp(-ratio))
    return 0.70 * rank + 0.30 * bg_term, label


def _highlight_focus(p, eye_values, subject_values, detail_rank, detail_reference):
    """Rank a reliable eye or fall back to the subject, then apply the
    low-detail limit to either score."""
    if p.get("eye_reliable") and p.get("eye_tenengrad") is not None and eye_values:
        focus = eye_values.rank01(p.get("eye_tenengrad"))
        focus_label = "eye focus"
    else:
        focus, focus_label = _subject_focus(p, subject_values, detail_rank)

    share = _detail_share(p, detail_reference)
    if share is not None:
        return min(focus, share), LOW_DETAIL_REASON
    return focus, focus_label


def focus_evidence(row):
    """What a candidate row's focus measurements can support, for its entry.

    ``eye_reliable``: the stored eye sharpness was measured on a located eye
    of a subject large enough for the eye window, so the photo may be ranked
    on it and called "strong eye focus". ``focus_claimable``: the subject is
    not known to be too small for "strong focus" to mean anything. Both
    come from ``scoring``, which states the sizes.
    """
    return {
        "eye_reliable": eye_measurement_reliable(row),
        "focus_claimable": subject_focus_claimable(row),
    }


def _highlight_reasons(p, rating, focus, focus_label, rich_available,
                       exposure, crop, area):
    """The compact reason labels shown for one scored photo."""
    if not _species_is_subject(p) or p.get("scored_on_other_subject"):
        # The measurements below describe the bird Process measured, which
        # is a different bird from this entry's species.
        return [OTHER_BIRD_REASON]
    if p.get("scored_region_is_background"):
        return [BACKGROUND_REGION_REASON]
    if p.get("empty_subject_mask"):
        return [EMPTY_MASK_REASON]
    reasons = []
    if p.get("flag") == "flagged":
        reasons.append("picked")
    if p.get("score_region_unverified"):
        reasons.append("no matching species prediction in the measured region")
    if rating:
        reasons.append(f"{rating} star")
    if focus_label == LOW_DETAIL_REASON:
        reasons.append(LOW_DETAIL_REASON)
    elif focus >= 0.72:
        # A subject too small to judge gets no focus claim; an entry built
        # without ``focus_evidence`` has no known size and keeps the label.
        if p.get("focus_claimable", True):
            reasons.append(f"strong {focus_label}")
    elif focus < 0.35 and rich_available:
        reasons.append(LOW_DETAIL_REASON if focus_label == "subject detail" else "soft subject")
    if exposure >= 0.70:
        reasons.append("good exposure")
    elif p.get("subject_clip_high") is not None and p.get("subject_clip_high") > 0.30:
        reasons.append("highlight clipping")
    if crop is not None:
        if crop >= 0.90:
            reasons.append("clean crop")
        elif crop < 0.60:
            reasons.append("clipped subject")
    if area >= 0.50:
        reasons.append("large subject")
    if not reasons:
        measured = rich_available or p.get("quality_score") is not None
        reasons.append("legacy quality" if measured else "not analyzed")
    return reasons


def species_rank_key(p):
    """Sort key of a scored photo within its species, best first."""
    # Highlights page ordering: four contiguous regions —
    #   1. picks (flagged): analyzed first (by score desc), then
    #      unanalyzed picks, ordered like region 3;
    #   2. analyzed non-picks: unsupported measurements last, then by score;
    #   3. unanalyzed non-picks: those with a located animal first,
    #      then capture order (earliest first). A
    #      photo scored on a background-like region, or one whose
    #      subject mask is empty, is unanalyzed here
    #      (``_measures_subject``): its score describes no subject. The
    #      photos scored on another of their subjects follow as their
    #      own run, so the page can say why they have no score;
    #   4. photos this species is not the subject of
    #      (``species_presence``): the ones with it in frame first, the
    #      bird that fills most of the frame leading, then the ones
    #      whose crop leaves it out; capture order within a tie. A pick
    #      or a score there describes another bird, so neither orders
    #      this region.
    # The analyzed-before-unanalyzed tier separates the groups so the
    # score term only reorders analyzed rows and the timestamp term only
    # reorders unanalyzed rows — they never compete. Timestamps are ISO
    # text, so lexicographic order is chronological; missing timestamps
    # sort to the end of their group. This is an ascending sort (no
    # reverse), negating the score to rank analyzed rows high-first.
    analyzed = _measures_subject(p)
    ts = p.get("timestamp")
    if not _species_is_subject(p):
        return (
            1,
            0 if p.get("species_presence") == IN_FRAME else 1,
            0,
            -(p.get("species_frame_share") or 0.0),
            (ts is None, ts),
            p.get("id", 0),
        )
    return (
        0,
        0 if p.get("flag") == "flagged" else 1,
        0 if analyzed else 2 if p.get("scored_on_other_subject") else 1,
        bool(analyzed and not _pick_counts(p) and p.get("score_region_unverified")),
        -(p.get("highlight_score") or 0) if analyzed else 0.0,
        0 if analyzed or p.get("animal_located") else 1,
        (ts is None, ts),
        p.get("id", 0),
    )


def _sort_highlight_bucket(photos, picked_first):
    """Order a scored bucket for the Highlights page or the ranked baseline."""
    if picked_first:
        photos.sort(key=species_rank_key)
    else:
        photos.sort(
            key=lambda p: (
                p.get("highlight_score") or 0,
                p.get("predicted_confidence") or 0,
                p.get("quality_score") or 0,
                p.get("rating") or 0,
                -p.get("id", 0),
            ),
            reverse=True,
        )


def _sort_highlights_first(photos, representative_order):
    """Put the highlights first, in their order, keeping the rest as ranked."""
    ranked_position = {photo["id"]: idx for idx, photo in enumerate(photos)}
    photos.sort(key=lambda photo: (
        0 if photo["id"] in representative_order else 1,
        representative_order.get(photo["id"], 0),
        ranked_position.get(photo["id"], 0),
    ))


# Two photos of a row are in one burst when they are in the same folder and
# no more than this many seconds apart, the gap Best Batch chains frames by.
BURST_GAP_SECONDS = 8.0
_EPOCH = datetime(1970, 1, 1)


def _capture_seconds(timestamp):
    """A capture time as seconds on the camera's clock, or None when it does
    not parse. A stored offset is dropped: frames of one burst share it."""
    try:
        taken = datetime.fromisoformat(str(timestamp))
    except (TypeError, ValueError):
        return None
    return (taken.replace(tzinfo=None) - _EPOCH).total_seconds()


def _row_bursts(photos):
    """``{photo id: burst number}`` for the photos that share a burst.

    A burst is a run of ``photos`` in one folder, each taken within
    ``BURST_GAP_SECONDS`` of the next. Only the given photos chain, so a
    row's bursts depend on nothing outside the row. A photo with no usable
    capture time or folder is in no burst.
    """
    by_folder = {}
    for photo in photos:
        taken = _capture_seconds(photo.get("timestamp"))
        if taken is not None and photo.get("folder_id") is not None:
            by_folder.setdefault(photo["folder_id"], []).append((taken, photo["id"]))
    bursts = {}
    for frames in by_folder.values():
        frames.sort()
        start = 0
        for end in range(1, len(frames) + 1):
            if end < len(frames) and frames[end][0] - frames[end - 1][0] <= BURST_GAP_SECONDS:
                continue
            if end - start > 1:
                number = len(bursts)
                bursts.update((photo_id, number) for _taken, photo_id in frames[start:end])
            start = end
    return bursts


def _lead_each_burst(photos):
    """Show each burst of a row once before any burst's other photos.

    Frames of one burst are near copies, so a row in plain score order can
    open with a dozen of the same moment. Walking the row's order, the first
    photo of each burst keeps its place and carries ``burst_more``, the
    number of that burst's photos moved down. A highlight or a pick keeps
    its place too: the user put it there. The moved photos (``burst_mate``)
    follow the kept ones burst by burst, in the order their bursts lead,
    ahead of the trailing photos the species is not the subject of. Those
    are in no burst here: their order already describes another bird.
    Returns how many photos moved.
    """
    for photo in photos:
        photo["burst_mate"] = False
        photo["burst_more"] = 0
    bursts = _row_bursts([p for p in photos if _species_is_subject(p)])
    if not bursts:
        return 0
    moved = {}
    leads = {}
    kept = []
    for photo in photos:
        burst = bursts.get(photo["id"])
        if burst is not None:
            if burst not in leads:
                leads[burst] = photo
            elif not (photo.get("is_highlighted") or _pick_counts(photo)):
                photo["burst_mate"] = True
                moved.setdefault(burst, []).append(photo)
                continue
        kept.append(photo)
    if not moved:
        return 0
    for burst, mates in moved.items():
        leads[burst]["burst_more"] = len(mates)
    tail = len(kept)
    while tail and not _species_is_subject(kept[tail - 1]):
        tail -= 1
    photos[:] = [
        *kept[:tail],
        *(photo for burst in leads if burst in moved for photo in moved[burst]),
        *kept[tail:],
    ]
    return sum(len(mates) for mates in moved.values())


def bucket_best_score(photos):
    """Return the highest highlight_score in a bucket, or None if empty.

    Ranks buckets on the Highlights page. Reads the max across all
    photos so a pick-first (or user-preferred) reorder at photos[0] can't
    demote a species by anchoring the bucket score to a lower-scored photo.
    Only photos the species is the subject of count: another photo's score
    measures a different bird.
    """
    scores = [
        p.get("highlight_score") for p in photos
        if p.get("highlight_score") is not None and _species_is_subject(p)
    ]
    return max(scores) if scores else None


def _bucket_unanalyzed_count(photos):
    """Length of the trailing "Not yet analyzed" tail of a bucket.

    Counts only the contiguous run of unscored non-pick photos at the END of
    ``photos``. This is what the divider labels, so callers can trust that a
    non-zero value marks a real tail below the divider.

    Only the trailing run is counted (not every unscored non-pick in the
    bucket) so that curated ordering — where
    :func:`apply_highlight_preferences`
    can promote an unscored, non-flagged photo to the front as a species
    highlight — doesn't inflate the count with photos that
    now live above the divider. Unscored picks are excluded because they
    stay grouped with the other picks at the front regardless. The photos
    the species is not the subject of, and before them the ones scored on
    another of their subjects, trail the bucket under their own dividers, so
    the run is counted above them: running Process again gives neither a
    score.
    """
    if not photos:
        return 0
    tail = 0
    for p in reversed(photos):
        if not _species_is_subject(p) or (
            p.get("scored_on_other_subject") and p.get("flag") != "flagged"
        ):
            if tail:
                break
            continue
        if not _measures_subject(p) and p.get("flag") != "flagged":
            tail += 1
        else:
            break
    return tail


def _include_on_site(feedback, entry):
    if feedback is None:
        return True
    from representative_feedback import apply

    return apply(feedback, entry)


def _mark_automatic_highlights(decision, notes, species):
    """A displayed explanation can predate a manual confirmation or reorder."""
    if not decision or decision["kind"] != "highlight":
        return
    for pid in decision["contender_ids"]:
        latest = next((n for n in reversed(notes.get(pid, ())) if n["species"] == species), None)
        source = ((latest or {}).get("source") or "").strip()
        # Older reviewers used display names such as "Claude Opus 5.6 (claude-opus-5-6)".
        source = re.sub(r"^Claude [\w. ]+ \((claude-[\w.-]+)\)$", r"\1", source, flags=re.I)
        if not re.fullmatch(r"(?:claude|codex|(?:codex )?gpt|chatgpt|gemini)(?:-[\w.]+)*", source, re.I):
            return
    decision["agent_selected"] = True


def best_decision(top, ranking, note, fallback_kind=None):
    """Why ``top`` is the photo shown first for its species in this set.

    ``highlight``: it is the one highlight here that no other highlight
    beats. ``tie``: several highlights here have never been compared
    (``tied_photo_ids``) and the newest one is shown meanwhile. Otherwise
    nothing is highlighted here, and ``fallback_kind`` (or, when None, the
    Highlights page's own order) names what put it first: ``pick`` (a flagged
    pick, by Vireo's score among picks), ``score`` (Vireo's score) or
    ``unanalyzed`` (no measurements of its subject, so a located animal and
    then capture order decide:
    not analyzed yet, scored on a background-like region, segmentation
    found no subject, or scored on another of the photo's subjects). When no
    photo has the species as its subject, ``in_frame`` or ``outside_crop``
    names its presence instead of borrowing another species' pick or score.
    ``location_pick`` is present when the photo is under this species because
    a nearby-species list chose it over a higher-scored guess; it is the
    sentence the card shows.

    ``note`` is the choice that explains the photo's place
    (``species_preference.choice_note``), None when none was recorded.
    """
    if not top:
        return None
    decision = {
        "photo_id": top["id"],
        "contender_ids": list(ranking.order),
        "tied_photo_ids": [],
        "source": None,
        "reason": None,
        "chosen_at": None,
    }
    if ranking.order and ranking.order[0] == top["id"]:
        decision["kind"] = "tie" if ranking.tied else "highlight"
        if ranking.tied:
            decision["tied_photo_ids"] = list(ranking.leaders)
        for key in ("source", "reason", "chosen_at"):
            decision[key] = (note or {}).get(key)
    elif fallback_kind is not None:
        decision["kind"] = fallback_kind
    elif not _species_is_subject(top):
        decision["kind"] = top["species_presence"]
    elif top.get("flag") == "flagged":
        decision["kind"] = "pick"
    elif not _measures_subject(top):
        decision["kind"] = "unanalyzed"
    else:
        decision["kind"] = "score"
    if top.get("location_pick"):
        # The species this photo is shown under was chosen by location.
        decision["location_pick"] = top["location_pick"]
    return decision


def _link_reason_photos(decision, photos):
    """Resolve references against the full filtered row, before pagination.

    Older notes used bare catalog numbers, sometimes without recording a
    pairwise comparison. Only infer long, standalone IDs in this species,
    leaving years, filenames, exposure settings and unknown numbers alone.
    Explicit references can name even the first photo in a new catalog.
    """
    if not decision or decision["kind"] != "highlight" or not decision["reason"]:
        return
    reason = decision["reason"]
    matches = list(re.finditer(
        r"\[photo:([1-9][0-9]*)\]|(?<![\w./-])(?<!ISO )([1-9][0-9]{4,})(?!\w|\.\w|[/%-])",
        reason, re.IGNORECASE,
    ))
    if not matches:
        return
    ids = {int(m[1] or m[2]) for m in matches}
    # A reference to a photo in an unreachable folder says so: the page opens
    # the photo from this reference alone when it is beyond the loaded page.
    references = {
        p["id"]: {"id": p["id"], "filename": p["filename"], **({"offline": True} if p.get("offline") else {})}
        for p in photos if p["id"] in ids and p.get("filename")
    }
    parts = []
    start = 0
    for match in matches:
        photo = references.get(int(match[1] or match[2]))
        if photo is None and not match[1]:
            continue
        if match.start() > start:
            parts.append(reason[start:match.start()])
        parts.append(photo or "another photo")
        start = match.end()
    if parts:
        if start < len(reason):
            parts.append(reason[start:])
        decision["reason_parts"] = parts


def _place_highlights(photos, ranking):
    """User choices lead the subject-aware order, including unscored choices."""
    position = {photo_id: idx for idx, photo_id in enumerate(ranking.order)}
    for photo in photos:
        place = position.get(photo.get("id"))
        photo["is_highlighted"] = place is not None
        photo["highlight_rank"] = None if place is None else place + 1
        photo["is_species_representative"] = place is not None
    # Highlights lead the bucket; the picked-first and score order of
    # _highlight_score_bucket stays for everything after them.
    if position:
        _sort_highlights_first(photos, position)


def apply_highlight_preferences(db, buckets, *, only_these=False, lead_bursts=True, include_offline=False):
    """Mark each bucket's highlights, number them and put them first.

    A species' highlights are ranked within the bucket's own photos, so a
    folder or filtered view leads with the best highlight it can show and
    numbers the rest from there (``highlight_rank``, 1 first). The
    species-level state (``preferred_photo_id``, ``has_highlight_selection``)
    covers every highlight the library can see, so it stays true when the
    highlight is outside the current folder or search result.

    The order this leaves is the row's: highlights, picks, then one photo of
    each burst before the bursts' other photos (``_lead_each_burst``), whose
    count is the bucket's ``burst_mate_count``. ``lead_bursts=False`` keeps
    plain score order after the picks, for a caller that lists a species'
    photos best first whatever burst they are in.

    ``only_these`` reads the highlights of these buckets' species alone, for
    a caller that ranks a few species of a large catalog. The result is the
    same either way.

    ``include_offline`` counts the highlights in folders that are not
    reachable, for buckets that list those photos.
    """
    names = [bucket["species"] for bucket in buckets] if only_these else None
    highlights = db.species_curation.get_highlights(
        eligible_only=True, names=names, include_offline_folders=include_offline,
    )
    any_chosen = any(highlights.get(bucket["species"]) for bucket in buckets)
    comparisons = db.species_choices.comparisons_by_species() if any_chosen else {}
    notes = db.species_choices.notes() if any_chosen else {}
    # A highlight visible only in another workspace is still chosen for the
    # species, so comparisons chained through it settle a pair shown here.
    globally_chosen = (
        db.species_curation.get_globally_eligible_representatives(
            names=names, include_offline_folders=include_offline,
        )
        if any_chosen else {}
    )
    for bucket in buckets:
        species = bucket["species"]
        choices = Preferences(comparisons.get(species, ()))
        chosen_ids = highlights.get(species) or []
        through = {*chosen_ids, *(globally_chosen.get(species) or ())}
        photos = bucket.get("photos") or []
        visible_ids = {photo.get("id") for photo in photos}
        ranking = choices.rank(
            [pid for pid in chosen_ids if pid in visible_ids], through,
        )
        _place_highlights(photos, ranking)
        workspace_order = choices.rank(chosen_ids, through).order
        top = photos[0] if photos else {}
        bucket["preferred_photo_id"] = workspace_order[0] if workspace_order else None
        bucket["has_highlight_selection"] = bool(chosen_ids)
        bucket["has_species_representative"] = bool(chosen_ids)
        bucket["has_preferred_photo"] = bool(ranking.order)
        bucket["highlight_count"] = len(ranking.order)
        bucket["best_quality"] = top.get("quality_score")
        # Rank by the highest-scored photo in the bucket, not photos[0]: a
        # highlight or pick may sit first with a lower highlight_score, and
        # using its score would demote the whole species below buckets whose
        # best photo is actually worse.
        bucket["best_score"] = bucket_best_score(photos)
        bucket["best_timestamp"] = top.get("timestamp")
        # Run last so a highlight without a score, pushed to the front,
        # does not leave a stale tail count anchoring the divider above
        # analyzed content.
        bucket["unanalyzed_count"] = _bucket_unanalyzed_count(photos)
        # After the count above, which reads the score order's own tail.
        bucket["burst_mate_count"] = _lead_each_burst(photos) if lead_bursts else 0
        bucket["best_decision"] = best_decision(
            top, ranking, choice_note(notes, species, top["id"]) if photos else None,
        )
        _mark_automatic_highlights(bucket["best_decision"], notes, species)
        _link_reason_photos(bucket["best_decision"], photos)


def _workspace_highlight_rank(db, species, photo_id):
    """``photo_id``'s place (1 first) among the species' highlights the
    workspace can see, or None when it is not one of them."""
    photo_ids = db.species_curation.get_highlights(species, eligible_only=True).get(species, [])
    if photo_id not in photo_ids:
        return None
    if len(photo_ids) == 1:
        return 1
    globally_chosen = db.species_curation.get_globally_eligible_representatives(species)
    through = {*photo_ids, *globally_chosen.get(species, [])}
    order = Preferences(db.species_choices.comparisons(species)).rank(
        photo_ids, through,
    ).order
    return order.index(photo_id) + 1


def photo_highlight_entries(db, photo_id):
    """Return highlight-eligible species entries for one visible photo.

    Restricts both the candidate scan and the species-highlights lookup to
    the requested photo so the photo-detail endpoint doesn't rebuild every
    workspace bucket for each call (browse detail, lightbox, batch actions).
    """
    candidates = db.species_curation.get_highlights_candidates(
        None, min_quality=0.0, photo_id=photo_id
    )
    buckets, _unidentified = collect_highlight_buckets(
        candidates, confidence_threshold=0.0,
        canonicalize_species=species_canonicalizer(db),
    )
    entries = []
    for bucket in buckets:
        species = bucket.get("species")
        if not species:
            continue
        for photo in bucket.get("photos") or []:
            if photo.get("id") != photo_id:
                continue
            rank = _workspace_highlight_rank(db, species, photo_id)
            entries.append({
                "species": species,
                "is_highlighted": rank is not None,
                "highlight_rank": rank,
                "is_confirmed": bool(photo.get("has_accepted_species")),
            })
            break
    return entries


def _highlight_confidence_label(confidence, is_accepted, whole_frame_only=False):
    """The bucket badge. ``whole_frame_only`` means every unconfirmed photo in
    it was classified from its whole frame with no detected animal, so the
    bucket is a guess about scenery and never "likely", whatever the
    softmax says."""
    if is_accepted:
        return "confirmed"
    if whole_frame_only:
        return "whole_frame"
    if confidence is None:
        return "unknown"
    if confidence >= 0.85:
        return "likely"
    return "candidate"


def _bucket_confidence(photos):
    """``(avg_confidence, whole_frame_count)`` over a bucket's photos.

    The average covers only predictions from a detected region: a
    whole-frame guess has no animal behind its softmax, so it neither raises
    nor lowers how sure the bucket looks.
    """
    localized = [p for p in photos if not p.get("whole_frame")]
    confidences = [
        p["predicted_confidence"]
        for p in localized
        if p.get("predicted_confidence") is not None
    ]
    avg_confidence = (
        round(sum(confidences) / len(confidences), 4)
        if confidences else None
    )
    return avg_confidence, len(photos) - len(localized)


def normalize_highlight_confirmation_filter(value):
    value = (value or "all").strip().lower()
    if value not in {"all", "confirmed", "unconfirmed"}:
        return "all"
    return value


def normalize_highlight_presence_filter(value):
    value = (value or "all").strip().lower()
    if value not in {"all", "yes", "no"}:
        return "all"
    return value


def species_canonicalizer(db):
    """Memoized wrapper around db.keyword_taxa.resolve_species_display.

    Bucket collection resolves the same handful of species strings for
    thousands of candidate rows; caching avoids a keyword lookup per row.
    The casing for names no keyword holds yet is read once, on the first
    name: detecting it loads the settings file and scans every species
    keyword, and a library-wide page resolves a thousand such names.
    """
    cache = {}
    convention = []

    def canonicalize(name):
        if name not in cache:
            if not convention:
                convention.append(db.keyword_taxa.species_case_convention())
            cache[name] = db.keyword_taxa.resolve_species_display(
                name, case_convention=convention[0],
            )
        return cache[name]

    return canonicalize


def collect_highlight_buckets(
    candidates,
    confidence_threshold,
    confirmation_filter="all",
    canonicalize_species=None,
    seen_species=None,
    *, include_score_parts=True,
):
    """Group candidate rows into species buckets plus the unidentified photos.

    A photo with two species appears in both buckets, as a separate entry
    each, so each bucket's scores, ranks and confirm state are its own.
    ``seen_species``, when given a set, receives every species any candidate
    is a member of, whatever ``confirmation_filter`` then keeps, so a caller
    can say how many species its filter left out.
    """
    bucket_map, unidentified_photos = _species_candidates(
        candidates, confidence_threshold, confirmation_filter, canonicalize_species, seen_species,
    )
    buckets = []
    for species, entry in bucket_map.items():
        buckets.append(_highlight_bucket_entry(species, entry, include_score_parts))

    _highlight_score_bucket(unidentified_photos, picked_first=True, include_score_parts=include_score_parts)
    sort_highlight_buckets(buckets)
    return buckets, unidentified_photos


def _species_candidates(candidates, confidence_threshold, confirmation_filter, canonicalize_species, seen_species=None):
    """Build each photo's subject-specific evidence before grouping aliases or ranking."""
    confirmation_filter = normalize_highlight_confirmation_filter(
        confirmation_filter
    )
    bucket_map = {}
    unidentified_photos = []

    for row in candidates:
        r = row if isinstance(row, dict) else dict(row)
        memberships = photo_species_memberships(
            r, canonicalize_species, confidence_threshold,
        )
        presence = species_presence(r, memberships, canonicalize_species)
        confirmed = [m.species for m in memberships if m.accepted_name]
        all_buckets = [m.species for m in memberships]
        if seen_species is not None:
            seen_species.update(all_buckets)
        if not memberships:
            if confirmation_filter != "confirmed":
                subjects = candidate_subjects(r)
                # A whole-frame prediction below the confidence threshold
                # lands in Unidentified; the chip must still say "Whole
                # frame" instead of a bare "ID N%" (the exact case
                # ``whole_frame`` distinguishes), so read it off the
                # fallback subject here as well as on the bucket path.
                fallback = subjects[0] if subjects else None
                photo = _highlight_candidate_photo(
                    r, None, confirmed, all_buckets, unidentified=fallback,
                )
                photo.update(_undecided_fields(
                    fallback, undecided_pair(subjects, canonicalize_species, confidence_threshold),
                    set_aside_reason(subjects),
                ))
                unidentified_photos.append(photo)
            continue
        for membership in memberships:
            is_accepted = membership.accepted_name is not None
            if confirmation_filter == "confirmed" and not is_accepted:
                continue
            if confirmation_filter == "unconfirmed" and is_accepted:
                continue
            entry = bucket_map.setdefault(
                membership.species, {"is_accepted": True, "photos": []}
            )
            entry["is_accepted"] = entry["is_accepted"] and is_accepted
            photo = _highlight_candidate_photo(
                r, membership, confirmed, all_buckets, presence,
                background_scored=is_accepted and _scored_region_is_background(
                    r, membership.species, canonicalize_species,
                ),
            )
            region, unsupported = _score_region(r, membership, canonicalize_species, len(memberships))
            photo["score_region"] = region
            photo["score_region_unverified"] = photo["is_analyzed"] and unsupported
            if len(memberships) > 1:
                photo["species_region_id"] = _species_region_id(
                    r, membership, photo["species_presence"], canonicalize_species,
                )
            entry["photos"].append(photo)

    return bucket_map, unidentified_photos


def sort_highlight_buckets(buckets):
    """Order species buckets for the page, in place.

    Buckets made only of whole-frame guesses sort after every bucket with a
    detected animal behind it, whatever their scores. Buckets level on every
    key are in name order, so the order depends on the buckets alone and a
    ranking stored section by section reads back in the order it was made.
    """
    buckets.sort(key=lambda b: b["species"])
    buckets.sort(
        key=lambda b: (
            b.get("certainty") != "whole_frame",
            b.get("best_score") or 0,
            b.get("avg_confidence") or 0,
            b.get("photo_count") or 0,
        ),
        reverse=True,
    )


def _score_region(row, membership, canonicalize_species, species_count):
    """Return the card's region links and whether the score lacks species support.

    A tag can borrow an unrelated prediction. Defer to the user's choice
    of region, and leave legacy scores with unknown geometry alone.
    """
    if not _has_measurements(row) or row.get("empty_subject_mask"):
        return None, False
    localized = [s for s in candidate_subjects(row) if not subject_is_whole_frame(s)]
    measured = row.get("measured_detection_id")
    unsupported = measured is not None and measured != row.get("chosen_detection_id")
    matches = set()
    for subject in localized:
        detection_id = subject.get("detection_id")
        if detection_id is None:
            continue
        name = subject["species"]
        if canonicalize_species:
            name = canonicalize_species(name) or name
        agrees = species_match_key(name) == species_match_key(membership.species)
        if detection_id == measured and (agrees or subject_is_chosen(subject)):
            unsupported = False
        if (agrees and not subject_is_background_like(subject)
                and all((subject.get(k) or 0) > 0 for k in ("box_w", "box_h"))):
            matches.add(detection_id)
    candidate = next(iter(matches)) if len(matches) == 1 else None
    status = "unknown"
    if measured is not None and candidate is not None:
        status = "same" if measured == candidate else "different"
    # A measured detection may have no surviving prediction. Even a single
    # classified region can therefore be a different bird from the one scored.
    if not unsupported and status != "different" and len(localized) < 2 and species_count < 2:
        return None, False
    return {"measured": measured, "candidate": candidate, "status": status}, unsupported


def _species_region_id(row, membership, presence_kind, canonicalize_species=None):
    """The detection a card in this species' row shows in place of the whole
    photo, None when the card shows the photo.

    A photo in two or more species rows is one picture, so its thumbnail in
    a second species' row shows the bird of the first: a frame with a drake
    in front and a duck behind reads as the drake under either name. The row
    of a species whose region is not the photo's primary subject shows that
    region instead, so the bird on the card is the one the row names.

    The photo's primary subject keeps the whole photo, which is a picture of
    it. So does a species with no localized region of its own (a tag no
    region matches borrows another region's prediction), a cropped photo
    (the crop is the picture the user made, and the card shows it) and a
    species outside that crop.
    """
    subject = membership.prediction
    if (not subject or subject.get("detection_id") is None
            or subject_is_whole_frame(subject)
            or row.get("crop_geometry") or presence_kind == OUTSIDE_CROP):
        return None
    if not all((subject.get(key) or 0.0) > 0.0 for key in ("box_w", "box_h")):
        return None
    name = subject.get("species")
    if canonicalize_species is not None:
        name = canonicalize_species(name) or name
    if species_match_key(name) != species_match_key(membership.species):
        return None
    localized = [
        s for s in candidate_subjects(row) if not subject_is_whole_frame(s)
    ]
    if subject is primary_subject(localized):
        return None
    return subject["detection_id"]


#: The bucket endpoint's names for the rows under the species rows.
UNIDENTIFIED_KEY = "__unidentified__"
LOW_CONFIDENCE_KEY = "__low_confidence__"
SET_ASIDE_KEY = "__set_aside__"
_PAIR_KEY_PREFIX = "__pair__:"
#: The rows that are not a pair of species, in the order the page shows them.
_GUESS_ROW_KINDS = ((LOW_CONFIDENCE_KEY, "low_confidence"), (SET_ASIDE_KEY, "set_aside"))


#: The numbers an undecided row's header reports about all of its photos.
UNDECIDED_STAT_FIELDS = ("avg_confidence", "single_guess_count")


def is_other_section_key(key):
    """True for the bucket endpoint's name of a row under the species rows."""
    return (
        key in (UNIDENTIFIED_KEY, LOW_CONFIDENCE_KEY, SET_ASIDE_KEY)
        or key.startswith(_PAIR_KEY_PREFIX)
    )


def _undecided_fields(guess, pair, set_aside=None):
    """Which row under the species rows an unidentified photo belongs to.

    ``undecided_key`` names the row: one per pair of species the classifier
    is between (``pair``, from ``undecided_pair``); one for the photos whose
    guess only its confidence keeps out of a species row; one for the photos
    whose guess no confidence setting would admit (``set_aside``, from
    ``set_aside_reason``, kept on the photo as ``guess_set_aside``); and
    None for a photo with no guess at all. ``undecided_options`` is the pair
    in name order, the row's two species, and ``pair_confidences`` this
    photo's confidence in each, in that order.
    """
    if pair is None:
        key = None
        if guess:
            key = SET_ASIDE_KEY if set_aside else LOW_CONFIDENCE_KEY
        return {
            "undecided_key": key,
            "undecided_options": [],
            "pair_confidences": None,
            "guess_set_aside": set_aside if guess else None,
        }
    ordered = sorted(pair, key=lambda guess: (species_match_key(guess[0]), guess[0]))
    options = [name for name, _confidence in ordered]
    return {
        "undecided_key": _PAIR_KEY_PREFIX + "|".join(options),
        "undecided_options": options,
        "pair_confidences": [confidence for _name, confidence in ordered],
        "guess_set_aside": None,
    }


def split_undecided(unidentified_photos):
    """``(sections, no_guess)``: the unidentified photos as the Highlights page
    shows them.

    ``sections`` has one entry per pair of species (``kind`` ``pair``, with
    the two names in ``options``), largest first, then one for the photos
    whose guess is under the confidence the page asks for
    (``low_confidence``), then one for the photos whose guess comes from a
    region that opens no species row at any confidence (``set_aside``).
    ``no_guess`` is the section for photos with no guess. Each row leads
    with one photo per burst in the original ranking order. Split first
    so a photo in another row cannot hide a frame or join two bursts.
    """
    grouped, rest = {}, []
    for photo in unidentified_photos:
        key = photo.get("undecided_key")
        if key is None:
            rest.append(photo)
        else:
            grouped.setdefault(key, []).append(photo)
    kinds = dict(_GUESS_ROW_KINDS)
    sections = [
        _undecided_section(key, kinds.get(key, "pair"), photos) for key, photos in grouped.items()
    ]
    no_guess = _unidentified_section(rest)
    for section in [*sections, no_guess]:
        section["burst_mate_count"] = _lead_each_burst(section["photos"])
    return sort_undecided_sections(sections), no_guess


def sort_undecided_sections(sections):
    """The undecided rows in the order the page shows them: the pairs,
    largest first, then the low-confidence guesses, then the guesses set
    aside."""
    guess_order = {key: place for place, (key, _kind) in enumerate(_GUESS_ROW_KINDS)}

    def place(section):
        key = section["key"]
        if key in guess_order:
            return (1, guess_order[key], "")
        return (0, -section["photo_count"], key)

    return sorted(sections, key=place)


def _undecided_section(key, kind, photos):
    section = {
        "key": key,
        "kind": kind,
        "options": list(photos[0]["undecided_options"]),
        "photo_count": len(photos),
        "photos": photos,
        "unanalyzed_count": _bucket_unanalyzed_count(photos),
    }
    if kind == "pair":
        # How sure the classifier is that each photo shows one of the two.
        section["avg_confidence"] = sum(
            sum(p["pair_confidences"]) for p in photos
        ) / len(photos)
    elif kind == "low_confidence":
        # Photos whose classifier run kept only its top guess, so Vireo
        # cannot say whether they are a choice between two species.
        section["single_guess_count"] = sum(
            1 for p in photos if not p.get("runner_up_species")
        )
    return section


def _unidentified_section(photos):
    return {
        "photo_count": len(photos),
        "photos": photos,
        "unanalyzed_count": _bucket_unanalyzed_count(photos),
    }


def with_undecided_split(ranked):
    """``ranked_highlights`` output with ``undecided`` (``split_undecided``'s
    sections) taken out of ``unidentified``, which keeps the photos with no
    guess. The Highlights page reads this shape; other readers of
    ``unidentified`` get every unidentified photo."""
    sections, no_guess = split_undecided(ranked["unidentified"]["photos"])
    return {**ranked, "undecided": sections, "unidentified": no_guess}


def _species_filter_keeps_unidentified(species_filter, match_case, whole_word):
    """True when the species filter is empty or matches "unidentified"."""
    return not species_filter or text_search_match(
        "unidentified", species_filter, match_case, whole_word,
    )


def undecided_species_filter(sections, species_filter, match_case, whole_word):
    """The undecided rows the species filter keeps: every row when it matches
    "unidentified", else the pairs naming a matching species."""
    if _species_filter_keeps_unidentified(species_filter, match_case, whole_word):
        return sections
    return [
        section for section in sections
        if any(
            text_search_match(name, species_filter, match_case, whole_word)
            for name in section["options"]
        )
    ]


def _location_pick_sentence(prediction):
    """The sentence for a guess a location pick chose, or None.

    ``prediction`` is a subject row (``species_memberships.subject_from_row``);
    its ``location_pick`` names the higher-scored guess the library's
    nearby-species list replaced (``repositories.location_picks``). The card
    shows the sentence, so a species chosen by location never reads as the
    classifier's own first choice.
    """
    pick = prediction.get("location_pick")
    if not pick or not prediction.get("species"):
        return None
    return nearby_species.explain_pick(
        nearby_species.PickGuess(
            prediction["species"], pick.get("model") or "a second model", prediction.get("confidence") or 0.0,
        ),
        nearby_species.PickGuess(
            pick["displaced_species"], pick.get("displaced_model") or "another model",
            pick.get("displaced_confidence") or 0.0,
        ),
    )


def _in_offline_folder(row):
    """Whether a candidate row's folder is not reachable, so the photo's
    original cannot be read now. A row without the column counts as reachable."""
    return "folder_status" in row and row["folder_status"] not in ("ok", "partial")


def _highlight_candidate_photo(
    r, membership, confirmed_species, bucket_species, presence=None,
    *, background_scored=False, unidentified=None,
):
    """The Highlights photo entry for one candidate row in one bucket.

    ``presence`` is the photo's ``species_presence`` map. The entry carries
    this bucket's part of it (``species_presence``, ``species_frame_share``)
    and ``subject_species_list``, the species the photo is a picture of, so
    a card in another species' bucket can name them.

    ``confirmed_species`` lists every species the photo carries as a
    keyword, so an entry in one species' bucket can say what else the
    photo is already tagged with. ``bucket_species`` lists every bucket the
    photo is in, confirmed or not, so the page can refresh each of them
    after a change even where the photo is past the loaded window.

    ``background_scored`` says the photo's quality score was measured on a
    background-like region (``_scored_region_is_background``); the entry
    then counts as not analyzed for this species. So does an entry whose
    species is a subject while Process measured another one
    (``Presence.measured``), which carries ``scored_on_other_subject``, and
    an entry whose mask is empty (``empty_subject_mask``) or traced the
    scenery (``scenery_mask``), whatever species the classifier named.
    """
    background_scored = background_scored or bool(r.get("scenery_mask"))
    accepted = membership.accepted_name if membership else None
    species = membership.species if membership else None
    prediction = (membership.prediction if membership else unidentified) or {}
    presence = presence or {}
    here = presence.get(species) or Presence(SUBJECT)
    other_scored = here.kind == SUBJECT and not here.measured
    return {
        "id": r["id"],
        "filename": r["filename"],
        "timestamp": r.get("timestamp"),
        "folder_id": r.get("folder_id"),
        "folder_name": r.get("folder_name"), "folder_path": r.get("folder_path"),
        "offline": _in_offline_folder(r),
        "keyword_names": r.get("keyword_names") or "",
        "rating": r.get("rating") or 0,
        "flag": r.get("flag") or "none",
        "quality_score": r.get("quality_score"),
        "is_analyzed": (_has_measurements(r) and not background_scored
                        and not other_scored and not r.get("empty_subject_mask")),
        "animal_located": _animal_located(r),
        "scored_region_is_background": background_scored,
        "scored_on_other_subject": other_scored,
        "empty_subject_mask": bool(r.get("empty_subject_mask")),
        "subject_sharpness": r.get("subject_sharpness"),
        "subject_size": r.get("subject_size"),
        "sharpness": r.get("sharpness"),
        "mask_path": r.get("mask_path"),
        "subject_tenengrad": r.get("subject_tenengrad"),
        "bg_tenengrad": r.get("bg_tenengrad"),
        "crop_complete": r.get("crop_complete"),
        "bg_separation": r.get("bg_separation"),
        "subject_clip_high": r.get("subject_clip_high"),
        "subject_clip_low": r.get("subject_clip_low"),
        "subject_y_median": r.get("subject_y_median"),
        "noise_estimate": r.get("noise_estimate"),
        "eye_tenengrad": r.get("eye_tenengrad"),
        **focus_evidence(r),
        "subject_detail": r.get("subject_detail"),
        "species": accepted,
        "canonical_species": species if accepted is not None else None,
        "bucket_species": species,
        "confirmed_species_list": list(confirmed_species),
        "bucket_species_list": list(bucket_species),
        "species_presence": here.kind,
        "species_frame_share": here.frame_share,
        "subject_species_list": [
            name for name, value in presence.items() if value.kind == SUBJECT
        ],
        "species_region_id": None,
        "score_region": None,
        "burst_mate": False, "burst_more": 0,
        "prediction_id": prediction.get("prediction_id"),
        "predicted_species": prediction.get("species"),
        "predicted_confidence": prediction.get("confidence"),
        "predicted_detector_confidence": prediction.get("detector_confidence"),
        "runner_up_species": prediction.get("runner_up_species"),
        "runner_up_confidence": prediction.get("runner_up_confidence"),
        "location_pick": None if accepted is not None else _location_pick_sentence(prediction),
        # Set by ``_undecided_fields`` for a photo no species row takes.
        "pair_confidences": None,
        "guess_set_aside": None,
        # The prediction came from the whole frame (the detector found no
        # animal) or from a region the classifier scored like background;
        # either way the page says so instead of showing a bare "ID 96%".
        "whole_frame": membership.whole_frame if membership else bool(prediction) and subject_is_whole_frame(prediction),
        "background_like": bool(prediction) and subject_is_background_like(prediction),
        "has_accepted_species": accepted is not None,
        "is_unidentified": species is None,
        "is_confirmable_prediction": (
            accepted is None
            and species is not None
            and prediction.get("prediction_id") is not None
        ),
    }


def _highlight_bucket_entry(species, entry, include_score_parts):
    """Score one species bucket and summarize it for the page."""
    photos = entry["photos"]
    _highlight_score_bucket(photos, picked_first=True, include_score_parts=include_score_parts)
    avg_confidence, whole_frame_count = _bucket_confidence(photos)
    top = photos[0] if photos else {}
    return {
        "species": species,
        "is_accepted": entry["is_accepted"],
        "certainty": _highlight_confidence_label(
            avg_confidence, entry["is_accepted"],
            whole_frame_only=bool(photos) and whole_frame_count == len(photos),
        ),
        "avg_confidence": avg_confidence,
        "whole_frame_count": whole_frame_count,
        "photo_count": len(photos),
        "best_quality": top.get("quality_score"),
        "best_score": bucket_best_score(photos),
        "best_timestamp": top.get("timestamp"),
        "first_seen": min((p["timestamp"] for p in photos if p.get("timestamp")), default=None),
        "photos": photos,
    }


def _highlight_search_fields(photo):
    # A photo with a species is searched by that species, not by a
    # classifier guess the user never took (same rule as Browse search).
    predicted = "" if photo.get("species") else photo.get("predicted_species")
    return [
        photo.get("filename") or "",
        photo.get("folder_name") or "",
        photo.get("folder_path") or "",
        photo.get("keyword_names") or "",
        photo.get("species") or "",
        photo.get("canonical_species") or "",
        predicted or "",
        (photo.get("runner_up_species") or "") if photo.get("is_unidentified") else "",
        "unidentified" if photo.get("is_unidentified") else "",
    ]


def _highlight_photo_matches_query(
    photo,
    query,
    match_case=False,
    whole_word=False,
):
    tokens = str(query or "").split()
    if not tokens:
        return True
    fields = _highlight_search_fields(photo)
    return all(
        any(
            text_search_match(field, token, match_case, whole_word)
            for field in fields
        )
        for token in tokens
    )


def _refresh_highlight_bucket_metadata(bucket):
    photos = bucket.get("photos") or []
    avg_confidence, whole_frame_count = _bucket_confidence(photos)
    top = photos[0] if photos else {}
    # Filtering can drop the unconfirmed photos from a mixed bucket, leaving
    # only confirmed ones — recompute so the "candidate" badge and the
    # `confirmed` sort match what the row now actually contains.
    bucket["is_accepted"] = bool(photos) and all(
        p.get("has_accepted_species") for p in photos
    )
    bucket["avg_confidence"] = avg_confidence
    bucket["whole_frame_count"] = whole_frame_count
    bucket["certainty"] = _highlight_confidence_label(
        avg_confidence, bucket.get("is_accepted"),
        whole_frame_only=bool(photos) and whole_frame_count == len(photos),
    )
    bucket["photo_count"] = len(photos)
    bucket["best_quality"] = top.get("quality_score")
    bucket["best_score"] = bucket_best_score(photos)
    bucket["best_timestamp"] = top.get("timestamp")
    return bucket


def filter_highlight_sections(
    buckets,
    unidentified_photos,
    query,
    match_case=False,
    whole_word=False,
):
    query = (query or "").strip()
    if not query:
        return buckets, unidentified_photos

    filtered_buckets = []
    for bucket in buckets:
        photos = [
            p for p in (bucket.get("photos") or [])
            if _highlight_photo_matches_query(p, query, match_case, whole_word)
        ]
        if photos:
            updated = {**bucket, "photos": photos}
            filtered_buckets.append(_refresh_highlight_bucket_metadata(updated))

    unidentified = [
        p for p in unidentified_photos
        if _highlight_photo_matches_query(p, query, match_case, whole_word)
    ]
    return filtered_buckets, unidentified


def filter_highlight_curation_state(
    buckets,
    unidentified_photos,
    highlight_filter="all", *, within_view=False,
):
    """Keep the species that do (``yes``) or do not (``no``) have a highlight."""
    highlight_filter = normalize_highlight_presence_filter(highlight_filter)
    if highlight_filter == "all":
        return buckets, unidentified_photos
    wanted = highlight_filter == "yes"
    filtered = [
        bucket for bucket in buckets
        if bool(bucket.get("highlight_count" if within_view else "has_highlight_selection")) == wanted
    ]
    # Only a named species has a highlight list, so unidentified photos match
    # neither state.
    return filtered, []


_LIFE_LIST_LEADING_APOSTROPHE_RE = re.compile(
    r"^['`´ʹʻʼ‘’‛]+"
)


def _life_list_alphabetical_key(name):
    """Sort key that ignores a leading Hawaiian ʻokina or apostrophe variant.

    Kept in sync with ``lifeListAlphabeticalName`` in ``life_list.html`` so
    server-side lifer numbering ties break under the same letter the client
    displays the species under.
    """
    return _LIFE_LIST_LEADING_APOSTROPHE_RE.sub("", str(name or "")).lower()


def filter_highlights_by_species(
    buckets, unidentified_photos, species_filter, species_match_case,
    species_whole_word,
):
    """Keep the buckets (and the Unidentified section) the species filter matches."""
    if species_filter:
        buckets = [
            b for b in buckets
            if text_search_match(
                b["species"],
                species_filter,
                species_match_case,
                species_whole_word,
            )
        ]
        if not _species_filter_keeps_unidentified(
            species_filter, species_match_case, species_whole_word,
        ):
            # A photo between two species stays when the filter names one.
            unidentified_photos = [
                p for p in unidentified_photos
                if any(
                    text_search_match(name, species_filter, species_match_case, species_whole_word)
                    for name in p.get("undecided_options") or ()
                )
            ]
    return buckets, unidentified_photos


def _limit_highlight_buckets(db, buckets, unidentified_photos, limit_per_bucket):
    """Trim each section to its first page and attach the shown photos' edits."""
    def limited_bucket(bucket):
        photos = bucket["photos"]
        limited = photos[:limit_per_bucket]
        return {
            **bucket,
            "photos": limited,
            "loaded_count": len(limited),
            "has_more": len(photos) > len(limited),
        }

    limited_buckets = [limited_bucket(b) for b in buckets]
    unidentified_limited = unidentified_photos[:limit_per_bucket]
    visible_photos = []
    for bucket in limited_buckets:
        visible_photos.extend(bucket["photos"])
    visible_photos.extend(unidentified_limited)
    attach_edit_recipes(db, visible_photos)
    return limited_buckets, unidentified_limited


@dataclass(frozen=True)
class TextMatch:
    """A text filter as the filter bar sends it: the text and its toggles."""

    text: str = ""
    match_case: bool = False
    whole_word: bool = False


@dataclass(frozen=True)
class HighlightsQuery:
    """What one Highlights payload covers and how it is filtered and paged.

    The defaults are the Highlights page's: the most recent folder with
    quality data, every species and section, twenty photos per section.
    """

    scope: str = "folder"
    """``"workspace"`` for every folder, else one folder (``folder_id``, or
    the most recent folder with quality data when that is None)."""
    folder_id: int | None = None
    min_quality: float = 0.0
    confidence_threshold: float = 0.70
    limit_per_bucket: int = 20
    """Photos per section on the first page, clamped to 1..100."""
    species: TextMatch = field(default_factory=TextMatch)
    """Keeps only the species sections whose name matches."""
    search: TextMatch = field(default_factory=TextMatch)
    """The free-text search over sections and photos."""
    confirmation_filter: str = "all"
    highlight_filter: str = "all"
    species_only: bool = False
    chosen_only: bool = False
    include_unidentified: bool = True
    collection_id: int | None = None
    rules: object = None
    """Capture date and visual membership restrictions, when applicable."""
    group_rules: object = None
    """The rules to read species groups from when ``rules`` is not set because
    the connection is already limited to the view's photos."""
    year: str | None = None
    include_offline: bool = False
    """Also rank the photos in folders that are not reachable, as the Highlights
    page does. Their cards say ``offline``. Without it those photos are left
    out and ``meta.missing_folder_photos`` counts them."""

    def resolved_folder(self, folders):
        """Use the most recent folder only when no broader scope was requested."""
        if self.collection_id is not None or self.scope == "workspace":
            return None
        if self.folder_id is not None or not folders:
            return self.folder_id
        return folders[0]["id"]

    def candidates(self, db, folder_id):
        return db.species_curation.get_highlights_candidates(
            folder_id, min_quality=self.min_quality,
            collection_id=self.collection_id, rules=self.rules,
            include_offline_folders=self.include_offline,
        )

    def offline_folder_photos(self, db, folder_id):
        """How many photos of the scope sit in folders marked missing.

        ``candidates`` lists them with ``include_offline`` and leaves them
        out without it.
        """
        folders = db.species_curation.get_missing_folder_highlight_folders(
            folder_id, min_quality=self.min_quality,
            collection_id=self.collection_id, rules=self.rules,
        )
        return sum(folder["photo_count"] for folder in folders)

    def scope_counts(self, db, folder_id):
        """The summary line's counts of the scope: ``total_in_scope``, the
        photos it holds, and ``missing_folder_photos``, the ones left out
        only because their folder is marked missing. ``include_offline``
        lists those photos, so it leaves none out."""
        if self.include_offline or self.collection_id is not None or self.rules is not None:
            total = db.collections.count_photos_for_rules(
                self.rules or [], collection_id=self.collection_id, folder_id=folder_id,
                include_offline_folders=self.include_offline,
            )
        else:
            total = db.photos.count_filtered(folder_id=folder_id)
        return {
            "total_in_scope": total,
            "missing_folder_photos": 0 if self.include_offline else self.offline_folder_photos(db, folder_id),
        }


def highlight_folders(folders):
    """The folder picker's entries for ``db.folders.with_quality_data()``."""
    return [
        {"id": f["id"], "name": f["name"], "photo_count": f["photo_count"]}
        for f in folders
    ]


def _rank_species_view(db, query, candidates, include_score_parts):
    """Resolve eligibility before taking a page. A chosen-only view filters photos, not just species."""
    if query.species_only:
        rows = db.species_curation.get_life_list_candidates(
            photo_ids={r["id"] for r in candidates}, include_offline_folders=query.include_offline,
        )
        rows = [r for r in rows if r["taxon_rank"] == "species"]
        ranked = ranked_confirmed_species(
            db, rows, candidates=candidates, search=query.search, include_offline=query.include_offline,
        )
        buckets, other = list(ranked.values()), []
        sort_highlight_buckets(buckets)
    else:
        buckets, other = collect_highlight_buckets(
            candidates, query.confidence_threshold, query.confirmation_filter,
            canonicalize_species=species_canonicalizer(db), include_score_parts=include_score_parts,
        )
        buckets, other = filter_highlight_sections(
            buckets, other, query.search.text, query.search.match_case, query.search.whole_word,
        )
        apply_highlight_preferences(db, buckets, include_offline=query.include_offline)
    if query.chosen_only:
        for bucket in buckets:
            bucket["photos"] = [p for p in bucket["photos"] if p["is_highlighted"]]
            _refresh_highlight_bucket_metadata(bucket)
            bucket.update(burst_mate_count=0, unanalyzed_count=0)
        buckets = [b for b in buckets if b["photos"]]
        other = []
    return buckets, other if query.include_unidentified else []


def _bucket_taxon_ids(db, buckets):
    """Keep known identities and resolve only unambiguous names."""
    aliases = _LifeListIdentities(db).aliases
    ids = {}
    for bucket in buckets:
        keys = aliases.get(bucket["species"], set())
        if len(keys) == 1:
            kind, key = next(iter(keys))
            if kind == "taxon":
                ids[bucket["species"]] = key
    return [b.get("taxon_id") or ids.get(b["species"]) for b in buckets]


def attach_species_taxonomy(db, buckets):
    identifiers = _bucket_taxon_ids(db, buckets)
    lines = db.species_curation.get_taxon_lineages(set(identifiers))
    for bucket, tid in zip(buckets, identifiers, strict=True):
        line = lines.get(tid, {})
        bucket["taxonomy"] = [line.get(rank, {}).get("name") or "~" for rank in ("class", "order", "family", "genus")]


def _within_species_groups(db, buckets, rules):
    """Drop the species outside the groups a view is limited to.

    A view of birds holds every photo with a bird in it, including the one
    with a horse behind the bird. The horse is not a species of that view. A
    name with no known taxon stays, since nothing says it is outside.
    """
    ways = required_species_groups(rules)
    if () in ways:
        return buckets
    taxa = _bucket_taxon_ids(db, buckets)
    ancestors = db.species_curation.get_ancestor_identities(
        {f"taxon:{tid}" for tid in taxa if tid is not None}.union(*(group for way in ways for group in way)),
    )
    allowed = set().union(*(shared_group(way, ancestors) for way in ways))
    return [b for b, tid in zip(buckets, taxa, strict=True)
            if tid is None or not ancestors[f"taxon:{tid}"].isdisjoint(allowed)]


def ranked_highlights(db, query, *, include_score_parts=True):
    """Full ranked sections. Pagination and card hydration run after ranking."""
    folders = db.folders.with_quality_data()
    folder_id = query.resolved_folder(folders)
    confirmation_filter = normalize_highlight_confirmation_filter(query.confirmation_filter)
    highlight_filter = normalize_highlight_presence_filter(query.highlight_filter)
    scope_name = "workspace" if folder_id is None else "folder"
    if query.collection_id is not None:
        scope_name = "collection"
    counts = query.scope_counts(db, folder_id)

    candidates = query.candidates(db, folder_id)
    buckets, unidentified_photos = _rank_species_view(db, query, candidates, include_score_parts)
    buckets = _within_species_groups(db, buckets, query.rules or query.group_rules)
    # Distinct photos: a two-species photo sits in two buckets.
    eligible = {p["id"] for b in buckets for p in b["photos"]} | {p["id"] for p in unidentified_photos}
    # Counted among the eligible photos, so the summary line never reports an
    # offline photo that the identification filter left out.
    offline = {r["id"] for r in candidates if _in_offline_folder(r)}
    buckets, unidentified_photos = filter_highlights_by_species(
        buckets, unidentified_photos, (query.species.text or "").strip(), query.species.match_case,
        query.species.whole_word,
    )

    buckets, unidentified_photos = filter_highlight_curation_state(
        buckets,
        unidentified_photos,
        highlight_filter, within_view=bool(query.rules),
    )

    return {
        "buckets": buckets,
        "unidentified": _unidentified_section(unidentified_photos),
        "folders": highlight_folders(folders),
        "meta": {
            **counts,
            "eligible": len(eligible),
            "offline_photos": len(eligible & offline),
            "confirmation": confirmation_filter,
            "confidence_threshold": query.confidence_threshold,
            "highlight_selection": highlight_filter,
            "search": (query.search.text or "").strip(),
        },
        "scope": scope_name,
    }


def build_highlights_payload(db, query=None, *, split_unidentified=False, all_candidates=False, preparation=None, feedback=None):
    """The first page of every section.

    ``split_unidentified`` is the Highlights page's shape
    (``with_undecided_split``): ``undecided`` rows beside an ``unidentified``
    section holding only the photos with no guess.
    """
    query = query or HighlightsQuery()
    ranked = ranked_highlights(db, query)
    if feedback:
        ranked["buckets"] = [b for b in ranked["buckets"] if _include_on_site(feedback, b)]
    if split_unidentified:
        ranked = with_undecided_split(ranked)
    limit = max(1, min(int(query.limit_per_bucket), 100))
    unidentified = ranked["unidentified"]
    species_rows = len(ranked["buckets"])
    if preparation:
        for entry in ranked["buckets"]:
            preparation.attach(entry, entry["photos"])
    sections, photos = _limit_highlight_buckets(
        db, [*ranked["buckets"], *ranked.get("undecided", [])], unidentified["photos"],
        None if all_candidates else limit,
    )
    payload = {
        **ranked, "meta": {**ranked["meta"], "limit_per_bucket": limit},
        "buckets": sections[:species_rows],
        "unidentified": {
            **unidentified, "photos": photos, "loaded_count": len(photos),
            "has_more": len(photos) < unidentified["photo_count"],
        },
    }
    if split_unidentified:
        payload["undecided"] = sections[species_rows:]
    return payload


# Cards and their lightbox navigation share these fields. The API's ordinary
# photo dictionaries (also used by site export) retain all quality metrics.
_CARD_FIELDS = (
    "id", "filename", "timestamp", "flag", "offline", "species", "bucket_species",
    "confirmed_species_list", "bucket_species_list", "species_presence",
    "subject_species_list", "species_region_id", "score_region", "predicted_species",
    "predicted_confidence",
    "predicted_detector_confidence", "whole_frame", "background_like",
    "has_accepted_species", "is_confirmable_prediction", "is_analyzed",
    "scored_on_other_subject", "burst_mate", "burst_more",
    "highlight_score", "highlight_base_score", "reasons",
    "runner_up_species", "runner_up_confidence", "pair_confidences", "guess_set_aside",
    "location_pick",
)
_card_values = itemgetter(*_CARD_FIELDS)
_CURATION_FIELDS = ("is_highlighted", "highlight_rank", "is_species_representative")
_RANKED_FIELDS = _CARD_FIELDS + _CURATION_FIELDS


def _compact_section(section):
    """Replace a ranked section's photo dicts with card rows, in place."""
    photos = section["photos"]
    if "species" not in section:
        section["best_score"] = bucket_best_score(photos)
        section["best_timestamp"] = photos[0]["timestamp"] if photos else None
    section["photos"] = [
        (*_card_values(p), p.get("is_highlighted"), p.get("highlight_rank"),
         p.get("is_species_representative")) for p in photos
    ]
    return section


def ranked_highlight_cards(db, query):
    """Compact the derived ranking before retaining it across page requests."""
    ranked = with_undecided_split(ranked_highlights(db, query, include_score_parts=False))
    for section in [*ranked["buckets"], *ranked["undecided"], ranked["unidentified"]]:
        _compact_section(section)
    return ranked


def card_sections(db, query, candidates, *, only=None, others=True):
    """Rank ``candidates`` into compact sections, ``(species, other)``.

    ``species`` is ``{name: section}`` of the species rows and ``other``
    ``{key: section}`` of the rows under them: the undecided rows under their
    keys and the photos with no guess under ``UNIDENTIFIED_KEY``. A section
    with no photos is left out. Each is what ``ranked_highlight_cards``
    makes for an unfiltered view. ``only`` (a set of species) keeps those
    species rows alone, and ``others`` says whether the rows under them are
    wanted. Every candidate of a kept section must be given, because a
    photo's score is its rank among the photos of its section; the rows
    under the species rows are split from one ranked list, so they are kept
    or left out together.
    """
    buckets, unidentified = collect_highlight_buckets(
        candidates, query.confidence_threshold,
        normalize_highlight_confirmation_filter(query.confirmation_filter),
        canonicalize_species=species_canonicalizer(db), include_score_parts=False,
    )
    if only is not None:
        buckets = [bucket for bucket in buckets if bucket["species"] in only]
    apply_highlight_preferences(
        db, buckets, only_these=only is not None, include_offline=query.include_offline,
    )
    species = {bucket["species"]: _compact_section(bucket) for bucket in buckets}
    other = {}
    if others and unidentified:
        undecided, no_guess = split_undecided(unidentified)
        other = {section["key"]: _compact_section(section) for section in undecided}
        if no_guess["photos"]:
            other[UNIDENTIFIED_KEY] = _compact_section(no_guess)
    return species, other


def highlight_card_page(section, offset, limit, *, sliced=False):
    """One page of a section's cards. With ``sliced`` the section's photos
    are already the rows from ``offset`` on, at most ``limit`` of them."""
    rows = section["photos"] if sliced else section["photos"][offset:offset + limit]
    loaded = min(section["photo_count"], offset + len(rows))
    return {
        **section, "photos": [dict(zip(_RANKED_FIELDS, row, strict=True)) for row in rows],
        "loaded_count": loaded, "has_more": loaded < section["photo_count"],
    }


def workspace_card_payload(db, query, ranked):
    """Share field names across the initial page and hydrate its edit recipes."""
    species_filter = query.species.text.strip()
    buckets, _ = filter_highlights_by_species(
        ranked["buckets"], [], species_filter,
        query.species.match_case, query.species.whole_word,
    )
    undecided = undecided_species_filter(
        ranked["undecided"], species_filter, query.species.match_case, query.species.whole_word,
    )
    # The photos with no guess name no species, so the filter keeps all of
    # them or none.
    unidentified = (
        ranked["unidentified"]["photos"]
        if _species_filter_keeps_unidentified(
            species_filter, query.species.match_case, query.species.whole_word,
        ) else []
    )
    limit = max(1, min(query.limit_per_bucket, 100))
    # A section's ``photo_count`` is its whole length; ``photos`` may hold
    # only the first page of it.
    other = {**ranked["unidentified"], "photos": unidentified}
    if not unidentified:
        other["photo_count"] = other["unanalyzed_count"] = other["burst_mate_count"] = 0
        other["best_score"] = other["best_timestamp"] = None
    sections = []
    recipes = {}
    for section in [*buckets, *undecided, other]:
        rows = section["photos"][:limit]
        recipes.update((row[0], {"id": row[0]}) for row in rows)
        page = {**section, "card_rows": rows, "loaded_count": len(rows),
                "has_more": section["photo_count"] > len(rows)}
        del page["photos"]
        sections.append(page)
    attach_edit_recipes(db, list(recipes.values()))
    for page in sections:
        page["card_rows"] = [
            (*row, recipes[row[0]]["edit_recipe"], recipes[row[0]]["render_key"])
            for row in page["card_rows"]
        ]
    return {
        **ranked, "card_fields": (*_RANKED_FIELDS, "edit_recipe", "render_key"),
        "buckets": sections[:len(buckets)], "undecided": sections[len(buckets):-1],
        "unidentified": sections[-1],
        "meta": {**ranked["meta"], "limit_per_bucket": limit},
    }


class _LifeListIdentities:
    """Group linked names by taxon while leaving stored curation keys intact."""

    def __init__(self, db):
        self.canonicalize = species_canonicalizer(db)
        self.names = {}
        self.aliases = {}
        for row in db.species_curation.get_life_list_keywords():
            identity = self.key(row)
            name = (row["species"] if row["taxon_id"] is not None
                    else self.canonicalize(row["species"]))
            # The query orders roots before hierarchy leaves, then by id.
            self.names.setdefault(identity, name)
            self.aliases.setdefault(row["species"], set()).add(identity)

    def key(self, row):
        if row["taxon_id"] is not None:
            return ("taxon", row["taxon_id"])
        return ("name", self.canonicalize(row["species"]) or row["species"])


def _merge_life_list_locations(identities, rows):
    """Combine alias locations without sharing them across different taxa."""
    locations = {}
    for row in rows:
        existing = locations.setdefault(identities.key(row), [])
        if row["location"] not in existing:
            existing.append(row["location"])
    return locations


def _life_list_selection_maps(db, identities, buckets, scoped):
    """``{identity: [photo_id, ...]}``: the highlights saved under any alias
    of each listed species, newest selection first."""
    species_names = None
    if scoped:
        species_names = {
            name for name, keys in identities.aliases.items()
            if keys.intersection(buckets)
        }
    highlights = {}
    for row in db.species_curation.get_life_list_selections(species_names):
        keys = identities.aliases.get(row["species"], set())
        for key in keys.intersection(buckets):
            # Legacy curation keys contain only a name. A shared name
            # must not move a selection onto a different taxon's photo.
            if len(keys) > 1 and row["photo_id"] not in buckets[key]["seen_ids"]:
                continue
            ids = highlights.setdefault(key, [])
            if row["photo_id"] not in ids:
                ids.append(row["photo_id"])
    return highlights


def _life_list_orders(db, identities, buckets, include_offline=False):
    """Group comparisons and eligible intermediates like the selections.

    Linked aliases can have different spellings. For a name shared by
    different taxa, only use photos known to belong to this entry.
    """
    comparisons, through = {}, {}
    eligible = db.species_curation.get_globally_eligible_representatives(
        include_offline_folders=include_offline,
    )
    edges = db.species_choices.comparisons_by_species()
    for name, keys in identities.aliases.items():
        for key in keys.intersection(buckets):
            ids = eligible.get(name, ())
            pairs = edges.get(name, ())
            if len(keys) > 1:
                seen = buckets[key]["seen_ids"]
                ids = [pid for pid in ids if pid in seen]
                pairs = [c for c in pairs if c.better in seen and c.worse in seen]
            if ids:
                through.setdefault(key, set()).update(ids)
            if pairs:
                comparisons.setdefault(key, []).extend(pairs)
    return comparisons, through


def _life_list_buckets(rows, identities, class_by_taxon, evidence):
    """Group linked names by taxon and unlinked names by stored spelling."""
    buckets = {}
    for row in rows:
        r = dict(row)
        identity = identities.key(r)
        entry = buckets.setdefault(identity, {
            "species": identities.names.get(identity, r["species"]),
            "scientific_name": None,
            "common_name": None,
            "taxon_id": None,
            "inat_id": r.get("inat_id"),
            "taxon_rank": None,
            "taxonomic_class": None,
            "photos": [],
            "seen_ids": set(),
        })
        # Two keyword rows can share a name (different parents); take
        # the first linked taxon's names for the species entry.
        if entry["scientific_name"] is None:
            entry["scientific_name"] = r.get("scientific_name")
        if entry["common_name"] is None:
            entry["common_name"] = r.get("common_name")
        if entry["taxon_id"] is None and r.get("taxon_id") is not None:
            entry["taxon_id"] = r["taxon_id"]
            entry["taxon_rank"] = r.get("taxon_rank")
            entry["taxonomic_class"] = class_by_taxon.get(r["taxon_id"])
        if "video_id" in r:
            entry.setdefault("sightings", []).append(r)
            continue
        # A photo tagged with two same-name species keywords would
        # otherwise be appended once per row, inflating photo_count
        # and duplicating cards in the lightbox.
        if r["id"] in entry["seen_ids"]:
            continue
        entry["seen_ids"].add(r["id"])
        name = identities.canonicalize(r["species"])
        photo = evidence.get((name, r["id"]))
        if photo is None:
            # A linked name may have no prediction or a different root
            # spelling. Its accepted keyword still establishes membership.
            photo = _highlight_candidate_photo(
                r, HighlightMembership(name, r["species"], None), [name], [name],
            )
        entry["photos"].append(dict(photo))
    return buckets


def _compact_life_list_photo(photo):
    """The trimmed photo dict a Life List entry carries."""
    return {
        "id": photo["id"],
        "filename": photo["filename"],
        "timestamp": photo.get("timestamp"),
        "flag": photo.get("flag") or "none",
        "quality_score": photo.get("quality_score"),
        "highlight_score": photo.get("highlight_score"),
        **({"eye_reliable": True} if photo.get("eye_reliable") else {}),
        "reasons": photo.get("reasons") or [],
        "is_species_representative": bool(
            photo.get("is_species_representative")
        ),
        "is_life_list_photo": bool(photo.get("is_species_representative")),
        **({"empty_subject_mask": True} if photo.get("empty_subject_mask") else {}),
        "is_highlighted": bool(photo.get("is_highlighted")),
        "highlight_rank": photo.get("highlight_rank"),
    }


_LIFE_LIST_DECISION_KINDS = {"pick": "pick"}


def _rank_listed_representatives(
    preferences, representative_ids, photos, chosen_for_species=None,
):
    """``(ranking, ids)``: the chosen photos on the list ranked by the
    comparisons, then every chosen id with those first. A chosen photo the
    list cannot show (rejected, or no longer this species) keeps its
    selection order after them and never leads one it can; ``chosen_for_species``
    carries the catalog-wide eligible set so a chain through a representative
    visible only in another workspace still settles a scoped pair, while a
    stale row kept for undo (no longer tagged with the species) stays inert."""
    listed_ids = {photo["id"] for photo in photos}
    live_ids = [pid for pid in representative_ids if pid in listed_ids]
    through = chosen_for_species if chosen_for_species is not None else live_ids
    ranking = preferences.rank(live_ids, through)
    return ranking, [
        *ranking.order,
        *(pid for pid in representative_ids if pid not in listed_ids),
    ]


def _rank_confirmed_entry(entry, representative_ids, choices):
    """Apply the same score, Pick, comparison and burst ordering to a confirmed taxon."""
    preferences, notes, globally_chosen = choices
    photos = entry["photos"]
    species = entry["species"]
    if photos:
        entry.update(_highlight_bucket_entry(species, {"photos": photos, "is_accepted": True}, True))
    ranking, representative_ids = _rank_listed_representatives(
        preferences, representative_ids, photos, chosen_for_species=globally_chosen,
    )
    _place_highlights(photos, ranking)
    entry["unanalyzed_count"] = _bucket_unanalyzed_count(photos)
    entry["burst_mate_count"] = _lead_each_burst(photos)
    entry["preferred_photo_id"] = representative_ids[0] if representative_ids else None
    entry["has_preferred_photo"] = bool(ranking.order)
    entry["has_highlight_selection"] = bool(representative_ids)
    entry["highlight_count"] = len(ranking.order)
    entry.pop("seen_ids")
    best_photo = photos[0] if photos else {}
    if best_photo.get("is_highlighted"):
        best_source = "highlight"
    elif best_photo.get("flag") == "flagged" and _species_is_subject(best_photo):
        best_source = "pick"
    else:
        best_source = "algorithm"
    entry.update(
        best_source=best_source if photos else None,
        best_decision=best_decision(
            best_photo, ranking, choice_note(notes, species, best_photo["id"]) if photos else None,
            fallback_kind=_LIFE_LIST_DECISION_KINDS.get(best_source),
        ),
        best_timestamp=best_photo.get("timestamp"), best_quality=best_photo.get("quality_score"),
        first_seen=min((p["timestamp"] for p in photos if p.get("timestamp")), default=None),
        last_seen=max((p["timestamp"] for p in photos if p.get("timestamp")), default=None),
    )
    _mark_automatic_highlights(entry["best_decision"], notes, species)


def ranked_confirmed_species(
    db, rows, *, candidates=None, class_by_taxon=None, search=None, include_offline=False,
):
    """One confirmed ranking for Library pages, checklists and publishing.

    Membership is by taxon (including aliases), while comparison edges keep
    the spelling under which the photographer made a choice.
    ``include_offline`` says ``rows`` hold photos in folders that are not
    reachable, so the highlights among them count too.
    """
    identities = _LifeListIdentities(db)
    if candidates is None:
        ids = {r["id"] for r in rows if not (isinstance(r, dict) and "video_id" in r)}
        candidates = db.species_curation.get_highlights_candidates(
            None, photo_ids=ids, include_offline_folders=include_offline,
        ) if ids else []
    groups, _ = _species_candidates(candidates, 0.70, "confirmed", identities.canonicalize)
    evidence = {(name, p["id"]): p for name, group in groups.items() for p in group["photos"]}
    buckets = _life_list_buckets(rows, identities, class_by_taxon or {}, evidence)
    if search and search.text.strip():
        for key, entry in list(buckets.items()):
            entry["photos"] = [p for p in entry["photos"] if _highlight_photo_matches_query(
                p, search.text.strip(), search.match_case, search.whole_word,
            )]
            if not entry["photos"]:
                del buckets[key]
    representatives = _life_list_selection_maps(db, identities, buckets, scoped=True)
    comparisons, notes, globally_chosen = {}, {}, {}
    if representatives:
        comparisons, globally_chosen = _life_list_orders(db, identities, buckets, include_offline)
        notes = db.species_choices.notes()
    for identity, entry in buckets.items():
        _rank_confirmed_entry(entry, representatives.get(identity, []), (
            Preferences(comparisons.get(identity, ())), notes, globally_chosen.get(identity),
        ))
    return buckets


def confirmed_species_names(db, rows):
    """The species ``ranked_confirmed_species`` files ``rows`` under, as
    ``{identity: names}``.

    The first name is the one to show. Reading ``get_life_list_candidates``
    for each finds every photo of the species: a linked name brings its taxon's
    other names along, and an unlinked one matches only its own spelling.
    """
    identities = _LifeListIdentities(db)
    result = {}
    for row in rows:
        key = identities.key(row)
        if key in result:
            continue
        name = identities.names.get(key, row["species"])
        aliases = () if row["taxon_id"] is not None else sorted(
            alias for alias, keys in identities.aliases.items() if key in keys and alias != name)
        result[key] = (name, *aliases)
    return result


def confirmed_species_choices(db, buckets):
    """What ``ranked_confirmed_species`` ordered the highlights of ``buckets`` by.

    ``{identity: (Preferences, photo ids)}``: the choices recorded under any
    name of the species, and the photos a comparison may chain through.
    """
    members = {key: {"seen_ids": {p["id"] for p in entry["photos"]}} for key, entry in buckets.items()}
    comparisons, through = _life_list_orders(db, _LifeListIdentities(db), members)
    return {key: (Preferences(comparisons.get(key, ())), through.get(key, set())) for key in buckets}


def _life_list_species_entry(entry, locations, photo_offset, photo_limit):
    """Project an already ranked species into the checklist and download format."""
    from video_sightings import observed_at, video_encounters

    species, photos = entry["species"], entry["photos"]
    sightings = entry.get("sightings", [])
    timestamps = [p["timestamp"] for p in photos if p.get("timestamp")]
    timestamps.extend(ts for row in sightings if (ts := observed_at(row)))
    if photo_limit is None:
        top = photos[photo_offset:]
    else:
        top = photos[photo_offset:photo_offset + photo_limit]
    return {
        "species": species,
        "scientific_name": entry["scientific_name"],
        "common_name": entry["common_name"],
        "taxon_id": entry["taxon_id"],
        "taxon_rank": entry["taxon_rank"],
        "inat_id": entry["inat_id"],
        "taxonomic_class": entry["taxonomic_class"],
        "photo_count": len(photos),
        **({"video_count": len({row["video_id"] for row in sightings}),
            "video_encounters": video_encounters(sightings)} if sightings else {}),
        "first_seen": min(timestamps) if timestamps else None,
        "last_seen": max(timestamps) if timestamps else None,
        "locations": locations,
        "preferred_photo_id": entry["preferred_photo_id"],
        "has_preferred_photo": entry["has_preferred_photo"],
        "best_source": entry["best_source"],
        "best_decision": entry["best_decision"],
        "best": _compact_life_list_photo(photos[0]) if photos else None,
        "photos": [_compact_life_list_photo(p) for p in top],
        "loaded_count": min(len(photos), photo_offset + len(top)),
        "has_more": photo_offset + len(top) < len(photos),
    }


def _number_life_list(species_entries, lineages):
    # Life-list numbering: chronological by first confirmed sighting,
    # the way birders count lifers. Species with no capture time go
    # last, alphabetically, so they still get a stable number.
    species_entries.sort(key=lambda e: (
        e["first_seen"] is None,
        e["first_seen"] or "",
        _life_list_alphabetical_key(e["species"]),
        e["species"].lower(),
    ))
    for i, e in enumerate(species_entries, start=1):
        e["number"] = i
        if lineages is not None:
            e["lineage"] = lineages.get(e["taxon_id"], {})


def _hydrate_life_list_photos(db, species_entries, trip):
    life_list_photos = []
    for entry in species_entries:
        if entry.get("best"):
            life_list_photos.append(entry["best"])
        life_list_photos.extend(entry.get("photos") or [])
        life_list_photos.extend((entry.get("preparation") or {}).get("photos", []))
    if trip is not None:
        attach_location_names(db, life_list_photos)
    attach_edit_recipes(db, life_list_photos)


def build_life_list_payload(
    db,
    photos_per_species: int | None = 12,
    photo_offset=0,
    species_filter=None,
    taxon_id=None,
    unlinked_only=False,
    trip=None,
    *,
    include_videos=False,
    include_lineage=False,
    selected_entries: set[tuple[str, int | None]] | None = None,
    preparation=None,
    feedback=None,
):
    rows = db.species_curation.get_life_list_candidates(species=species_filter, trip=trip)
    if include_videos and trip is None:
        from video_sightings import confirmed_rows

        sightings = confirmed_rows(db)
        if species_filter is not None:
            linked = {r["taxon_id"] for r in rows if r["taxon_id"] is not None}
            linked.update(s["taxon_id"] for s in sightings
                          if s["taxon_id"] and species_filter in (s["species"], s["common_name"], s["scientific_name"]))
            sightings = [s for s in sightings if s["species"] == species_filter or s["taxon_id"] in linked]
        rows = [*rows, *sightings]
    if unlinked_only:
        rows = [row for row in rows if row["taxon_id"] is None]
    elif taxon_id is not None:
        rows = [row for row in rows if row["taxon_id"] == taxon_id]
    location_rows = [] if trip is not None else db.species_curation.get_life_list_location_rows(species=species_filter)
    taxon_ids = {row["taxon_id"] for row in rows if row["taxon_id"] is not None}
    lineages = db.species_curation.get_taxon_lineages(taxon_ids) if include_lineage else None
    if lineages is not None:
        class_by_taxon = {tid: lineage.get("class") for tid, lineage in lineages.items()}
    else:
        class_by_taxon = db.species_curation.get_class_ancestors(taxon_ids)
    photo_offset = max(0, int(photo_offset))
    if photos_per_species is None:
        photo_limit = None
    else:
        photo_limit = max(
            1, min(int(photos_per_species), 100)
        )

    # Taxon identity unifies all stored aliases, including two differently
    # spelled roots. Name resolution alone intentionally preserves each root
    # because keyword writes and saved curation still use those spellings.
    identities = _LifeListIdentities(db)
    locations = _merge_life_list_locations(identities, location_rows)
    buckets = ranked_confirmed_species(db, rows, class_by_taxon=class_by_taxon)

    species_entries = []
    distinct_photo_ids = set()
    distinct_video_ids = set()
    for identity, entry in buckets.items():
        if not _include_on_site(feedback, entry):
            continue
        photos = entry["photos"]
        if selected_entries is None or (entry["species"], entry["taxon_id"]) in selected_entries:
            distinct_photo_ids.update(p["id"] for p in photos)
            distinct_video_ids.update(s["video_id"] for s in entry.get("sightings", []))
        species_entries.append(_life_list_species_entry(
            entry, locations.get(identity, []), photo_offset, photo_limit,
        ))
        if preparation:
            preparation.attach(species_entries[-1], photos)
    _number_life_list(species_entries, lineages)
    # Filter after numbering so downloads keep the canonical life-list numbers.
    if selected_entries is not None:
        species_entries = [
            entry for entry in species_entries
            if (entry["species"], entry["taxon_id"]) in selected_entries
        ]
    _hydrate_life_list_photos(db, species_entries, trip)

    return {
        "species": species_entries,
        "meta": {
            "species_count": len(species_entries),
            "photo_count": len(distinct_photo_ids),
            **({"video_count": len(distinct_video_ids)}
               if include_videos and trip is None else {}),
            "photos_per_species": photo_limit,
        },
    }


def _burst_moments(photos):
    """The ranked photos as moments: ``[shown photo, *its burst's other frames]``."""
    bursts = _row_bursts([p for p in photos if _species_is_subject(p)])
    moments, by_burst = [], {}
    for photo in photos:
        burst = bursts.get(photo["id"])
        if photo.get("burst_mate") and burst in by_burst:
            by_burst[burst].append(photo)
            continue
        moment = [photo]
        moments.append(moment)
        if burst is not None:
            by_burst.setdefault(burst, moment)
    return moments


def _limit_moments(photos, limit):
    return [p for p in photos if not p.get("burst_mate")][:limit] if limit else photos


def _with_always(photos, row_photos, always):
    """``photos`` followed by the ``always`` photos of the row they leave out."""
    picked = {p["id"] for p in photos}
    return [*photos, *(p for p in row_photos if p["id"] in always and p["id"] not in picked)]


def selected_species_photos(db, query, count, *, settle=None, other_limit=None, always=(), feedback=None):
    """One ordered selection for Highlights export and both website sections.

    Take the first N distinct moments per row, as in the collapsed photo
    strips. All includes burst mates and rows beyond the first page.
    ``settle(rows, count)`` gets each species row with its moments and returns
    the photos to show (``publication_species.SelectionReview``). With All it
    can only report a photo, because there is nothing left to choose.
    ``always`` holds photo ids a row shows after its own selection.
    """
    ranked = with_undecided_split(ranked_highlights(db, query, include_score_parts=False))

    if feedback:
        for section in ("buckets", "undecided"):
            ranked[section] = [b for b in ranked[section] if _include_on_site(feedback, b)]

    def selected(row, photos=None, *, limit=count):
        if photos is None:
            photos = _limit_moments(row["photos"], limit)
        photos = _with_always(photos, row["photos"], always)
        return {**row, "photos": photos, "loaded_count": len(photos), "has_more": False}

    if settle:
        rows = [(b, _burst_moments(b["photos"]) if count else [[p] for p in b["photos"]])
                for b in ranked["buckets"]]
        buckets = [selected(b, photos) for (b, _), photos in zip(rows, settle(rows, count), strict=True)]
    else:
        buckets = [selected(b) for b in ranked["buckets"]]
    # These rows appear only in the gallery. Apply its limit per row before
    # combining the photos, even when the checklist requests more.
    other = [p for row in [*ranked["undecided"], ranked["unidentified"]]
             for p in selected(row, limit=other_limit or count)["photos"]]
    return buckets, other


def _checklist_records(db, photos):
    """The accepted species-rank names behind ``photos``, by photo and name."""
    accepted = {p["id"] for p in photos if p["has_accepted_species"]}
    records = {}
    for row in db.species_curation.get_life_list_candidates(photo_ids=accepted) if accepted else ():
        if row["taxon_rank"] == "species":
            records.setdefault((row["id"], row["species"]), []).append(row)
    return records


def _confirmed_gallery_entries(db, buckets, identities):
    """Join accepted names to selected photos without promoting a prediction.

    A frame may appear in several rows. Match each accepted keyword on that
    frame, preserving the order in which it appears in its own gallery row.
    """
    selected = [p for b in buckets for p in b["photos"] if p["has_accepted_species"]]
    records = _checklist_records(db, selected)
    groups = {}
    for photo in selected:
        for row in records.get((photo["id"], photo["species"]), ()):
            key = identities.key(row)
            entry = groups.setdefault(key, {
                "species": identities.names[key], "photos": [],
                "scientific_name": row["scientific_name"], "common_name": row["common_name"],
                "taxon_id": row["taxon_id"], "taxon_rank": "species", "inat_id": row["inat_id"],
                "preferred_photo_id": photo["id"] if photo["is_highlighted"] else None,
                "has_preferred_photo": photo["is_highlighted"],
                "best_source": "highlight" if photo["is_highlighted"] else "algorithm",
            })
            if all(p["id"] != photo["id"] for p in entry["photos"]):
                entry["photos"].append(photo)
    return list(groups.values())


def _confirmed_sighting_dates(db, query, identities):
    """First and last confirmed sighting per species over the whole source.

    The selection holds only a few photos per species; the checklist dates
    and numbers still describe every confirmed photo the source contains.
    """
    ids = {r["id"] for r in query.candidates(db, query.resolved_folder([]))}
    rows = db.species_curation.get_life_list_candidates(photo_ids=ids) if ids else []
    dates = {}
    for row in rows:
        if row["taxon_rank"] != "species" or not row["timestamp"]:
            continue
        key = identities.key(row)
        first, last = dates.get(key, (row["timestamp"], row["timestamp"]))
        dates[key] = (min(first, row["timestamp"]), max(last, row["timestamp"]))
    return dates


def _selected_checklist(db, buckets, count, query):
    """Project the confirmed members of the selection without choosing another cover."""
    species_only = query.species_only
    identities = _LifeListIdentities(db) if buckets else None
    entries = buckets if species_only else _confirmed_gallery_entries(db, buckets, identities)
    dates = {} if species_only or not entries else _confirmed_sighting_dates(db, query, identities)
    lines = db.species_curation.get_taxon_lineages([e["taxon_id"] for e in entries])
    locations = _merge_life_list_locations(
        identities, db.species_curation.get_life_list_location_rows(),
    ) if entries else {}
    species = []
    for entry in entries:
        tid = entry["taxon_id"]
        # A choice note belongs to the catalog, even when the photo is public.
        public = {**entry, "best_decision": None, "taxonomic_class": lines.get(tid, {}).get("class")}
        # The rows already hold the selection; merged aliases keep every pick.
        record = _life_list_species_entry(public, locations.get(("taxon", tid), []), 0, None)
        if species_only:
            record["first_seen"], record["last_seen"] = entry["first_seen"], entry["last_seen"]
        elif ("taxon", tid) in dates:
            record["first_seen"], record["last_seen"] = dates[("taxon", tid)]
        species.append(record)
    _number_life_list(species, lines)
    return {"species": species, "meta": {
        "species_count": len(species), "photo_count": len({p["id"] for e in species for p in e["photos"]}),
        "photos_per_species": count,
    }}


def _checklist_only(db, settle):
    """``settle`` for a site without a gallery, whose pages show only checklist names."""
    def settle_listed(rows, count):
        return settle(rows, count, listed=_checklist_records(db, [p for row, _ in rows for p in row["photos"]]))

    return settle_listed


def species_site_payloads(db, options, *, settle=None, rules=None, front_page=(), feedback=None):
    """The page switches project one selection. Preparing edits cannot change it.

    ``rules`` are the source view's, read only for the species groups it is
    limited to: the caller has already restricted the photos. ``front_page``
    holds photo ids the site shows on top of the count per species.
    """
    preset = options["species_preset"]
    query = HighlightsQuery(
        scope="workspace", species_only=preset == "life", chosen_only=preset == "portfolio",
        confirmation_filter={"life": "confirmed", "unknown": "unconfirmed"}.get(preset, "all"),
        group_rules=rules,
    )
    checklist_limit = options["photos_per_species"] or None
    gallery_limit = options.get("limit_per_bucket", options["photos_per_species"]) or None
    # Rank once, so the two sections share the same first choice and review
    # decisions. A disabled section must not increase the selection size.
    count = checklist_limit if options["include_life_list"] else gallery_limit
    if options["include_life_list"] and options["include_highlights"]:
        count = max(count, gallery_limit) if count and gallery_limit else None
    if settle and not options["include_highlights"] and preset != "life":
        settle = _checklist_only(db, settle)
    always = set(front_page)
    buckets, other = selected_species_photos(db, query, count, settle=settle, other_limit=gallery_limit,
                                             always=always, feedback=feedback)

    def limited(limit):
        if limit == count:
            return buckets
        # "All" includes alternate frames. A smaller section still counts
        # distinct moments. A settled finite selection already did that.
        # Front page photos stay in every section after its own selection.
        def cut(photos):
            kept = photos[:limit] if count else _limit_moments(photos, limit)
            return _with_always(kept, photos, always)
        return [{**b, "photos": cut(b["photos"])} for b in buckets]

    entries = limited(checklist_limit) if options["include_life_list"] else []
    checklist = _selected_checklist(db, entries, checklist_limit, query)
    if not options["include_highlights"]:
        buckets, other = [], []
    elif gallery_limit != count:
        buckets = limited(gallery_limit)
    # Publish only the public card fields. Notes, alternate IDs, detector
    # evidence and the local paths behind a photo belong to the catalog.
    gallery = {
        "buckets": [{
            "species": b["species"], "taxon_id": tid,
            "is_accepted": all(p["has_accepted_species"] for p in b["photos"]),
            "photos": [_compact_life_list_photo(p) for p in b["photos"]],
            "photo_count": len(b["photos"]), "loaded_count": len(b["photos"]), "has_more": False,
        } for b, tid in zip(buckets, _bucket_taxon_ids(db, buckets), strict=True)],
        "unidentified": {"photo_count": len(other), "photos": [_compact_life_list_photo(p) for p in other],
                         "loaded_count": len(other), "has_more": False},
        "meta": {"limit_per_bucket": gallery_limit, "selection": preset},
    }
    return checklist, gallery
