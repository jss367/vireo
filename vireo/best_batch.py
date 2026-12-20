"""Best Batch: find the burst around one photo and rank it.

``best_batch_scope`` locates a likely camera burst around a seed photo
(same-folder filename sequence, bounded by capture time, with a
capture-time fallback) and ``build_best_batch_response`` scores it with the
pipeline's selected-batch review and shapes the ``/api/photos/<id>/best-batch``
payload.
"""

import os
import re
from datetime import datetime

from keep_safety import review_ranked_response
from scoring import scored_focus_basis
from subject_readiness import analysis_reason_text

DEFAULT_BEST_BATCH_MAX_PHOTOS = 120


def _filename_sequence_key(filename):
    """Return (prefix, number, width, ext) for names like DSC_3069.NEF."""
    stem, ext = os.path.splitext(filename or "")
    match = re.match(r"^(.*?)(\d+)$", stem)
    if not match:
        return None
    digits = match.group(2)
    return (match.group(1), int(digits), len(digits), ext.lower())


def _parse_capture_timestamp(value):
    if value is None or isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None


def _time_gap_seconds(a, b):
    ta = _parse_capture_timestamp(a)
    tb = _parse_capture_timestamp(b)
    if ta is None or tb is None:
        return None
    try:
        return abs((ta - tb).total_seconds())
    except TypeError:
        return None


def _filename_sequence_batch(
    db, folder_id, seed_photo_id, seed_key, seed_ext, max_sequence_gap, time_ok,
):
    """The run of same-folder sequence numbers around the seed, or None.

    ``time_ok(left, right)`` bounds each step by capture time.
    """
    prefix, _, width, _ = seed_key
    rows = db.photos.best_batch_sequence_rows(folder_id, prefix)
    seq_rows = []
    for row in rows:
        key = _filename_sequence_key(row["filename"])
        row_ext = (row["extension"] or os.path.splitext(row["filename"])[1]).lower()
        if (
            key
            and key[0] == prefix
            and key[2] == width
            and row_ext == seed_ext
        ):
            seq_rows.append((key[1], row))
    seq_rows.sort(key=lambda item: (item[0], item[1]["filename"], item[1]["id"]))
    seed_idx = next(
        (i for i, (_, row) in enumerate(seq_rows) if row["id"] == seed_photo_id),
        None,
    )
    if seed_idx is not None:
        left = seed_idx
        while left > 0:
            prev_num, prev_row = seq_rows[left - 1]
            curr_num, curr_row = seq_rows[left]
            if curr_num - prev_num > max_sequence_gap or not time_ok(prev_row, curr_row):
                break
            left -= 1
        right = seed_idx
        while right < len(seq_rows) - 1:
            curr_num, curr_row = seq_rows[right]
            next_num, next_row = seq_rows[right + 1]
            if next_num - curr_num > max_sequence_gap or not time_ok(curr_row, next_row):
                break
            right += 1
        batch = [row for _, row in seq_rows[left:right + 1]]
        if len(batch) >= 2:
            return batch
    return None


def limit_batch_rows(rows, seed_photo_id, max_photos: int | None = DEFAULT_BEST_BATCH_MAX_PHOTOS):
    """The exact seed-centered evidence window shared by folder and photo APIs."""
    if max_photos is None or len(rows) <= max_photos:
        return rows
    seed_idx = next(
        (i for i, row in enumerate(rows) if row["id"] == seed_photo_id),
        len(rows) // 2,
    )
    half = max_photos // 2
    start = max(0, seed_idx - half)
    end = min(len(rows), start + max_photos)
    start = max(0, end - max_photos)
    return rows[start:end]


def best_batch_scope(db, seed_photo_id, max_gap_seconds=8.0, max_sequence_gap=2,
                     max_photos: int | None = DEFAULT_BEST_BATCH_MAX_PHOTOS):
    """Find a likely burst/batch around one seed photo.

    The first pass follows same-folder filename sequence numbers, which matches
    camera batches such as DSC_3069...DSC_3133. Capture time is used as a
    boundary when available. If a filename has no trailing number, fall back to
    neighboring capture-time rows in the folder. Set max_photos=None to
    get the entire chain before choosing a comparison window.
    """
    seed = db.photos.get(seed_photo_id, verify_workspace=True)
    if not seed:
        return None, "Photo not found"

    folder_id = seed["folder_id"]
    seed_key = _filename_sequence_key(seed["filename"])
    seed_ext = (seed["extension"] or os.path.splitext(seed["filename"])[1]).lower()
    db.require_workspace_id()

    def _time_ok(left, right, require_timestamps=False):
        gap = _time_gap_seconds(left["timestamp"], right["timestamp"])
        if gap is None:
            return not require_timestamps
        return gap <= max_gap_seconds

    if seed_key:
        batch = _filename_sequence_batch(
            db, folder_id, seed_photo_id, seed_key, seed_ext,
            max_sequence_gap, _time_ok,
        )
        if batch is not None:
            return limit_batch_rows(batch, seed_photo_id, max_photos), "filename_sequence"

    rows = db.photos.best_batch_folder_rows(folder_id)
    seed_idx = next((i for i, row in enumerate(rows) if row["id"] == seed_photo_id), None)
    if seed_idx is None:
        return None, "Photo not found"
    left = seed_idx
    while (
        left > 0
        and _time_ok(rows[left - 1], rows[left], require_timestamps=True)
    ):
        left -= 1
    right = seed_idx
    while (
        right < len(rows) - 1
        and _time_ok(rows[right], rows[right + 1], require_timestamps=True)
    ):
        right += 1
    batch = rows[left:right + 1]
    if len(batch) < 2:
        return None, "No neighboring batch photos found"
    return limit_batch_rows(batch, seed_photo_id, max_photos), "capture_time"


def _quality_ranks(photos):
    """Rank each measure once per comparison, preserving input order for ties."""
    ranks = {}
    for key in ("quality_composite", "eye_focus_score", "focus_score", "exposure_score"):
        measured = [p for p in photos if p.get(key) is not None]
        measured.sort(key=lambda p: p[key], reverse=True)
        # Only the top three can contribute to a card's reasons.
        ranks[key] = {photo["id"]: rank for rank, photo in enumerate(measured[:3], start=1)}
    return ranks


def _best_batch_reasons(photo, ranks, is_best=False):
    reasons = []
    if photo.get("selection_eligible") is False:
        return [analysis_reason_text(reason, photo) for reason in photo.get("analysis_reasons", [])]
    reject_reasons = photo.get("reject_reasons") or []
    if reject_reasons:
        return [str(r).replace("_", " ") for r in reject_reasons[:3]]

    q_rank = ranks["quality_composite"].get(photo["id"])
    focus_key = "eye_focus_score" if photo.get("eye_focus_score") is not None else "focus_score"
    focus_rank = ranks[focus_key].get(photo["id"])
    exposure_rank = ranks["exposure_score"].get(photo["id"])

    if q_rank == 1:
        reasons.append("highest overall quality")
    elif q_rank is not None and q_rank <= 3:
        reasons.append(f"quality rank #{q_rank}")
    if focus_rank == 1:
        reasons.append("highest relative eye focus" if focus_key == "eye_focus_score" else "highest relative subject focus")
    elif focus_rank is not None and focus_rank <= 3:
        reasons.append(f"focus rank #{focus_rank}")
    if exposure_rank == 1 and photo.get("exposure_score", 0) >= 0.7:
        reasons.append("cleanest exposure")
    if photo.get("crop_complete") is not None and photo.get("crop_complete") >= 0.9:
        reasons.append("full subject in frame")
    if is_best and not reasons:
        reasons.append("best available score in this batch")
    if not reasons:
        reasons.append("relative comparison candidate")
    return reasons[:4]


@review_ranked_response
def build_best_batch_response(db, seed_photo_id, rows, *, comparison=None,
                              effective_cfg=None, rescue_sequences=None):
    import config as cfg
    from pipeline import (
        load_photo_features,
        run_selected_batch_review,
        serialize_results,
    )

    if effective_cfg is None:
        effective_cfg = db.get_effective_config(cfg.load())
    photo_ids = [row["id"] for row in rows]
    loaded = load_photo_features(db, config=effective_cfg, photo_ids=photo_ids,
                                 effective_config=effective_cfg, rescue_sequences=rescue_sequences)
    by_id = {p["id"]: p for p in loaded}
    photos = [by_id[pid] for pid in photo_ids if pid in by_id]
    if comparison is not None:
        from subject_ranking import build_subject_comparison
        photos = [by_id.get(row["id"], dict(row)) for row in rows]
        return build_subject_comparison(db, seed_photo_id, photos, comparison, effective_cfg), None
    if len(photos) < 2:
        return None, "At least two batch photos with pipeline features are required"
    if not any(
        p.get("mask_path")
        or p.get("subject_tenengrad") is not None
        or p.get("eye_tenengrad") is not None
        for p in photos
    ):
        return None, "Run the pipeline on these photos before using Best Batch"

    results = serialize_results(run_selected_batch_review(photos, config=effective_cfg))
    result_photos = results.get("photos", [])
    if len(result_photos) < 2:
        return None, "Could not score this batch"

    ranked = sorted(
        [p for p in result_photos if p.get("selection_eligible")],
        key=lambda p: (
            p.get("label") != "REJECT",
            p.get("quality_composite") if p.get("quality_composite") is not None else -1,
            p.get("focus_score") if p.get("focus_score") is not None else -1,
        ),
        reverse=True,
    )
    if not ranked:
        return None, "Complete subject analysis on at least one photo before using Best Batch"
    best = ranked[0]
    alternate_ids = [p["id"] for p in ranked[1:5] if p.get("label") != "REJECT"]
    reject_ids = [p["id"] for p in ranked if p["id"] != best["id"]]
    sequence_keys = [_filename_sequence_key(p.get("filename")) for p in result_photos]
    sequence_nums = [key[1] for key in sequence_keys if key]

    ranks = _quality_ranks(result_photos)
    cards = [_best_batch_card(photo, ranks, best["id"], alternate_ids, idx)
             for idx, photo in enumerate(ranked, start=1)]
    cards.extend(_best_batch_card(photo, ranks, best["id"], alternate_ids, None)
                 for photo in result_photos if not photo.get("selection_eligible"))

    from primary_comparison import primary_owner
    masks = db.masks_features.active_measurements(photo_ids)
    for card in cards:
        source = by_id[card["id"]]
        mask = masks.get(card["id"])
        card["evidence_owner"] = (primary_owner(mask, source.get("subjects", []))
                                  if mask and mask["path"] == source.get("mask_path") else None)

    best_reasons = _best_batch_reasons(best, ranks, is_best=True)
    return {
        "seed_photo_id": seed_photo_id,
        "photo_ids": photo_ids,
        "count": len(photo_ids),
        "sequence_range": (
            [min(sequence_nums), max(sequence_nums)] if sequence_nums else None
        ),
        "best_photo_id": best["id"],
        "best_filename": best.get("filename"),
        "best_reasons": best_reasons,
        "summary": results.get("summary", {}),
        "focus_cohorts": results["encounters"][0].get("focus_cohorts", {}),
        "cards": cards,
        "alternate_ids": alternate_ids,
        "suggested_reject_ids": reject_ids,
    }, None


def _best_batch_card(photo, ranks, best_id, alternate_ids, rank):
    """Keep unavailable frames visible as unranked manual-review cards."""
    if not photo.get("selection_eligible"):
        role = "review"
    elif photo["id"] == best_id:
        role = "best"
    elif photo["id"] in alternate_ids:
        role = "alternate"
    else:
        role = "reject"
    return {
        "id": photo["id"],
        "filename": photo.get("filename"),
        "width": photo.get("width"),
        "height": photo.get("height"),
        "rank": rank,
        "role": role,
        "label": photo.get("label"),
        "quality": photo.get("quality_composite"),
        "quality_pct": (
            round(photo["quality_composite"] * 100)
            if photo.get("quality_composite") is not None else None
        ),
        "focus": photo.get("eye_focus_score", photo.get("focus_score")),
        "focus_basis": scored_focus_basis(photo),
        "focus_evidence": photo.get("focus_evidence"),
        "sharpness": photo.get("subject_tenengrad"),
        "subject_detail": photo.get("subject_detail"),
        "eye_x": photo.get("eye_x"),
        "eye_y": photo.get("eye_y"),
        "eye_conf": photo.get("eye_conf"),
        "eye_tenengrad": photo.get("eye_tenengrad"),
        "exposure": photo.get("exposure_score"),
        "crop_complete": photo.get("crop_complete"),
        "subject_size": photo.get("subject_size"),
        "reject_reasons": list(photo.get("reject_reasons") or []),
        "selection_eligible": photo.get("selection_eligible", False),
        "analysis_status": photo.get("analysis_status"),
        "analysis_reasons": photo.get("analysis_reasons", []),
        "flag": photo.get("flag") or "none",
        "flag_confirmation_status": photo.get("flag_confirmation_status", "unverified"),
        "rating": photo.get("rating"),
        "reasons": _best_batch_reasons(photo, ranks, is_best=photo["id"] == best_id),
    }
