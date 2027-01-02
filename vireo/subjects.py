"""Cached, non-destructive analysis and primary selection for retained animals.

Subject scores compare boxes in the same image; they are not the encounter
percentile scores used by culling. Suggestions never modify an edit recipe.
"""
import hashlib
import json
import logging
import math
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from functools import partial
from typing import NamedTuple

import nearby_species
import numpy as np
from focus_point import FocusMatch
from repositories.location_picks import picks_in_force
from retained_regions import clears_floor
from services import detection_store
from species_memberships import detector_covers_frame

ANALYSIS_VERSION = 4
REVIEWER_MODEL = "reviewer-selected"
_BURST_REFRESH = ThreadPoolExecutor(max_workers=1, thread_name_prefix="burst-subject-refresh")


def retained(db, photo_id, min_conf=None, *, detector_model=None):
    """A photo's animal regions under its floor, the primary subject first.

    ``detector_model`` narrows the detector's boxes to one model (weak rescue
    lowers the floor for that model only); a reviewer's region stays retained.
    """
    detections = (dict(d) for d in detection_store.get_detections(db, photo_id, min_conf=min_conf))
    return [d for d in detections
            if d.get("category", "animal") == "animal" and d.get("detector_model") != "full-image"
            and (detector_model is None or d.get("detector_model") in (detector_model, REVIEWER_MODEL))]


class _Policy(NamedTuple):
    """The confidence floor a photo's subjects are read under, and the one
    detector that floor narrows the boxes to (None for every detector)."""

    min_conf: float | None
    detector_model: str | None

    def retained(self, db, photo_id):
        return retained(db, photo_id, self.min_conf, detector_model=self.detector_model)

    def sync(self, db, photo_id, *, analysis_image=None):
        sync_primary(db, photo_id, min_conf=self.min_conf, detector_model=self.detector_model,
                     analysis_image=analysis_image)


def suggested_crop(detection, padding=0.15):
    x, y, w, h = (float(detection[f"box_{k}"]) for k in "xywh")
    left, top = max(0, x - w * padding), max(0, y - h * padding)
    right, bottom = min(1, x + w * (1 + padding)), min(1, y + h * (1 + padding))
    if not all(math.isfinite(v) for v in (left, top, right, bottom)) or right <= left or bottom <= top:
        raise ValueError("Invalid subject box")
    return {"x": left, "y": top, "w": right - left, "h": bottom - top}


def analyze_image(image, detections):
    """Decode once, measure every box in the same coordinate space/resolution."""
    from scipy.ndimage import sobel
    from scoring import exposure_score

    rgb = np.asarray(image.convert("RGB"), dtype=np.float64) / 255
    gray = np.asarray(image.convert("L"), dtype=np.float64)
    gradients = sobel(gray, axis=0) ** 2 + sobel(gray, axis=1) ** 2
    linear = np.where(rgb <= 0.04045, rgb / 12.92, ((rgb + 0.055) / 1.055) ** 2.4)
    luminance = linear @ np.array([0.2126, 0.7152, 0.0722])
    height, width = gray.shape
    results = []
    for detection in detections:
        crop = suggested_crop(detection)
        x, y, w, h = (float(detection[f"box_{k}"]) for k in "xywh")
        left, top = max(0, int(x * width)), max(0, int(y * height))
        right, bottom = min(width, math.ceil((x + w) * width)), min(height, math.ceil((y + h) * height))
        if right <= left or bottom <= top:
            continue
        pixels = gray[top:bottom, left:right]
        sharpness = float(gradients[top:bottom, left:right].mean())
        high, low, median = float((pixels > 250).mean()), float((pixels < 5).mean()), float(np.median(pixels))
        area = (right - left) * (bottom - top) / (width * height)
        # Absolute measures avoid changing a subject's score when a sibling
        # detection is removed. This score is intentionally independent of
        # detector/classifier confidence and suggested exposure correction.
        focus = min(1, math.log1p(sharpness) / 12)
        visibility = 0.5 if min(x, y, 1 - x - w, 1 - y - h) <= 0.005 else 1
        score = 0.55 * focus + 0.25 * exposure_score(high, low, median) + 0.1 * min(1, math.sqrt(area) * 2) + 0.1 * visibility
        subject_luma = float(np.median(luminance[top:bottom, left:right]))
        ev = float(np.clip(math.log2(0.18 / max(subject_luma, 0.001)), -2, 2))
        # Protect bright pixels within the chosen subject when lifting it.
        if ev > 0:
            bright = float(np.quantile(linear[top:bottom, left:right], 0.99))
            ev = min(ev, max(0, math.log2(0.98 / max(bright, 0.001))))
        results.append({
            "detection_id": detection["id"], "crop": crop,
            "quality_score": round(score, 4), "exposure_ev": round(ev, 2),
            "features": {"subject_sharpness": sharpness, "subject_size": area,
                         "subject_clip_high": high, "subject_clip_low": low,
                         "subject_y_median": median},
        })
    return results


def analyze_photo(db, photo_id, image_path, *, min_conf=None, force=False, checkpoint=None, detection_id=None,
                  validate_publication=None, detector_model=None):
    """Backfill on cached detection runs too; failed/offline reads remain retryable.

    ``detector_model`` names the detector whose boxes ``min_conf`` applies to,
    as ``retained`` reads it: a weak-rescue caller passes the rescue floor
    together with the detector that floor was validated for.
    """
    from image_loader import subject_box_image_path
    from pipeline_locks import acquire_photo_mask

    policy = _Policy(min_conf, detector_model)
    detections = policy.retained(db, photo_id)
    if detection_id is not None:
        detections = [d for d in detections if d["id"] == detection_id]
        if not detections:
            raise ValueError("Chosen subject is no longer available")
    if not detections:
        # Migrated catalogs have legacy subject-derived fields on ``photos``
        # without any ``photo_subject_state`` row. Triggering ``sync_primary``
        # only when that row exists would make the cleanup a no-op there,
        # leaving stale mask/quality/DINO/eye state attached to a photo with
        # no detections. Check either signal.
        stale = db.subjects.has_stale_primary_state(photo_id)
        if stale or db.subjects.focus_point(photo_id):
            with acquire_photo_mask(photo_id):
                if checkpoint:
                    checkpoint()
                policy.sync(db, photo_id)
                db.commit_with_retry()
        return 0
    photo = db.photos.get(photo_id, verify_workspace=True)
    folder = db.folders.get(photo["folder_id"]) if photo is not None else None
    if photo is None or folder is None:
        raise ValueError("Original subject frame unavailable; reconnect the original and retry")
    image_path = subject_box_image_path(photo, None, {photo["folder_id"]: folder["path"]})
    from analysis_moves import reading
    with reading(db, photo_id, image_path, verify=True, checkpoint=checkpoint):
        return _analyze_original(db, photo_id, image_path, detections, force, checkpoint, detection_id,
                                 policy, validate_publication)


def _analyze_original(db, photo_id, image_path, detections, force, checkpoint, detection_id,
                      policy, validate_publication):
    from analysis_moves import earlier, validate
    from detection_id import detection_prompt_runtime
    from image_loader import RAW_DECODE_ALIGNED, aligned_source_state, load_image
    from masking import require_aligned_detector_prompt, require_original_reviewer_frame
    from pipeline_locks import acquire_photo_mask
    try:
        source_state = aligned_source_state(image_path)
    except OSError as error:
        raise ValueError("Original subject frame unavailable; reconnect the original and retry") from error
    source_key = hashlib.sha256(json.dumps([source_state.stable(), ANALYSIS_VERSION]).encode()).hexdigest()
    cached = db.subjects.cached_detection_ids(photo_id, source_key)
    for old in earlier(source_state):
        old_key = hashlib.sha256(json.dumps([old.stable(), ANALYSIS_VERSION]).encode()).hexdigest()
        cached.update(db.subjects.cached_detection_ids(photo_id, old_key))
    pending = [d for d in detections if force or d["id"] not in cached]
    if not pending and detection_id is None:
        for detection in detections:
            require_original_reviewer_frame(image_path, detection_prompt_runtime(detection), detector_model=detection.get("detector_model"))
        with acquire_photo_mask(photo_id):
            if checkpoint:
                checkpoint()
            policy.sync(db, photo_id)
            db.commit_with_retry()
        return 0
    image = load_image(image_path, max_size=1024, raw_decode=RAW_DECODE_ALIGNED)
    if image is None:
        raise ValueError("Could not load photo for subject analysis")
    with closing(image):
        for detection in detections:
            require_aligned_detector_prompt(image, detection_prompt_runtime(detection), detector_model=detection.get("detector_model"))
        results = analyze_image(image, pending) if pending else []
        with acquire_photo_mask(photo_id):
            if checkpoint:
                checkpoint()
            validate(db, photo_id)
            with db.transaction(immediate=True):
                if db.photos.get(photo_id, verify_workspace=True) is None:
                    raise ValueError("Photo is no longer visible in this library")
                validate(db, photo_id, mapping_only=True)
                if validate_publication:
                    validate_publication()
                results = _current_analysis_results(db, photo_id, pending or detections, results, detection_id, policy)
                db.subjects.save_analyses(source_key, results)
                policy.sync(db, photo_id, analysis_image=image)
    return len(results)


def _current_analysis_results(db, photo_id, pending, results, detection_id, policy):
    """Recheck every measured box under the publication writer transaction."""
    current = {d["id"]: d for d in policy.retained(db, photo_id)}
    # IDs quantize coordinates: both scoped and unscoped work must compare
    # the exact geometry, including edits that retain the same detection ID.
    valid = {d["id"] for d in pending if d["id"] in current
             and current[d["id"]].get("runtime_fingerprint") == d.get("runtime_fingerprint")
             and current[d["id"]].get("frame_id") == d.get("frame_id")
             and all(current[d["id"]]["box_" + k] == d["box_" + k] for k in "xywh")}
    if detection_id is not None and detection_id not in valid:
        raise ValueError("Chosen subject changed during analysis; select it again")
    return [r for r in results if r["detection_id"] in valid]


def _box(detection):
    return {k: detection["box_" + k] for k in "xywh"}


def _burst_overlap(previous, detection):
    from encounter_continuity import _overlap
    return _overlap(_box(previous), _box(detection))


BURST_SUBJECT_MIN_IOU = 0.35


def _refresh_focus(db, photo_id):
    """Refresh image evidence independently of the caller's model or confidence floor."""
    # Take the writer lock before reading the predecessor. A worker that was
    # already analyzing this frame must observe any committed refresh request.
    db.subjects.clear_focus_evidence(photo_id)
    candidates = db.subjects.focus_candidates(photo_id)
    point = db.subjects.focus_point(photo_id)
    previous = db.subjects.previous_burst_subject(photo_id)
    sharp_id = None
    if point is None:
        measured = sorted((d["sharpness"], d["id"]) for d in candidates
                          if d["category"] == "animal" and d["sharpness"] is not None)
        if len(measured) >= 2 and measured[-1][0] > max(1, measured[-2][0] * 2):
            sharp_id = measured[-1][1]
    rows = []
    for d in candidates:
        af = point.match(_box(d)) if point else 0
        continuity = bool(previous and _burst_overlap(previous, d) >= BURST_SUBJECT_MIN_IOU)
        if af or sharp_id == d["id"] or continuity:
            rows.append((d["id"], af, sharp_id == d["id"], continuity))
    db.subjects.insert_focus_evidence(rows)


def selection_evidence(db, photo_id, detections):
    point = db.subjects.focus_point(photo_id)
    focused = [d for d in detections if point and point.match(_box(d)) == FocusMatch.CENTER]
    missed = bool(point and all(detector_covers_frame(d) for d in focused))
    previous = db.subjects.previous_burst_subject(photo_id, workspace_id=db.catalog_key)
    switched = bool(previous and detections and _burst_overlap(previous, detections[0]) < BURST_SUBJECT_MIN_IOU)
    reason = ""
    if detections:
        first = detections[0]["id"]
        choice = db.subjects.choice(photo_id)
        if choice and first == choice["detection_id"]:
            reason = "Your choice"
        elif len(detections) == 1:
            reason = "Only retained animal"
        else:
            # The list is retained at some floor, so no region below its faintest one was in play.
            floor = min((d["detector_confidence"] for d in detections if not d["kept_subject"]), default=None)
            reason = db.subjects.primary_reason(first, detections[1]["id"], floor=floor)
    explanation = ("Primary subject: " + reason + ".") if reason else ""
    if missed and focused:
        explanation += " Only a region covering nearly the whole photo contains the camera focus point."
    elif missed:
        explanation += " Possible missed subject: no retained animal contains the camera AF point."
    if switched:
        explanation += " Possible subject switch since the previous burst frame."
    return {"primary_reason": reason, "possible_missed_subject": missed, "possible_subject_switch": switched,
            "selection_explanation": explanation.strip()}


def sync_primary(db, photo_id, *, min_conf=None, detector_model=None, analysis_image=None):
    """Project primary quality; clear stale subject-dependent outputs on a switch.

    Mask snapshots referenced by manual edits are immutable and untouched.
    Existing photo_masks remain cached, and prompt matching decides reuse.
    When analysis supplies its decoded image, validate the winning box
    against that frame before copying its measurements onto the photo.
    """
    changed = _project_primary(db, photo_id, min_conf, detector_model, analysis_image=analysis_image)
    if changed:
        _refresh_successors(db, photo_id)


def delete_detections_by_ids(db, detection_ids):
    """Delete detection rows and re-pick the primary subject of each photo they were on.

    Predictions go with their detection through the foreign key. Reclassify
    calls this to purge only the stale rows of photos it has just
    re-detected, leaving the rows of models outside the current run alone.
    """
    if not detection_ids:
        return
    # One unit: the delete and the primary-subject resync land together.
    with db.transaction():
        for photo_id in db.detections.delete_by_ids(detection_ids):
            sync_primary(db, photo_id)


def _refresh_successors(db, photo_id):
    from pipeline_locks import acquire_photo_mask

    for successor in db.subjects.following_burst_frames(photo_id):
        state = db.subjects.primary_state(successor)
        if state is None:
            return
        if state["min_conf"] is None:
            # Older catalogs did not record whether this frame used weak rescue.
            # Its own next analysis supplies the policy needed to rerank it.
            db.subjects.defer_primary_refresh(successor)
            return
        lock = acquire_photo_mask(successor)
        if not lock.acquire(blocking=False):
            # The caller holds the SQLite writer lock. Publish the retry marker
            # atomically with its edit; only the worker may wait for this frame.
            db.subjects.defer_primary_refresh(successor)
            if db._db_path != ":memory:":
                job = _BURST_REFRESH.submit(_refresh_when_available, db._db_path, db.catalog_key, successor)
                job.add_done_callback(partial(_log_refresh_failure, successor))
            return
        try:
            changed = _project_primary(db, successor, state["min_conf"], state["detector_model"])
        finally:
            lock.release()
        if not changed:
            return


def _refresh_when_available(db_path, workspace_id, photo_id):
    from db import Database
    from pipeline_locks import acquire_photo_mask

    with acquire_photo_mask(photo_id), Database(db_path, initialize_schema=False) as db:
        db.verify_catalog_key(workspace_id)
        with db.transaction(immediate=True):
            # A rollback, deletion, or the lock holder's own sync may have
            # superseded the request. Re-read the committed policy as well.
            state = db.subjects.primary_state(photo_id)
            if state and state["refresh_pending"]:
                sync_primary(db, photo_id, min_conf=state["min_conf"], detector_model=state["detector_model"])


def _log_refresh_failure(photo_id, job):
    error = job.exception()
    if error:
        logging.getLogger(__name__).error("Failed to refresh burst subject for photo %s", photo_id, exc_info=error)


def _project_primary(db, photo_id, min_conf, detector_model, *, analysis_image=None):
    _refresh_focus(db, photo_id)
    min_conf = detection_store.detector_floor(db, min_conf)
    detections = retained(db, photo_id, min_conf, detector_model=detector_model)
    previous = db.subjects.primary_state(photo_id)
    if not detections:
        db.subjects.clear_primary_features(photo_id)
        db.subjects.clear_primary_state(photo_id)
        return previous is not None
    primary = detections[0]
    analysis = db.subjects.analysis(primary["id"])
    active_mask = db.subjects.active_mask(photo_id)
    mask_matches = active_mask and active_mask["detector_model"] == primary["detector_model"] and all(
        active_mask["prompt_" + k] == primary["box_" + k] for k in "xywh")
    changed = previous and previous["detection_id"] != primary["id"]
    if changed or (active_mask and not mask_matches):
        db.subjects.clear_primary_features(photo_id)
    if analysis:
        if analysis_image is not None:
            from detection_id import detection_prompt_runtime
            from masking import require_aligned_detector_prompt

            # A scoped analysis can refresh a different primary from cached measurements.
            require_aligned_detector_prompt(analysis_image, detection_prompt_runtime(primary),
                                            detector_model=primary["detector_model"])
        features = json.loads(analysis["features"])
        db.subjects.set_primary_quality(photo_id, analysis["quality_score"], features["subject_sharpness"])
        if changed or not mask_matches:
            db.subjects.set_primary_box_features(photo_id, features)
    db.subjects.set_primary_state(photo_id, primary["id"], min_conf, detector_model)
    return previous is None or changed


def resync_after_classification(db, photo_ids, min_conf):
    """Re-project the primary when several regions remain or the previous
    primary was a part of the one remaining animal.

    ``primary_order_sql`` ranks regions by their newest classifier match,
    and detection-time analysis syncs before classification writes those
    scores, so a classification can move a photo's primary to another
    region. ``sync_primary`` then clears the outputs measured on the old
    region and projects the new one's quality.
    """
    from pipeline_locks import acquire_photo_mask
    by_photo = detection_store.get_detections_for_photos(db, photo_ids, min_conf=min_conf)
    grouped = db.subjects.grouped_primary_ids(by_photo)
    for photo_id in db.subjects.capture_order(by_photo):
        regions = by_photo[photo_id]
        if photo_id not in grouped and sum(d.get("detector_model") != "full-image" for d in regions) < 2:
            continue
        with acquire_photo_mask(photo_id):
            sync_primary(db, photo_id, min_conf=min_conf)
            db.commit_with_retry()


def selectable(db, photo_id, detection_id, candidates):
    """A user can override automatic grouping but never rejection or the floor."""
    if type(detection_id) is not int:
        return False
    return any(d["id"] == detection_id for d in candidates) or any(
        d["id"] == detection_id and d["part_of"] is not None
        for d in detection_store.get_detections(db, photo_id, include_parts=True)
    )


def select_primary(db, photo_id, detection_id):
    if detection_id is not None:
        if isinstance(detection_id, bool) or not isinstance(detection_id, int):
            raise ValueError("detection_id must be an integer or null for automatic selection")
        if not selectable(db, photo_id, detection_id, retained(db, photo_id)):
            raise ValueError("Choose a retained animal detection from this photo")
    sync_primary(db, photo_id)
    if detection_id is None:
        db.subjects.clear_choice(photo_id)
    else:
        # No detection FK: content-addressed identities survive clear/recreate
        # during reprocessing. A temporarily missing choice remains remembered.
        db.subjects.set_choice(photo_id, detection_id)
    sync_primary(db, photo_id)
    db.commit_with_retry()


def _region_inventory(photo, regions, retained_ids):
    """Bind browser-local observations to the source and exact region inventory."""
    extra = []
    evidence = []
    for region in regions:
        if region["detector_model"] == "full-image":
            continue
        region = dict(region)
        reason = None
        if region["subject_verdict"]:
            reason = "Catalog verdict: background"
        elif region["category"] != "animal":
            reason = f"Detector category: {region['category']}"
        elif region.get("part_of") is not None:
            reason = "Likely part of a larger detected animal"
        elif region["id"] not in retained_ids:
            reason = "Below detector confidence threshold"
        if reason:
            extra.append(dict(region, inspection_reason=reason))
        evidence.append((region["id"], region["frame_id"], region["runtime_fingerprint"],
                         region["created_at"], _box(region), region["detector_confidence"], reason))
    source = [photo[key] for key in ("file_hash", "file_size", "file_mtime", "width", "height")]
    generation = hashlib.sha256(json.dumps([source, sorted(evidence)]).encode()).hexdigest()
    return generation, extra


def inspection_candidates(db, photo, regions, retained_ids):
    generation, extra = _region_inventory(photo, regions, retained_ids)
    previous_source = db.subjects.visible_burst_source(photo["id"], db.catalog_key)
    previous_id = previous_source["id"] if previous_source is not None else None
    previous_generation = None
    previous = []
    primary_id = None
    if previous_id:
        previous = detection_store.get_detections(db, previous_id, min_conf=0, include_rejected=True, include_parts=True)
        previous_retained = retained(db, previous_id)
        primary_id = previous_retained[0]["id"] if previous_retained else None
        previous_generation, _ = _region_inventory(previous_source, previous, {d["id"] for d in previous_retained})
    return {"generation": generation, "additional": extra, "previous_photo_id": previous_id,
            "previous_generation": previous_generation, "previous_primary": primary_id, "min_overlap": BURST_SUBJECT_MIN_IOU,
            "previous_regions": [{"id": r["id"], **_box(r)} for r in previous if r["detector_model"] != "full-image"]}


def visible_payload(db, photo_id, *, coverage=False):
    with db.transaction(join=True):
        db.hold_read_snapshot()
        source = db.subjects.visible_inspection_source(db.catalog_key, photo_id)
        if source is None:
            return None
        return _subject_payload(db, photo_id, source if coverage else None)


def payload(db, photo_id):
    with db.transaction(join=True):
        db.hold_read_snapshot()
        return _subject_payload(db, photo_id, None)


def _subject_payload(db, photo_id, inspection_photo):
    detections = retained(db, photo_id)
    choice = db.subjects.choice(photo_id)
    analyses = db.subjects.analyses_for_photo(photo_id)
    import config as cfg
    effective = db.get_effective_config(cfg.load())
    floor = effective.get("classifier_confidence", 0)
    predictions = db.subjects.visible_predictions(db.catalog_key, photo_id, floor)
    grouped = {}
    for prediction in predictions:
        grouped.setdefault(prediction["detection_id"], []).append(dict(prediction))
    _lead_with_location_picks(db, photo_id, effective, grouped)
    kept = db.candidate_subjects.evidence(d["id"] for d in detections)
    for detection in detections:
        analysis = analyses.get(detection["id"])
        # The detector's own label for a person/vehicle region kept as an
        # animal subject (``classify_job.candidate_subjects``), else None.
        check = kept.get(detection["id"])
        detection["detector_category"] = check["detector_category"] if check and check["promoted"] else None
        detection["kept_by"] = kept_by(check)
        if check and check["promoted"] and check["faint_score"] is not None:
            detection["detector_category"] = None
            detection["faint_reason"] = faint_reason(detection, check, cfg.config_value(effective, "detector_confidence"))
        detection["analysis"] = ({"crop": json.loads(analysis["crop"]),
            "quality_score": analysis["quality_score"], "exposure_ev": analysis["exposure_ev"],
            "basis": "detection_box", "source_key": analysis["source_key"]} if analysis else None)
        detection["evidence_basis"] = "reviewer_box" if detection["detector_model"] == REVIEWER_MODEL else "detector_box"
        if detection["detector_model"] == REVIEWER_MODEL:
            detection["revision"] = reviewer_revision(detection)
        detection["predictions"] = grouped.get(detection["id"], [])
        detection["is_primary"] = detection is detections[0]
    primary_id = detections[0]["id"] if detections else None
    rejected = []
    for row in db.subjects.rejected_regions(photo_id):
        region = dict(row)
        if region["detector_model"] == REVIEWER_MODEL:
            region["revision"] = reviewer_revision(region)
        region["predictions"] = grouped.get(region["id"], [])
        rejected.append(region)
    regions = detection_store.get_detections(db, photo_id, min_conf=0, include_parts=True,
                                              include_rejected=inspection_photo is not None)
    detector_floor = cfg.config_value(effective, "detector_confidence")
    parts = [{"id": r["id"], "part_of": r["part_of"]} for r in regions
             if r["part_of"] is not None and clears_floor(r, detector_floor, include_parts=True)]
    full_image_ids = {d["id"] for d in regions
                      if d["detector_model"] == "full-image" and not d["subject_verdict"]}
    return {"photo_id": photo_id, "workspace_id": db.catalog_key, "subjects": detections,
            "full_image_predictions": [p for did in full_image_ids for p in grouped.get(did, [])],
            "probable_parts": parts, "primary_detection_id": primary_id,
            **selection_evidence(db, photo_id, detections),
            **({"inspection": inspection_candidates(db, inspection_photo, regions, {d["id"] for d in detections})}
               if inspection_photo is not None else {}),
            "selection": "manual" if choice else "automatic",
            "choice_unavailable": bool(choice and choice["detection_id"] != primary_id),
            # Regions the user rejected as background: not retained, shown
            # with their crops so the rejection is visible and reversible.
            "rejected": rejected,
            "person_vehicle_regions": _person_vehicle_regions(
                db, photo_id, cfg.config_value(effective, "detector_confidence"))}


def faint_reason(region, check, floor):
    """Explain a classifier keep without implying the detector score changed."""
    if not check or not check["promoted"] or check["faint_score"] is None:
        return None
    confidence = region["detector_confidence"]
    below = f", below the {floor:.2f} threshold" if confidence < floor else ""
    return (f"Detector confidence {confidence:.2f}{below}. Kept because "
            f"{check['classifier_model']} identified {check['top_species']} ({check['faint_score']:.2f}).")


def _lead_with_location_picks(db, photo_id, effective, grouped):
    """Put the guess a location pick chose first in its region's list, and say so.

    The caption shows a region's first prediction, so with a pick in force
    (``repositories.location_picks``) it names the species Highlights does.
    The chosen prediction carries ``location_pick``, the sentence naming the
    higher-scored guess it is shown in place of. A pick whose guess the
    panel's score floor hides changes nothing here.
    """
    if not picks_in_force(effective):
        return
    for pick in db.location_picks.for_photo(db.catalog_key, photo_id):
        predictions = grouped.get(pick["detection_id"], [])
        chosen = next((p for p in predictions if p["id"] == pick["prediction_id"]), None)
        if chosen is None:
            continue
        predictions.remove(chosen)
        predictions.insert(0, chosen)
        chosen["location_pick"] = nearby_species.explain_pick(
            nearby_species.PickGuess(pick["species"], pick["model"], pick["confidence"] or 0.0),
            nearby_species.PickGuess(
                pick["displaced_species"], pick["displaced_model"], pick["displaced_confidence"] or 0.0,
            ),
        )


def kept_by(check):
    """Who keeps a person/vehicle region as an animal: the reviewer, a classifier, or None."""
    from repositories.candidate_subjects import REVIEWER_CHECK

    if not check or not check["promoted"]:
        return None
    return "reviewer" if check["classifier_model"] == REVIEWER_CHECK else "classifier"


def _person_vehicle_regions(db, photo_id, floor):
    """Regions at or above ``floor`` the detector labeled person or vehicle and nothing kept.

    Not subjects. The panel lists them so a reviewer can say one holds an
    animal (``services.subject_verdicts``); ``checked_by`` names the
    classifier that examined the region and recognized no animal, else None.
    """
    return [{"id": row["id"], **_box(row), "category": row["category"],
             "detector_confidence": row["detector_confidence"],
             "checked_by": row["classifier_model"]}
            for row in db.candidate_subjects.unkept_regions(photo_id, floor)]


def search_state(db, photo_id):
    """Bind proposed additions to the displayed choice, regions and rejected boxes."""
    choice = db.subjects.choice(photo_id)
    rows = detection_store.get_detections(db, photo_id, 0, include_rejected=True)
    state = [db.catalog_key, photo_id, choice["detection_id"] if choice else None,
             [d["id"] for d in retained(db, photo_id)], sorted(reviewer_revision(d) for d in rows)]
    return hashlib.sha256(json.dumps(state).encode()).hexdigest()


def reviewer_revision(row):
    """Input token for an optimistic edit to this reviewer region."""
    values = [row[key] for key in ("id", "runtime_fingerprint", "box_x", "box_y", "box_w", "box_h", "subject_verdict")]
    return hashlib.sha256(json.dumps(values).encode()).hexdigest()


def validate_reviewer_box(box):
    if not isinstance(box, dict) or set(box) != set("xywh"):
        raise ValueError("box must contain x, y, w and h")
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in box.values()):
        raise ValueError("Box coordinates must be finite numbers")
    try:
        finite = all(math.isfinite(v) for v in box.values())
    except OverflowError:
        finite = False
    if not finite:
        raise ValueError("Box coordinates must be finite numbers")
    x, y, w, h = (box[k] for k in "xywh")
    if min(x, y) < 0 or min(w, h) <= 0 or x + w > 1 or y + h > 1:
        raise ValueError("Choose a nonempty box inside the source image")


def select_reviewer_box(db, photo_id, box, *, frame_runtime=None):
    """Add and select a reviewer region. Its identity survives subsequent redraws."""
    import secrets

    validate_reviewer_box(box)
    with db.transaction(immediate=True):
        existing = detection_store.get_detections(db, photo_id, 0, REVIEWER_MODEL, include_rejected=True)
        for row in existing:
            if _box(row) == box:
                if row["runtime_fingerprint"] != (frame_runtime or "reviewer-v1") or row["subject_verdict"]:
                    raise ValueError("Edit the existing reviewer region to change this box")
                db.subjects.set_choice(photo_id, row["id"])
                sync_primary(db, photo_id)
                return row["id"]
        region_id = secrets.randbelow(2**52 - 1) + 1
        while db.detections.row(region_id) is not None:
            region_id = secrets.randbelow(2**52 - 1) + 1
        db.detections.insert_reviewer_region(photo_id, region_id, box, frame_runtime or "reviewer-v1", None)
        if db.subjects.primary_state(photo_id) is None:
            db.subjects.clear_primary_features(photo_id)
        db.subjects.set_choice(photo_id, region_id)
        sync_primary(db, photo_id)
    return region_id
