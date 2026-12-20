"""Comparison-local subject resolution and scoring; never writes photographer decisions.

Photo keywords locate candidate photographs. Only detection-scoped confirmations
or an explicit comparison choice identify the animal whose pixels are measured.
"""
import hashlib
import json
import os
from dataclasses import dataclass, field

from species_identity import SpeciesResolver
from subject_readiness import (
    EMPTY_SUBJECT_MASK,
    MASK_OUTLIER_FIELD,
    SEGMENTATION_NO_SUBJECT,
    analysis_reason_text,
)
from subjects import retained


@dataclass(frozen=True)
class SubjectComparison:
    requested_species: str | None = None
    subject_overrides: dict[int, int] = field(default_factory=dict)


def parse_comparison(values):
    enabled = values.get("compare_subjects", False)
    if isinstance(enabled, str) and enabled in {"1", "true", "0", "false"}:
        enabled = enabled in {"1", "true"}
    if not isinstance(enabled, bool):
        raise ValueError("compare_subjects must be a boolean")
    species = values.get("requested_species")
    overrides = values.get("subject_overrides", {})
    if isinstance(overrides, str):
        try:
            overrides = json.loads(overrides)
        except ValueError:
            raise ValueError("subject_overrides must be a photo-id to detection-id object") from None
    if species is not None and (not isinstance(species, str) or not species.strip() or len(species) > 300):
        raise ValueError("requested_species must be a non-empty species name or identity key")
    if isinstance(species, str) and species.strip().startswith("taxon:"):
        _requested_taxon_id(species.strip())
    if not isinstance(overrides, dict):
        raise ValueError("subject_overrides must be a photo-id to detection-id object")
    parsed = {}
    for photo_id, detection_id in overrides.items():
        if not str(photo_id).isdigit() or int(photo_id) <= 0 or isinstance(detection_id, bool) or not isinstance(detection_id, int) or detection_id <= 0:
            raise ValueError("subject_overrides must contain positive integer ids")
        parsed[int(photo_id)] = detection_id
    return SubjectComparison(species.strip() if species else None, parsed) if species or parsed or enabled else None


def _requested_taxon_id(name):
    raw_id = name[6:]
    if not raw_id.isascii() or not raw_id.isdecimal() or not 0 < int(raw_id) < 2**63:
        raise ValueError("taxon id must be a positive signed-64-bit integer")
    return int(raw_id)


def requested_identity(resolver, name):
    if name.startswith("taxon:"):
        return resolver.resolve(name, source={"taxon_id": _requested_taxon_id(name)})
    if name.startswith("scientific:"):
        return resolver.resolve(name[11:], scientific_name=name[11:])
    return resolver.display(name[5:] if name.startswith("name:") else name)


def resolve_subject(db, photo_id, comparison):
    resolver = SpeciesResolver(db=db)
    target = requested_identity(resolver, comparison.requested_species) if comparison.requested_species else None
    from focus_crop import valid_subject_box
    detections = retained(db, photo_id)
    candidates_detections = [d for d in retained(db, photo_id, min_conf=0) if valid_subject_box(d)]
    predictions = db.subjects.visible_predictions(db.require_workspace_id(), photo_id, 0)
    candidates = []
    for detection in candidates_detections:
        rows = [dict(p) for p in predictions if p["detection_id"] == detection["id"]]
        confirmed = {resolver.prediction(p).key for p in rows if p["status"] == "accepted"}
        candidates.append({"detection_id": detection["id"], "detector_confidence": detection["detector_confidence"], "box": {k: detection["box_" + k] for k in "xywh"},
                           "predictions": [{"species": resolver.prediction(p).display_name, "status": p["status"],
                                            "prediction_id": p["id"], "species_key": resolver.prediction(p).key,
                                            "confidence": p["confidence"], "classifier_model": p["classifier_model"],
                                            "labels_fingerprint": p["labels_fingerprint"]} for p in rows],
                           "confirmed_keys": sorted(confirmed)})
    override = comparison.subject_overrides.get(photo_id)
    selected, state = None, "subject_identity_uncertain"
    if override is not None:
        selected = next((d for d in candidates_detections if d["id"] == override), None)
        if selected is None:
            raise ValueError(f"Detection {override} is not a retained animal in photo {photo_id}")
        candidate = next(c for c in candidates if c["detection_id"] == override)
        if target and candidate["confirmed_keys"] and set(candidate["confirmed_keys"]) != {target.key}:
            selected, state = None, "subject_identity_conflict"
        else:
            state = "selected"
    elif target:
        retained_ids = {d["id"] for d in detections}
        automatic = [candidate for candidate in candidates if candidate["detection_id"] in retained_ids]
        matches = [c for c in automatic if c["confirmed_keys"] == [target.key]]
        conflicts = any(target.key in c["confirmed_keys"] and len(c["confirmed_keys"]) > 1 for c in automatic)
        if conflicts:
            state = "subject_identity_conflict"
        elif len(matches) == 1:
            selected = next(d for d in candidates_detections if d["id"] == matches[0]["detection_id"])
            state = "confirmed"
        elif len(matches) > 1:
            state = "multiple_matching_subjects"
    elif detections and valid_subject_box(detections[0]):
        selected, state = detections[0], "primary"
    if selected:
        confirmations = next(c["confirmed_keys"] for c in candidates if c["detection_id"] == selected["id"])
        if len(confirmations) > 1:
            selected, state = None, "subject_identity_conflict"
    if selected:
        selected["prediction_fingerprint"] = hashlib.sha256(json.dumps(
            [dict(p) for p in predictions if p["detection_id"] == selected["id"]], sort_keys=True,
        ).encode()).hexdigest()
    return selected, {"detection_id": selected["id"] if selected else None,
                      "selection": state, "requested_species_key": target.key if target else None,
                      "candidates": candidates}


def source_path(db, photo):
    folder = db.folders.get(photo["folder_id"])
    if folder is None:
        raise FileNotFoundError("Photo folder is unavailable")
    return os.path.join(folder["path"], photo["filename"])


# The generation of the analysis recipe itself, part of every analysis key.
# Raise it when a stored feature starts being measured another way, so the
# generations made before stop matching and the subject is analysed again.
# 2: subject detail is read from the camera's rendering at every subject size.
# 3: reduced/cropped RAW previews demosaic at every subject size.
# 4: always use a full-resolution demosaic before resizing.
# 5: segment and measure the same camera-rendered frame.
# 6: detector boxes and SAM prompts share a verified camera-rendered frame.
# 7: reviewer coordinates are bound to the actual original frame generation.
# 8: retire analyses that may have reused masks across reviewer history frames.
# 9: detector prompts are bound to their actual decoded rendition.
# 10: bind saved mask pixels to the actual decoded source frame.
ANALYSIS_RECIPE_VERSION = 10


def _measurement_settings(pipeline):
    return {k: pipeline.get(k, default) for k, default in (
        ("sam2_variant", "sam2-small"), ("eye_detect_enabled", False),
        ("eye_classifier_conf_gate", .5), ("eye_detection_conf_gate", .5), ("eye_window_k", .08))}


def analysis_key(path, detection, effective_cfg, *, state=None):
    """Bind a generation to exact source, box, model settings, and pixel scale."""
    import keypoints as kp
    from catalog_stamps import EYE_KP_FINGERPRINT_VERSION, EYE_KP_UNUSED_VERSION
    from masking import _sam2_model_dir
    pipeline = effective_cfg.get("pipeline", {})
    eye_version = EYE_KP_FINGERPRINT_VERSION if pipeline.get("eye_detect_enabled", False) else EYE_KP_UNUSED_VERSION
    from image_loader import aligned_source_state
    state = state or aligned_source_state(path)
    weights = []
    for model in ("superanimal-bird", "superanimal-quadruped"):
        for name in ("model.onnx", "config.json"):
            weight = os.path.join(kp.MODELS_DIR, model, name)
            try:
                info = os.stat(weight)
                weights.append((weight, info.st_size, info.st_mtime_ns))
            except FileNotFoundError:
                weights.append((weight, None))
    sam_dir = _sam2_model_dir(pipeline.get("sam2_variant") or "sam2-small")
    for name in ("image_encoder.onnx", "mask_decoder.onnx"):
        weight = os.path.join(sam_dir, name)
        try:
            info = os.stat(weight)
            weights.append((weight, info.st_size, info.st_mtime_ns))
        except FileNotFoundError:
            weights.append((weight, None))
    inputs = [ANALYSIS_RECIPE_VERSION, eye_version, detection.get("prediction_fingerprint"), state.realpath, state.size, state.mtime_ns, state.ctime_ns, state.inode, detection["id"],
              detection["detector_model"], dict(detection).get("runtime_fingerprint"), dict(detection).get("frame_id"), [detection["box_" + k] for k in "xywh"], 1024,
              _measurement_settings(pipeline), weights]
    return hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()


def cached_analysis(db, photo, detection, effective_cfg):
    try:
        from analysis_moves import earlier
        from image_loader import aligned_source_state
        path = source_path(db, photo)
        state = aligned_source_state(path)
        key = analysis_key(path, detection, effective_cfg, state=state)
    except OSError:
        return None, None
    from subject_readiness import usable_selected_analysis
    for generation in (state, *earlier(state)):
        candidate = key if generation is state else analysis_key(path, detection, effective_cfg, state=generation)
        analysis = db.subjects.ranking_analysis(detection["id"], candidate)
        if usable_selected_analysis(analysis):
            return candidate, analysis
    return key, None


def comparison_analysis(db, photo, detection, effective_cfg):
    from analysis_moves import reading
    try:
        path = source_path(db, photo)
    except OSError:
        path = ""
    with reading(db, photo["id"], path):
        return _comparison_analysis(db, photo, detection, effective_cfg)


def _comparison_analysis(db, photo, detection, effective_cfg):
    from detection_id import detection_prompt_runtime, prompt_frame_id
    from primary_comparison import compatible_primary, digest, primary_owner

    key, analysis = cached_analysis(db, photo, detection, effective_cfg)
    if analysis:
        pipeline = effective_cfg.get("pipeline", {})
        owner = {"kind": "selected", "generation": key, "detection_id": detection["id"],
                 "region": {k: detection["box_" + k] for k in "xywh"}, "detector_model": detection["detector_model"],
                 "raster": {"frame_id": prompt_frame_id(detection_prompt_runtime(detection)),
                            **analysis["features"]["analysis"]},
                 "sam_variant": pipeline.get("sam2_variant") or "sam2-small",
                 "recipe": ANALYSIS_RECIPE_VERSION, "settings": _measurement_settings(pipeline)}
        return key, {**analysis, "owner": owner}, {"status": "selected_current", "reason": "Current selected-subject measurements."}
    if key is None:
        return None, None, {"status": "source_unavailable", "reason": "Reconnect the original to check the selected measurements."}
    row = db.masks_features.active_measurements([photo["id"]]).get(photo["id"])
    owner = primary_owner(row, dict(photo).get("subjects", []))
    primary, status, reason = compatible_primary(row, owner, detection, source_path(db, photo),
                                                 effective_cfg, db.masks_features.masks_dir)
    evidence = {"status": status, "reason": reason, "primary_owner": owner}
    if primary:
        return digest([key, primary["owner"]["generation"]]), primary, evidence
    if db.subjects.has_ranking_analysis(detection["id"]):
        evidence.update(selected_cache="stale", reason="The stored selected analysis is stale. " + reason)
    return None, None, evidence


def subject_urls(photo_id, selection, size=512):
    """Pin every subject image to the same detection and analysis generation."""
    detection_id, key = selection.get("detection_id"), selection.get("analysis_key")
    urls = {"preview_url": f"/photos/{photo_id}/preview?size=1920", "thumbnail_url": f"/thumbnails/{photo_id}.jpg",
            "crop_url": None, "focus_crop_url": None, "focus_crop_mask_url": None, "mask_url": None}
    if detection_id:
        urls["crop_url"] = f"/photos/{photo_id}/crop?detection_id={detection_id}"
    if key:
        query = f"detection_id={detection_id}&analysis_key={key}"
        if selection.get("mask_digest"):
            query += f"&mask_digest={selection['mask_digest']}"
        focus = f"/photos/{photo_id}/focus-crop?size={size}&source=original&{query}"
        urls.update(focus_crop_url=focus, focus_crop_mask_url=focus + "&mask=1",
                    mask_url=f"/api/masks/{photo_id}/subject.png?{query}")
    return urls


def mask_review_state(db, photo_id, selection, analysis):
    digest = hashlib.sha256(analysis["mask_png"]).hexdigest() if analysis else None
    verdict, revision = "unreviewed", 0
    history = []
    for row in db.subjects.mask_reviews(photo_id):
        if (row["detection_id"] == selection["detection_id"] and row["source_key"] == selection["analysis_key"]
                and row["mask_digest"] == digest):
            verdict, revision = row["verdict"], row["revision"]
        else:
            history.append({"analysis_key": row["source_key"], "mask_digest": row["mask_digest"],
                            "detection_id": row["detection_id"], "box": json.loads(row["box"]),
                            "verdict": row["verdict"], "url": f"/api/photos/{photo_id}/mask-reviews/{row['id']}.png"})
    return {"verdict": verdict, "revision": revision, "mask_digest": digest, "history": history}


def mask_review_hint(detection, features, candidates):
    box_area = detection["box_w"] * detection["box_h"]
    size = features.get("subject_size")
    if size is not None and size < box_area / 3:
        return "Mask covers little of the selected region. Check for a reed or other obstruction."
    if size is not None and size > 1.2 * box_area:
        return "Mask extends beyond the selected region. Check for background or another animal."
    for candidate in candidates:
        if candidate["detection_id"] == detection["id"]:
            continue
        box = candidate["box"]
        cx, cy = box["x"] + box["w"] / 2, box["y"] + box["h"] / 2
        if (detection["box_x"] <= cx <= detection["box_x"] + detection["box_w"]
                and detection["box_y"] <= cy <= detection["box_y"] + detection["box_h"]):
            return "Another subject center falls inside this region. Check for a merged mask."
    return None


def comparison_frames(db, photos, comparison, effective_cfg):
    unknown = set(comparison.subject_overrides) - {p["id"] for p in photos}
    if unknown:
        raise ValueError("subject_overrides must refer to photos in this comparison")
    frames, eligible = [], []
    for photo in photos:
        detection, selection = resolve_subject(db, photo["id"], comparison)
        analysis, key, evidence = None, None, {}
        if detection:
            key, analysis, evidence = comparison_analysis(db, photo, detection, effective_cfg)
        reason = evidence.get("reason")
        selection["analysis_key"] = key if analysis else None
        state = selection["selection"] if not detection else ("ready" if analysis else "subject_analysis_missing")
        review = mask_review_state(db, photo["id"], selection, analysis)
        selection["mask_digest"] = review["mask_digest"]
        card = {"id": photo["id"], "filename": photo["filename"], "rank": None, "role": "review", "label": "REVIEW",
                "quality": None, "quality_pct": None, "focus": None, "focus_basis": None,
                "sharpness": None, "subject_detail": None, "eye_x": None, "eye_y": None, "eye_conf": None, "eye_tenengrad": None,
                "flag": photo.get("flag") or "none", "rating": photo.get("rating"), "reject_reasons": [],
                "flag_confirmation_status": photo.get("flag_confirmation_status", "unverified"),
                "subject": selection, "evidence_status": state, "comparison_evidence": evidence, "evidence_reason": reason,
                "evidence_owner": analysis["owner"] if analysis else None, "detection_count": len(selection["candidates"]),
                "has_mask": bool(analysis), "has_quality": bool(analysis), "has_eye": False,
                "reasons": [] if state == "ready" else [reason or state.replace("_", " ")],
                **subject_urls(photo["id"], selection)}
        card["mask_review"] = review
        if analysis:
            review["hint"] = mask_review_hint(detection, analysis["features"], selection["candidates"])
        if review["verdict"] == "invalid":
            card.update(analysis=analysis["features"].get("analysis"), reasons=["Reviewer excluded this mask from comparison"])
        elif analysis:
            features = analysis["features"]
            # No photo-level subject measurement, embedding, or species vote may leak into this scorer.
            frame = {k: photo.get(k) for k in (
                "id", "filename", "width", "height", "flag", "rating", "flag_confirmation_status",
            )}
            frame.update(features)
            # What the mask-size comparison between neighboring frames reads:
            # when the frame was shot and where the selected region lies.
            frame["timestamp"] = photo.get("timestamp")
            frame["detection_box"] = {k: detection["box_" + k] for k in "xywh"}
            frame["subject_mask_reviewed"] = review["verdict"] == "valid"
            frame["subject_mask_available"] = bool(analysis["mask_png"])
            frame["analysis_provenance"] = {"detection": {"status": "complete", "current": True, "no_qualifying_subject": False},
                                            "segmentation": {"status": "complete", "current": True}}
            card.update(sharpness=features["subject_tenengrad"], has_eye=features.get("eye_tenengrad") is not None)
            for k in ("eye_x", "eye_y", "eye_conf", "eye_tenengrad", "crop_complete", "subject_size", "analysis", "eye_status",
                      "subject_detail"):
                card[k] = features.get(k)
            eligible.append(frame)
        frames.append(card)
    return frames, eligible


def _mark_unavailable_comparison_cards(cards, photos):
    """An existing generation can still lack required quality measurements."""
    by_id = {card["id"]: card for card in cards}
    for photo in photos:
        if photo.get("selection_eligible"):
            continue
        reasons = photo.get("analysis_reasons", [])
        card = by_id[photo["id"]]
        if photo.get(MASK_OUTLIER_FIELD):
            # The measurements are current, so nothing is left to analyze:
            # the card stays "ready" and is listed unranked with the reason.
            card.update(
                label=photo["label"], has_quality=False, has_eye=False, selection_eligible=False,
                analysis_status=photo["analysis_status"], analysis_reasons=reasons,
                reasons=[analysis_reason_text(reason, photo) for reason in reasons],
            )
            continue
        if reasons and reasons[0] in (SEGMENTATION_NO_SUBJECT, EMPTY_SUBJECT_MASK):
            reason = analysis_reason_text(reasons[0], photo)
        else:
            reason = "Selected measurements are incomplete: " + ", ".join(reasons)
        card["comparison_evidence"].update(status="selected_incomplete", reason=reason)
        card.update(
            label=photo["label"], has_quality=False, has_eye=False,
            evidence_status="subject_analysis_missing",
            analysis_status=photo["analysis_status"], analysis_reasons=reasons,
            evidence_reason=reason,
            reasons=[analysis_reason_text(reason, photo) for reason in reasons],
        )


def build_subject_comparison(db, seed_photo_id, photos, comparison, effective_cfg):
    cards, eligible = comparison_frames(db, photos, comparison, effective_cfg)
    return score_subject_comparison(seed_photo_id, [p["id"] for p in photos], comparison, effective_cfg, cards, eligible)


def score_subject_comparison(seed_photo_id, photo_ids, comparison, effective_cfg, cards, eligible):
    from best_batch import _best_batch_reasons, _quality_ranks
    from scoring import score_encounter, scored_focus_basis
    by_id = {c["id"]: c for c in cards}
    encounter = {"photos": eligible}
    score_encounter(encounter, config=effective_cfg)
    _mark_unavailable_comparison_cards(cards, eligible)
    eligible = [p for p in eligible if p.get("selection_eligible")]
    if len(eligible) >= 2:
        eligible.sort(key=lambda p: (p.get("label") != "REJECT", p["quality_composite"], p["focus_score"]), reverse=True)
    else:
        eligible = []
    best = next((p for p in eligible if p.get("label") != "REJECT"), None)
    ranks = _quality_ranks(eligible)
    for rank, photo in enumerate(eligible, 1):
        card = by_id[photo["id"]]
        role = "best" if photo is best else ("reject" if photo.get("label") == "REJECT" else "alternate")
        card.update(rank=rank, role=role, label=photo.get("label") or "REVIEW", quality=photo["quality_composite"],
                    quality_pct=round(photo["quality_composite"] * 100), focus=photo["focus_score"],
                    focus_basis=scored_focus_basis(photo),
                    focus_evidence=photo.get("focus_evidence"),
                    comparable_quality=photo.get("comparable_quality"),
                    reject_reasons=photo.get("reject_reasons", []),
                    reasons=_best_batch_reasons(photo, ranks, is_best=photo is best))
    cards.sort(key=lambda c: (c["rank"] is None, c["rank"] or 0))
    return {"seed_photo_id": seed_photo_id, "photo_ids": photo_ids, "count": len(photo_ids),
            "cards": cards, "sequence_range": None, "best_photo_id": best["id"] if best else None,
            "best_filename": best["filename"] if best else None, "best_reasons": by_id[best["id"]]["reasons"] if best else [],
            "alternate_ids": [c["id"] for c in cards if c["role"] == "alternate"],
            "suggested_reject_ids": [c["id"] for c in cards if c["role"] == "reject" and c["flag"] == "none"],
            "focus_cohorts": encounter.get("focus_cohorts", {}),
            "comparison": {"requested_species": comparison.requested_species, "subject_overrides": comparison.subject_overrides},
            "scored": bool(eligible), "unscored_reason": None if eligible else "At least two selected subjects need eligible quality analysis"}
