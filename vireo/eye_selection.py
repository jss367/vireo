"""Create an editable range brush from a stored eye on the active animal."""

from __future__ import annotations

import io
import math
from pathlib import Path

import config
import local_masks
from catalog_stamps import EYE_KP_FINGERPRINT_VERSION
from focus_crop import photo_eye_on_mask
from PIL import Image
from render_source import recipe_source_dimensions

_NO_EYE = "No reliable eye on this subject. Use Add Range and Paint In to select one manually."
_CHANGED = "The subject mask has changed. Update the mask before selecting the eye."


def _owner(db, photo_id):
    record = db.masks_features.active_prompt_detection(photo_id, include_eye_source=True)
    choice = db.subjects.choice(photo_id)
    if not record or record["subject_verdict"] or (choice and choice["detection_id"] != record["id"]):
        raise ValueError(_NO_EYE)
    return dict(record)


def _selected_eye(db, photo, owner, frame, effective):
    """Prefer a current measurement bound to this exact detection and raster."""
    if not frame or not db.subjects.has_ranking_analysis(owner["id"]):
        return None
    from subject_ranking import SubjectComparison, comparison_analysis, resolve_subject, source_path
    from volume_reachability import stalled_mount_root

    if stalled_mount_root(source_path(db, photo)):
        return None
    comparison = SubjectComparison(subject_overrides={photo["id"]: owner["id"]})
    detection, _ = resolve_subject(db, photo["id"], comparison)
    if not detection:
        return None
    _, analysis, _ = comparison_analysis(db, photo, detection, effective)
    if not analysis:
        return None
    features = analysis["features"]
    if features.get("eye_status") != "measured" or (features.get("analysis") or {}).get("frame_id") != frame:
        return None
    if not photo_eye_on_mask(features, owner, analysis["mask_png"], Image):
        raise ValueError(_NO_EYE)
    return features


def _validated_eye(db, photo, owner, frame, data):
    effective = db.get_effective_config(config.load())
    point = _selected_eye(db, photo, owner, frame, effective)
    if point is None:
        # Legacy photo keypoints have no detection ID. Require both the
        # original prompt box and the actual frozen subject pixels below.
        if owner["eye_kp_fingerprint"] not in (None, EYE_KP_FINGERPRINT_VERSION):
            raise ValueError(_NO_EYE)
        point = owner
    threshold = config.config_value(effective.get("pipeline"), "eye_detection_conf_gate", section="pipeline")
    confidence = point.get("eye_conf")
    if not isinstance(confidence, (int, float)) or not math.isfinite(confidence) or confidence < threshold:
        raise ValueError(_NO_EYE)
    eye = photo_eye_on_mask(point, owner, data, Image)
    if eye is None:
        raise ValueError(_NO_EYE)
    return eye


def _editor_mask(active, mask):
    """A corrected mask may differ from its source but must share its generation."""
    if mask is None:
        return active
    if not isinstance(mask, dict) or mask.get("source_digest") != active["source_digest"]:
        raise ValueError(_CHANGED)
    if mask.get("corrected") is True and local_masks.valid_snapshot_ref(mask.get("ref")):
        return {**active, "corrected": True, "ref": mask["ref"]}
    if mask.get("ref") != active["ref"]:
        raise ValueError(_CHANGED)
    return active


def _snapshot(vireo_dir, photo_id, ref):
    data = Path(local_masks.snapshot_path(vireo_dir, photo_id, ref)).read_bytes()
    with Image.open(io.BytesIO(data)) as image:
        return data, image.size, image.info.get("vireo_subject_frame_id")


def create_eye_selection(db, photo, vireo_dir, mask):
    """Keep the suggestion in the upright mask frame, before any edit geometry."""
    from scoring import EYE_WINDOW_K

    photo_id = photo["id"]
    owner = _owner(db, photo_id)
    active = local_masks.create_snapshot(
        photo_id=photo_id, mask_row=owner, vireo_dir=vireo_dir, native_size=recipe_source_dimensions(photo),
    )
    mask = _editor_mask(active, mask)
    data, size, frame = _snapshot(vireo_dir, photo_id, active["ref"])
    eye = _validated_eye(db, photo, owner, frame, data)
    if mask["ref"] != active["ref"]:
        corrected, corrected_size, corrected_frame = _snapshot(vireo_dir, photo_id, mask["ref"])
        if (size, frame) != (corrected_size, corrected_frame):
            raise ValueError(_CHANGED)
        if not photo_eye_on_mask({"eye_x": eye[0], "eye_y": eye[1]}, owner, corrected, Image):
            raise ValueError(_NO_EYE)

    # The scoring window gives a diameter proportional to the animal. Avoid
    # expanding a subpixel eye to a large fraction of a distant subject.
    short_side = min(owner["box_w"] * size[0], owner["box_h"] * size[1])
    radius = EYE_WINDOW_K * short_side / 2
    if radius < 1 or radius / min(size) < 0.001:
        raise ValueError("This subject is too small for Select Eye. Use Add Range and Paint In.")
    brush = local_masks.correct_snapshot(
        vireo_dir=vireo_dir, photo_id=photo_id, mask=mask, mode="add", new_range=True,
        points=[list(eye)], radius=radius / min(size), softness=0.6,
    )
    if owner != _owner(db, photo_id) or local_masks.source_digest(owner) != active["source_digest"]:
        raise ValueError(_CHANGED)
    return {"mask": mask, "brush": {"ref": brush["ref"], "eye": {"ref": brush["ref"]}}}
