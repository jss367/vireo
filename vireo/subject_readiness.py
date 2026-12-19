"""Read-only readiness policy shared by scoring, selection and recovery.

A completed empty detector run is evidence, not a failed photograph. Missing
measurements never stand in for measured zeroes. Catalog loaders supply stage
provenance against the selected primary and current mask settings. Legacy
callers also need affirmative detector evidence, not just a cached mask.

A subject mask with no pixels is the one measured zero that is not a
measurement: segmentation found no subject, so every value read through that
mask describes nothing. ``empty_subject_mask`` says when a photo is in that
state, and such a photo is never eligible.
"""

import math
from collections.abc import Mapping
from typing import Any

from blank_frame import BLANK_FRAME_REASON

REQUIRED_QUALITY_FIELDS = (
    "subject_tenengrad", "bg_tenengrad", "subject_clip_high",
    "subject_clip_low", "subject_y_median", "crop_complete",
    "bg_separation", "subject_size",
)
SCORE_FIELDS = (
    "focus_score", "eye_focus_score", "exposure_score", "composition_score",
    "area_score", "noise_score", "quality_composite", "comparable_quality",
)
# A completed attempt with no subject, recorded separately from legacy empty masks.
SEGMENTATION_NO_SUBJECT = "segmentation_no_subject"
SEGMENTATION_NO_SUBJECT_TEXT = (
    "Segmentation found no subject in the selected region. "
    "This photo has no subject measurements and is excluded from ranking."
)
EMPTY_SUBJECT_MASK = "empty_subject_mask"
#: What that reason means, in the words ranking cards and the retry dialog show.
EMPTY_SUBJECT_MASK_TEXT = (
    "Segmentation ran on the detected region and found no subject: the stored subject mask "
    "has no pixels, so this photo has no subject measurements and is not ranked."
)
# ``mask_consistency.flag_small_masks`` records under this key that a photo's
# mask is far smaller than the same subject's masks in neighboring frames.
# The measurements are complete, but they describe a fragment of the animal,
# so the photo is not ranked against whole-subject measurements.
MASK_OUTLIER_FIELD = "subject_mask_outlier"
MASK_OUTLIER_REASON = "subject_mask_smaller_than_neighbors"
# ``mask_consistency.flag_displaced_subjects`` records under this key that the
# frames around a photo have the subject in another part of the picture, where
# this photo's detector found a region too. The measurements are complete, but
# they probably describe something other than the animal its neighbors show.
SUBJECT_DISPLACED_FIELD = "subject_displaced"
SUBJECT_DISPLACED_REASON = "subject_region_differs_from_neighbors"
# Each mark with its readiness reason; the mark's ``message`` is the sentence
# a ranking card shows for that reason.
_NEIGHBOR_MARKS = (
    (SUBJECT_DISPLACED_FIELD, SUBJECT_DISPLACED_REASON),
    (MASK_OUTLIER_FIELD, MASK_OUTLIER_REASON),
)


def explicit_decision(photo: Mapping[str, Any]) -> str | None:
    """Return a persisted photographer decision, never a prior AI label."""
    if photo.get("flag_confirmation_status") != "confirmed":
        return None
    if photo.get("flag") in ("flagged", "picked"):
        return "KEEP"
    if photo.get("flag") == "rejected":
        return "REJECT"
    if photo.get("flag") == "none":
        return "REVIEW"
    return None


def attach_flag_confirmations(photos, states):
    """Replace cached claims with current repository attribution, including clears.

    A reject recorded in favor of another photo also gets ``reject_keeper``
    (``photo_id``, ``filename`` or None once deleted, ``comparison``) so the
    card can say what it lost to.
    """
    for photo in photos:
        state = states.get(photo["id"], {})
        flag = state.get("flag") or "none"
        photo["flag"] = flag
        photo["flag_confirmation_status"] = (
            "confirmed" if state.get("confirmed_flag") == flag else "unverified"
        )
        if flag == "rejected" and state.get("keeper_photo_id") is not None:
            photo["reject_keeper"] = {
                "photo_id": state["keeper_photo_id"],
                "filename": state.get("keeper_filename"),
                "comparison": state.get("comparison"),
                "visible": bool(state.get("keeper_visible")),
            }
        else:
            photo.pop("reject_keeper", None)


def subject_analysis_readiness(photo: Mapping[str, Any]) -> dict[str, Any]:
    """Return ``status``, machine-readable ``reasons`` and ``eligible``.

    Status is not_run, failed, incomplete or complete. ``complete`` can still
    be ineligible: the explicit no-qualifying-subject policy is manual review,
    and so are a subject in another place than in the neighboring frames and
    a mask far smaller than their masks.
    A blank frame (``blank_frame.py``) is complete and ineligible too, and
    leads its reasons with ``blank_frame``; it keeps ``no_qualifying_subject``,
    which is also true of it, so readers of that reason treat it the same.
    Stage failures must be supplied as provenance, never guessed from NULLs.
    Noise estimates and eye measurements are optional (their existing body/
    background fallbacks remain valid); all basic quality inputs are required,
    and so is a mask that covers some of the frame. A current mask with no
    pixels is ``incomplete`` with ``empty_subject_mask``: segmentation ran and
    found no subject, so its zeroes are measurements of nothing.
    """
    provenance = photo.get("analysis_provenance") or {}
    detection = provenance.get("detection", {})
    if not detection and not (photo.get("detection_box") or photo.get("subject_present")
                              or photo.get("subject_absent")):
        return {"status": "not_run", "reasons": ["detection_not_run"], "eligible": False}
    segmentation = provenance.get("segmentation", {})
    for stage, evidence in (("detection", detection), ("segmentation", segmentation)):
        if stage == "segmentation" and detection.get("blank_frame"):
            return {"status": "complete", "reasons": [BLANK_FRAME_REASON, "no_qualifying_subject"],
                    "eligible": False}
        if stage == "segmentation" and (detection.get("no_qualifying_subject")
                or (not detection and photo.get("subject_absent"))):
            return {"status": "complete", "reasons": ["no_qualifying_subject"], "eligible": False}
        status = evidence.get("status")
        if status in ("not_run", "failed", "incomplete"):
            return {"status": status, "reasons": [f"{stage}_{status}"], "eligible": False}
        if evidence.get("current") is False:
            return {"status": "incomplete", "reasons": [f"{stage}_stale"], "eligible": False}
    if segmentation.get("no_subject"):
        return {"status": "incomplete", "reasons": [SEGMENTATION_NO_SUBJECT], "eligible": False}
    if not (photo.get("mask_path") or photo.get("subject_mask_available")):
        status = "incomplete" if detection or photo.get("detection_box") else "not_run"
        return {"status": status, "reasons": ["missing_subject_mask"], "eligible": False}
    if empty_subject_mask(photo):
        # A mask with no subject pixels measures nothing: its sharpness and
        # exposure are zeroes of an empty region, not of the animal. Checked
        # before the missing fields so the cause is named, not its symptoms.
        return {"status": "incomplete", "reasons": [EMPTY_SUBJECT_MASK], "eligible": False}
    missing = [field for field in REQUIRED_QUALITY_FIELDS if not _measured(photo.get(field))]
    if missing:
        return {"status": "incomplete", "reasons": [f"missing_{field}" for field in missing], "eligible": False}
    for field, reason in _NEIGHBOR_MARKS:
        if photo.get(field):
            return {"status": "complete", "reasons": [reason], "eligible": False}
    return {"status": "complete", "reasons": [], "eligible": True}


def empty_subject_mask(photo: Mapping[str, Any]) -> bool:
    """Whether the photo's subject mask covers no pixels.

    True when the loader read that off the active mask row (segmentation
    provenance ``empty_mask``) or the photo's ``subject_size`` is a measured
    zero. A box always has area, so only a mask without pixels measures zero;
    an unmeasured size is a missing measurement, reported as such.
    """
    segmentation = (photo.get("analysis_provenance") or {}).get("segmentation") or {}
    if segmentation.get("empty_mask"):
        return True
    size = photo.get("subject_size")
    return _measured(size) and size <= 0


def analysis_reason_text(reason: str, photo: Mapping[str, Any]) -> str:
    """The sentence a ranking card shows for one readiness reason."""
    for field, own_reason in _NEIGHBOR_MARKS:
        mark = photo.get(field)
        if reason == own_reason and isinstance(mark, Mapping) and mark.get("message"):
            return str(mark["message"])
    if reason == SEGMENTATION_NO_SUBJECT:
        return SEGMENTATION_NO_SUBJECT_TEXT
    if reason == EMPTY_SUBJECT_MASK:
        return EMPTY_SUBJECT_MASK_TEXT
    return "Subject analysis needs review: " + reason.replace("_", " ")


def _measured(value: Any) -> bool:
    """Zero is measured; nulls, nonnumbers and nonfinite values are unavailable."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def automatic_keep_assessment(photo: Mapping[str, Any]) -> dict[str, Any]:
    """Separate positive usability evidence from complete inputs and relative rank.

    No calibrated absolute focus or animal-subject validator is installed.
    Detector confidence, a mask, classifier guesses and percentile scores cannot
    establish either. Do not accept cached/client ``validated`` status as proof.
    Until a validated producer exists, even apparently good winners need review.
    Photographer decisions remain authoritative through ``explicit_decision``.
    """
    reasons = ["absolute_focus_not_validated", "animal_subject_not_validated"]
    if photo.get("selection_eligible") is False:
        reasons.insert(0, "subject_analysis_unavailable")
    return {"status": "not_validated", "eligible": False, "reasons": reasons}


def mark_analysis_readiness(photo: dict[str, Any]) -> bool:
    """Refresh derived readiness, clearing stale scores for unavailable analysis."""
    readiness = subject_analysis_readiness(photo)
    photo["analysis_status"] = readiness["status"]
    photo["analysis_reasons"] = readiness["reasons"]
    photo["selection_eligible"] = readiness["eligible"]
    keep = automatic_keep_assessment(photo)
    photo["automatic_keep_eligible"] = keep["eligible"]
    photo["keep_status"] = keep["status"]
    photo["keep_reasons"] = keep["reasons"]
    if not readiness["eligible"]:
        photo.pop("focus_evidence", None)
        for field in SCORE_FIELDS:
            photo[field] = None
        photo["reject_reasons"] = []
        photo["label"] = explicit_decision(photo) or "REVIEW"
    return readiness["eligible"]


def usable_selected_analysis(analysis):
    import io

    import numpy as np
    from PIL import Image
    if not isinstance(analysis, dict) or not isinstance(analysis.get("features"), dict):
        return False
    ready = subject_analysis_readiness({**analysis["features"], "subject_present": True,
                                       "subject_mask_available": bool(analysis.get("mask_png"))})
    if not ready["eligible"]:
        return False
    try:
        basis = analysis["features"].get("analysis")
        if not isinstance(basis, dict) or basis.get("source") != "original" or basis.get("measurement_basis") != "subject_mask":
            return False
        with Image.open(io.BytesIO(analysis["mask_png"])) as image:
            if image.info.get("vireo_subject_frame_id") != basis.get("frame_id"):
                return False
            if image.size != (basis.get("width"), basis.get("height")):
                return False
            pixels = np.asarray(image)
            return pixels.ndim == 2 and bool(np.any(pixels))
    except (OSError, ValueError, TypeError, SyntaxError, Image.DecompressionBombError):
        return False
