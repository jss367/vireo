"""Bounded, reversible alternatives for one publication finalist."""

import hashlib
import logging
import math
import os

import local_masks
from auto_tone import gentle_adjustments
from catalog_stamps import EYE_KP_FINGERPRINT_VERSION
from config import config_value
from edit_recipe import normalize_recipe
from image_loader import RAW_DECODE_LINEAR, load_image
from publication_detail import refine_detail
from render_source import recipe_source_dimensions

log = logging.getLogger(__name__)


def trusted_eye(owner, mask, pipeline):
    """A stored eye is a hint only on its current animal and inside its mask."""
    if not owner or mask is None or not pipeline.get("eye_detect_enabled"):
        return None
    if owner["eye_kp_fingerprint"] != EYE_KP_FINGERPRINT_VERSION:
        return None
    x, y, conf = (owner[k] for k in ("eye_x", "eye_y", "eye_conf"))
    if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in (x, y, conf)):
        return None
    if conf < config_value(pipeline, "eye_detection_conf_gate", section="pipeline"):
        return None
    if not (
        0 <= x < 1
        and 0 <= y < 1
        and owner["box_x"] <= x <= owner["box_x"] + owner["box_w"]
        and owner["box_y"] <= y <= owner["box_y"] + owner["box_h"]
    ):
        return None
    return (x, y) if mask.getpixel((int(x * mask.width), int(y * mask.height))) > 127 else None


def _verify_snapshot(path, ref):
    # An existing content-addressed file may be corrupt even if it decodes.
    with open(path, "rb") as stored:
        if hashlib.file_digest(stored, "sha1").hexdigest()[:12] != ref:
            raise ValueError("Unexpected edit mask content")


def _snapshot(directory, pid, owner, size=None):
    info = local_masks.create_snapshot(photo_id=pid, mask_row=owner, vireo_dir=directory, native_size=size)
    _verify_snapshot(local_masks.snapshot_path(directory, pid, info["ref"]), info["ref"])
    return info


def snapshot_current(db, pid, recipe, directory, *, from_copy=False):
    """Check the mask and brushes that the selected rendering depends on.

    A saved copy owns its snapshots independently of the current detection.
    An automatic edit can refresh an expired snapshot only from the same
    active prompt and exact content.
    """
    local = (recipe or {}).get("local")
    if not local:
        return True
    try:
        if from_copy:
            for ref in local_masks.range_brush_refs(local) | {local["mask"]["ref"]}:
                _verify_snapshot(local_masks.ensure_snapshot_for_photo(directory, pid, ref), ref)
            return True
        owner = db.masks_features.active_prompt_detection(pid, include_eye_source=True)
        if not owner or owner["subject_verdict"]:
            return False
        expected = local["mask"]
        actual = _snapshot(directory, pid, dict(owner))
        return all(expected[k] == v for k, v in actual.items())
    except OSError, ValueError:
        return False


def finish_detail(recipe, photo, folder, directory, owner, mask, checkpoint):
    """Refine only a winning automatic edit with a verified single subject."""
    try:
        size = recipe_source_dimensions(photo)
        checkpoint()
        path = os.path.join(folder["path"], photo["filename"])
        image = load_image(path, max_size=None, raw_decode=RAW_DECODE_LINEAR)
        if image is None:
            return recipe
        with image:
            # Even a full-size embedded JPEG can have very different
            # detail and in-camera smoothing from the developed RAW.
            if image.size != size or image.info.get("vireo_aligned_rendition") == "embedded-preview":
                return recipe
            checkpoint()
            return refine_detail(
                image, recipe, photo, mask, lambda: _snapshot(directory, photo["id"], owner, size), checkpoint,
            )
    except InterruptedError:
        raise
    except OSError, ValueError:
        log.warning("Noise check unavailable for photo %d", photo["id"], exc_info=True)
    return recipe


def _local_recipe(photo, directory, owner, original, tone, reduction):
    """Keep a well-lit animal bright even when the sky needs a substantial pull."""
    size = recipe_source_dimensions(photo, photo["exif_data"])
    if not all(size):
        raise ValueError("Missing original dimensions for local adjustments")
    snapshot = _snapshot(directory, photo["id"], owner, size)
    # Blur the transition in native pixels. Bound it by the animal's short
    # side so a distant animal does not disappear into the background.
    short = min(size[0] * owner["box_w"], size[1] * owner["box_h"])
    feather = round(max(1.0, min(80.0, short * 0.02, max(size) * 0.01)), 2)
    global_tone: dict = {"blacks": max(-20, tone.get("blacks", 0))}
    subject_tone = {"contrast": 10.0, "highlights": -10.0}
    subject = {}
    target = 75 if original.shadows < 0.01 else 85
    ranges = []
    if original.middle < target:
        # A silhouette mask can bridge bright gaps between mandibles or feathers.
        # Fade the lift out from 40% to 58% source brightness. Keep denoising
        # independent of brightness so it still covers the entire animal.
        subject_tone.update(exposure=min(0.7, (target - original.middle) / 80), shadows=30)
        ranges.append({
            "name": "Shaded subject", "region": "subject", "mode": "intersect",
            "low": 0, "high": 40, "softness": 18, "adjustments": subject_tone,
        })
    else:
        subject.update(subject_tone)
    background = {}
    if original.glare > 0.03:
        # A display-rendered JPEG often has no highlight headroom. Follow
        # the fitted pull when available and otherwise try only a light touch.
        background.update(
            exposure=max(-0.35, min(-0.1, tone.get("exposure", 0))),
            highlights=max(-55, min(-4, tone.get("highlights", 0))),
        )
    if reduction:
        global_tone.update(noise_reduction=reduction, denoise_mode="camera")
        # The deltas leave fine fur less smoothed than the distant foliage.
        subject["noise_reduction"] = -reduction / 3
        background["noise_reduction"] = 15
    return {
        "adjustments": global_tone,
        "local": {
            "mask": {**snapshot, "feather": feather},
            "ranges": ranges,
            "regions": [
                {"region": "subject", "adjustments": subject},
                {"region": "background", "adjustments": background},
            ],
        },
    }


def highlight_recovery(plan, original):
    """Try protecting bright feather or fur detail independently of the scene fit."""
    if plan.subject is None or original.middle >= 200 or original.bright_subject <= 0.04:
        return None
    detail = plan.balanced.get("adjustments", {})
    recovery = {k: v for k, v in detail.items() if k in ("noise_reduction", "denoise_mode")}
    recovery.update(highlights=-34, exposure=-0.12, shadows=5, contrast=3, texture=8, sharpen=22)
    return normalize_recipe({"adjustments": recovery})


def _backlit_options(plan, original):
    """Offer restrained alternatives for a textured subject against bright sky."""
    if not (plan.linear and plan.use_mask and original.has_mask and plan.subject is not None
            and .005 < original.area < .65 and original.glare >= .15
            and 40 <= original.middle <= 135 and 32 <= original.span <= 125
            and original.texture >= 2 and original.highlights < .01):
        return
    fit = plan.balanced.get("adjustments", {})
    tone = {
        "exposure": min(.35, max(0., (110 - original.middle) / 100)),
        "shadows": min(45, round((150 - original.middle) / 2)),
        "highlights": min(-40, fit.get("highlights", 0)),
        "contrast": min(24, max(12, fit.get("contrast", 0))),
        "blacks": min(-20, max(-45, fit.get("blacks", 0))),
        # Restore shaded midtones without pushing the near-white sky up
        # with them. Keep the endpoints close to the source rendition.
        "point_curves": {"rgb": [[0, 0], [14, 10], [40, 48], [65, 69], [100, 96]]},
        "vibrance": 6,
    }
    if original.blue_fringe > 14:
        tone.update(defringe_purple=55, hsl={"blue": {"saturation": -45}})
    detail = {k: fit[k] for k in ("noise_reduction", "denoise_mode") if k in fit}
    for amount in (10, 19):
        yield {"adjustments": {**tone, **detail, "dehaze": amount}}
    if original.noise > 1 and detail.get("denoise_mode") == "camera":
        # Camera profiles can leave color speckles in deeply shaded feathers.
        yield {"adjustments": {**tone, "dehaze": 19, "noise_reduction": 60}}


def tone_options(plan, original, photo, directory, owner):
    """Try each tone once at the same framing. Evaluate cropping separately."""
    adjustments = plan.balanced.get("adjustments", {})
    detail = {k: v for k, v in adjustments.items() if k in ("sharpen", "noise_reduction", "denoise_mode")}
    tone = {k: v for k, v in adjustments.items() if k not in detail}
    gentle = gentle_adjustments(tone)
    options = [{"adjustments": adjustments}, {"adjustments": {**gentle, **detail}}]
    if plan.subject is not None:
        options.append({"adjustments": {**plan.subject, **detail}})
        # A bright camera preview can conceal detail well below the sensor
        # ceiling. Bracket the fitted tone only on a confirmed linear decode.
        if plan.linear and original.glare > 0.20 and original.middle > 175:
            for exposure in (-0.6, -1.2):
                if exposure < plan.subject.get("exposure", 0):
                    options.append({"adjustments": {**plan.subject, **detail, "exposure": exposure}})
        options.append(
            {
                "adjustments": {
                    **gentle,
                    **detail,
                    "texture": 10,
                    "sharpen": 20,
                    "contrast": min(20, gentle.get("contrast", 0) + 8),
                }
            }
        )
    reduction = detail.get("noise_reduction", 0)
    # A small, dark silhouette has little texture to lift. Even a slight
    # preview-to-RAW offset makes a strong local lift outline the wings.
    silhouette = original.middle < 40 and original.span < 48 and original.area < .10
    if silhouette:
        options.append({"adjustments": {**detail, "shadows": 45, "highlights": -10}})
    elif (
        plan.use_mask
        and owner
        and 0.005 < original.area < 0.95
        and (original.glare > 0.03 or original.middle < 85 or reduction)
    ):
        try:
            local = _local_recipe(photo, directory, owner, original, tone, reduction)
            options.append(local)
            if plan.subject_ranges and plan.subject is not None:
                # Compare the fitted lift independently of the other local
                # option. Combining their subject adjustments doubles the lift.
                options.append({
                    "adjustments": {**plan.subject, **detail},
                    "local": {"mask": local["local"]["mask"], "ranges": plan.subject_ranges},
                })
        except OSError, ValueError:
            log.warning("Local publication edit unavailable for photo %d", photo["id"], exc_info=True)
    elif original.middle < 48 and plan.subject is not None:
        options.append({"adjustments": {**detail, "exposure": 0.35, "shadows": 55, "highlights": -25}})
    options.extend(_backlit_options(plan, original))
    unique = []
    for option in options:
        recipe = normalize_recipe(option)
        if recipe and recipe not in unique:
            unique.append(recipe)
    return unique
