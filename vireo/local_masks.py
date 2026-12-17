"""Edit-mask snapshots for local (mask-weighted) adjustments.

A recipe's ``local.mask.ref`` points at a content-addressed copy of the
photo's active SAM mask, frozen at the moment the local adjustment was
added, so renders stay a deterministic function of (source pixels, recipe)
— the live mask can regenerate without silently changing committed edits.
Staleness against the live mask is detected from ``source_digest`` (a hash
over the source mask file plus the prompt/detector metadata that produced
it), never by comparing snapshot pixels. Each painted range has a separate
brush.ref, also immutable and retained by the same history and transfer rules.
It limits only that range after the subject and color selections are combined.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import logging
import os
import re
import tempfile
import time

from file_replace import replace_file
from PIL import Image, ImageDraw

log = logging.getLogger(__name__)

EDIT_MASKS_SUBDIR = "edit-masks"

# Relative width/height-ratio disagreement beyond which a mask cannot be
# uniform-scaled onto the photo (e.g. a 16:9 embedded-preview mask against a
# 3:2 sensor). Local adjustments are refused rather than misaligned.
ASPECT_TOLERANCE = 0.01

# Unreferenced snapshot files younger than this are never deleted, so GC can
# run concurrently with snapshot creation / recipe saves without a lock.
GC_GRACE_SECONDS = 24 * 3600

_REF_RE = re.compile(r"^[0-9a-f]{12}$")
_SNAPSHOT_FILE_RE = re.compile(r"^(\d+)\.([0-9a-f]{12})\.png$")


def edit_masks_dir(vireo_dir):
    return os.path.join(vireo_dir, EDIT_MASKS_SUBDIR)


def valid_snapshot_ref(ref):
    return isinstance(ref, str) and bool(_REF_RE.fullmatch(ref))


def snapshot_path(vireo_dir, photo_id, ref):
    return os.path.join(edit_masks_dir(vireo_dir), f"{photo_id}.{ref}.png")


def _mix_source_meta(h, mask_row):
    meta = json.dumps(
        {
            "variant": mask_row.get("variant"),
            "detector_model": mask_row.get("detector_model"),
            "prompt": [
                mask_row.get("prompt_x"), mask_row.get("prompt_y"),
                mask_row.get("prompt_w"), mask_row.get("prompt_h"),
            ],
        },
        sort_keys=True,
    )
    h.update(meta.encode("utf-8"))


def _source_digest_from_bytes(mask_bytes, mask_row):
    """Digest from an already-read mask buffer + prompt/detector metadata.

    Used by ``create_snapshot`` so the ``ref`` (hash of the snapshotted
    bytes) and ``source_digest`` (staleness signal) describe the SAME
    bytes, even if a mask-extraction job rewrites the live mask file
    between the initial read and the digest — otherwise the recipe would
    record ``source_digest`` over new bytes while the snapshot file holds
    the old ones, and ``is_stale()`` would silently report "current" for
    a stale render.
    """
    h = hashlib.sha1(mask_bytes)
    _mix_source_meta(h, mask_row)
    return f"sha1:{h.hexdigest()}"


def source_digest(mask_row):
    """Digest over the snapshot's source inputs: mask file bytes + the
    prompt/detector metadata that produced it. This is the staleness signal —
    the snapshot's own pixels are never compared."""
    h = hashlib.sha1()
    with open(mask_row["path"], "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    _mix_source_meta(h, mask_row)
    return f"sha1:{h.hexdigest()}"


def create_snapshot(*, photo_id, mask_row, vireo_dir, native_size=None):
    """Freeze the active mask into a content-addressed snapshot.

    Returns the recipe ``local.mask`` fields ``{"ref", "source_digest"}``.
    Raises ValueError when there is no usable mask or when the mask's aspect
    cannot be uniform-scaled onto the photo (``native_size`` is the
    orientation-corrected native (width, height); see
    render_source.recipe_source_dimensions).
    """
    if not mask_row or not mask_row.get("path"):
        raise ValueError("photo has no active subject mask")
    src_path = mask_row["path"]
    if not os.path.exists(src_path):
        raise ValueError("active subject mask file is missing")

    with open(src_path, "rb") as f:
        data = f.read()
    # Open the image from the copied buffer, not the live path — a
    # mask-extraction job rewriting src_path between the read above and
    # the size check would otherwise let us aspect-check different bytes
    # than we snapshot, and could pass a validation that the snapshotted
    # bytes should have failed.
    try:
        with Image.open(io.BytesIO(data)) as img:
            # Force a full decode on this buffer — Image.open only reads
            # the header, so a mask-extraction job interrupted after
            # writing a valid PNG header but before the IDAT chunks
            # completed would otherwise pass this check, get snapshotted
            # and hashed, and then silently disable every render's local
            # pass when load_snapshot() later fails on the truncated body.
            # img.load() decodes here so the same truncated bytes turn
            # into a recoverable 400 at snapshot time.
            img.load()
            mask_w, mask_h = img.size
    except (OSError, ValueError) as e:
        # Truncated/non-image bytes → UnidentifiedImageError (subclass of
        # OSError) or a decode OSError. Surface as ValueError so the
        # snapshot endpoint returns a recoverable 400 rather than a 500.
        raise ValueError(
            f"active subject mask is not a readable image: {e}"
        ) from e
    if native_size:
        native_w, native_h = native_size
        if native_w and native_h and mask_w and mask_h:
            mask_ar = mask_w / mask_h
            native_ar = native_w / native_h
            if abs(mask_ar - native_ar) / native_ar > ASPECT_TOLERANCE:
                raise ValueError(
                    "subject mask aspect does not match the photo "
                    f"({mask_w}x{mask_h} vs {native_w}x{native_h}); "
                    "local adjustments need a mask regenerated for this photo"
                )

    ref = _publish_snapshot(vireo_dir, photo_id, data)
    # Digest the same bytes we snapshotted — never re-open src_path —
    # so a mask-extraction job rewriting the live file mid-snapshot
    # can't cause us to record source_digest over NEW bytes while the
    # returned ref points at OLD ones.
    return {
        "ref": ref,
        "source_digest": _source_digest_from_bytes(data, mask_row),
    }


def _publish_snapshot(vireo_dir, photo_id, data):
    """Publish immutable mask bytes; identical content safely shares a file."""
    ref = hashlib.sha1(data).hexdigest()[:12]
    dest = snapshot_path(vireo_dir, photo_id, ref)
    if not os.path.exists(dest):
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        # Per-call tempfile so concurrent POSTs for the same
        # (photo, ref) don't race on a shared ``dest + ".tmp"``: with a
        # deterministic name, one writer's ``os.replace()`` can steal the
        # other's tmp path out from under it, causing the loser to raise
        # FileNotFoundError. mkstemp gives each writer a unique name.
        fd, tmp = tempfile.mkstemp(
            prefix=f".{photo_id}.{ref}.", suffix=".png.tmp",
            dir=os.path.dirname(dest),
        )
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            try:
                replace_file(tmp, dest)
            except PermissionError:
                # Windows: concurrent os.replace() calls targeting the
                # same destination can raise PermissionError even after
                # another writer has already published the same content
                # (MoveFileExW serializes and the loser sees "Access is
                # denied"). Every writer for this (photo, ref) writes
                # byte-identical bytes, so "dest exists" IS a successful
                # publish — clean up our tmp and treat it as done.
                if not os.path.exists(dest):
                    raise
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
        except OSError:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise
    else:
        # Refresh mtime so the GC grace window is measured from *this*
        # snapshot request, not from whenever the file was first written.
        # Otherwise an aged, currently-unreferenced snapshot (e.g. one
        # created hours ago for a recipe that was never saved) can be
        # swept between this call and the recipe save that re-references
        # it, breaking the just-returned ref.
        with contextlib.suppress(OSError):
            os.utime(dest, None)
    return ref


def snapshot_pixels(source):
    """Read camera coverage and any separately painted sensor border."""
    image = source.convert("L")
    image.info.pop("sensor_border", None)
    if source.mode == "LA" and source.info.get("vireo_sensor_border") == "alpha":
        import numpy as np
        image.info["sensor_border"] = np.asarray(source.getchannel("A"))
    return image


def correct_snapshot(*, vireo_dir, photo_id, mask, mode, radius, points, softness: float = 0, strength: float = 1,
                     optics=None, linear_source=None, new_range=False):
    """Paint one bounded stroke in normalized, untransformed photo coordinates.

    With ``optics``, points/radius describe the lens-corrected frame before
    user rotation/crop, and the entire stroke coverage is mapped to the source.
    Preserve the AI source digest: a manual correction is not a new extraction.
    Existing snapshots remain untouched so recipe undo can restore them exactly.
    """
    if not isinstance(mask, dict) or not valid_snapshot_ref(mask.get("ref")):
        raise ValueError("invalid edit-mask reference")
    digest = mask.get("source_digest")
    if not isinstance(digest, str) or not digest.strip() or len(digest) > 128:
        raise ValueError("invalid mask source digest")
    if not isinstance(new_range, bool):
        raise ValueError("new_range must be a boolean")
    if mode not in ("add", "subtract"):
        raise ValueError("brush mode must be add or subtract")
    for name, value, minimum in (("softness", softness, 0), ("strength", strength, 0.01)):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not minimum <= value <= 1:
            raise ValueError(f"brush {name} must be between {minimum} and 1")
    if (
        isinstance(radius, bool)
        or not isinstance(radius, (int, float))
        or not 0.001 <= radius <= 0.25
    ):
        raise ValueError("brush radius must be between 0.001 and 0.25")
    if not isinstance(points, list) or not 1 <= len(points) <= 2048:
        raise ValueError("a stroke needs between 1 and 2048 points")
    optics = _brush_optics(optics)
    for point in points:
        if not isinstance(point, list) or len(point) != 2 or any(
            isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 <= v <= 1
            for v in point
        ):
            raise ValueError("brush points must be normalized photo coordinates")
    path = snapshot_path(vireo_dir, photo_id, mask["ref"])
    try:
        with Image.open(path) as source:
            if source.width * source.height > 16_777_216:
                raise ValueError("edit mask is too large for brush correction")
            image = snapshot_pixels(source)
    except (OSError, Image.DecompressionBombError) as exc:
        raise ValueError("edit-mask snapshot is missing or unreadable") from exc
    if new_range:
        # Borrow the coordinate frame only. Painting starts empty, erasing
        # starts full, and both stay independent of any subject corrections.
        image.paste(0 if mode == "add" else 255, (0, 0, *image.size))
        image.info.pop("sensor_border", None)
    width, height = image.size
    pixels = [(x * (width - 1), y * (height - 1)) for x, y in points]
    r = max(0.5, radius * min(width, height))
    value = 255 if mode == "add" else 0
    from raw_mask_alignment import registration_for
    registration = registration_for(image, linear_source)
    if optics or registration:
        _draw_optical_brush(image, pixels, r, value, softness, strength, optics, registration)
    elif softness == 0 and strength == 1:
        _draw_brush_stroke(image, pixels, r, value)
    else:
        _blend_brush_stroke(image, pixels, r, value, softness, strength)
    buffer = io.BytesIO()
    from PIL.PngImagePlugin import PngInfo
    metadata = PngInfo()
    for key in ("vireo_mask_frame", "vireo_prompt_frame", "vireo_subject_frame_id"):
        if key in image.info:
            metadata.add_text(key, image.info[key])
    # A single content-addressed PNG keeps both frames together through undo
    # and catalog transfers. Its luminance remains the ordinary camera mask.
    strip = image.info.get("sensor_border")
    if strip is not None:
        metadata.add_text("vireo_sensor_border", "alpha")
        image.putalpha(Image.fromarray(strip))
    image.save(buffer, format="PNG", pnginfo=metadata)
    image.close()
    return {
        "ref": _publish_snapshot(vireo_dir, photo_id, buffer.getvalue()),
        "source_digest": digest,
        "corrected": True,
    }


def _brush_optics(value):
    """Validate bounded radial geometry captured with the visible preview."""
    import math

    if value is None:
        return None
    if not isinstance(value, dict) or set(value) - {"distortion", "warp"}:
        raise ValueError("invalid brush lens geometry")
    amount, warp = value.get("distortion", 0), value.get("warp")
    if isinstance(amount, bool) or not isinstance(amount, (int, float)) or not -100 <= amount <= 100:
        raise ValueError("brush distortion must be between -100 and 100")
    if warp is not None and (not isinstance(warp, list) or len(warp) != 5 or any(
        isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or abs(v) > 1e6 for v in warp
    )):
        raise ValueError("brush profile must contain five finite radial coefficients")
    return {"distortion": amount, "warp": warp} if amount or warp else None


def _draw_optical_brush(image, pixels, radius, value, softness, strength, optics, registration):
    """Rasterize once in corrected space, preserving cursor shape and opacity."""
    import numpy as np
    from optics import corrected_mask_to_source

    with Image.new("L", image.size) as coverage:
        _blend_brush_stroke(coverage, pixels, radius, 255, softness, 1)
        mapped = corrected_mask_to_source(coverage, optics["distortion"], optics["warp"]) if optics else coverage.copy()
    if registration:
        from raw_mask_alignment import remap_mask
        # Inverse sampling cannot reach pixels outside the camera canvas.
        # Paint those directly in sensor space before mapping the rest.
        if registration.may_reach_border(mapped):
            exposed = np.empty((image.height, image.width), dtype=bool)
            with remap_mask(image, registration.to_camera, extend=True, exposed=exposed) as sensor:
                if np.any(np.asarray(mapped), where=exposed):
                    strip = _blend_coverage(sensor, mapped, value, strength)
                    strip[~exposed] = 0
                    image.info["sensor_border"] = strip
        with mapped as sensor_coverage:
            mapped = remap_mask(sensor_coverage, registration.to_sensor)
    with mapped, Image.fromarray(_blend_coverage(image, mapped, value, strength)) as result:
        image.paste(result)


def _blend_coverage(image, mapped, value, strength):
    import numpy as np

    before, weights = np.asarray(image), np.asarray(mapped)
    output = np.empty_like(before)
    rows = max(1, 1_000_000 // image.width)
    for top in range(0, image.height, rows):
        stop = min(image.height, top + rows)
        tile = before[top:stop].astype(np.float32)
        weight = weights[top:stop].astype(np.float32) * (strength / 255)
        output[top:stop] = np.clip(np.rint(tile + (value - tile) * weight), 0, 255).astype(np.uint8)
    return output


def _draw_brush_stroke(image, pixels, radius, value):
    draw = ImageDraw.Draw(image)
    if len(pixels) > 1:
        draw.line(pixels, fill=value, width=max(1, round(2 * radius)))
    for x, y in pixels:
        draw.ellipse((x - radius, y - radius, x + radius, y + radius), fill=value)


def _blend_brush_stroke(image, pixels, radius, value, softness, strength):
    """Blend stroke coverage once; pointer sampling density cannot build opacity.

    Feather inward from the stroke boundary. Build beyond the photo edges before
    clipping, so a brush crossing an image edge does not gain an artificial fade.
    """
    import math

    import cv2
    import numpy as np

    left = math.floor(min(x for x, _ in pixels) - radius - 2)
    top = math.floor(min(y for _, y in pixels) - radius - 2)
    right = math.ceil(max(x for x, _ in pixels) + radius + 2)
    bottom = math.ceil(max(y for _, y in pixels) + radius + 2)
    with Image.new("L", (right - left, bottom - top)) as coverage:
        _draw_brush_stroke(coverage, [(x - left, y - top) for x, y in pixels], radius, 255)
        weights = np.asarray(coverage)
        if softness:
            weights = cv2.distanceTransform(weights, cv2.DIST_L2, cv2.DIST_MASK_5)
            weights /= max(0.5, radius * softness)
            np.clip(weights, 0, 1, out=weights)
            weights = weights * weights * (3 - 2 * weights)
        else:
            weights = weights.astype(np.float32) / 255
    box = (max(0, left), max(0, top), min(image.width, right), min(image.height, bottom))
    weights = weights[box[1] - top:box[3] - top, box[0] - left:box[2] - left] * strength
    with image.crop(box) as region:
        before = np.asarray(region, dtype=np.float32)
        blended = np.clip(np.rint(before + (value - before) * weights), 0, 255).astype(np.uint8)
    with Image.fromarray(blended) as result:
        image.paste(result, box)


def ensure_snapshot_for_photo(vireo_dir, photo_id, ref):
    """Recover a content-addressed mask after a catalog merge or XMP rebuild.

    Versions retain the immutable content reference even when their source
    photo's catalog ID changes. Keep the old file until garbage collection;
    verify its hash before publishing a copy under the current photo ID.
    """
    path = snapshot_path(vireo_dir, photo_id, ref)
    if os.path.isfile(path) or not _REF_RE.match(ref):
        return path
    from pathlib import Path
    for candidate in Path(path).parent.glob(f"*.{ref}.png"):
        old_id = candidate.name.split(".", 1)[0]
        if not old_id.isdigit():
            continue
        try:
            _copy_snapshot_for_transfer(vireo_dir, int(old_id), photo_id, ref)
            break
        except OSError:
            log.warning("Could not recover edit-mask snapshot %s", candidate, exc_info=True)
    return path


def load_snapshot(vireo_dir, photo_id, recipe):
    """Return the recipe's snapshot as a PIL 'L' image, or None.

    None means "no local pass": the recipe has no local section, or the
    snapshot file is missing/unreadable — the renderer disables every local
    region (never inverts a missing mask into a background weight of 1).
    """
    local = (recipe or {}).get("local") if isinstance(recipe, dict) else None
    if not local:
        return None
    mask = _load_ref(vireo_dir, photo_id, (local.get("mask") or {}).get("ref"))
    if mask is not None:
        # Keep all render inputs on the returned snapshot, never in the
        # serializable recipe. Missing brush files disable just their range.
        mask.info["range_brushes"] = {
            ref: _load_ref(vireo_dir, photo_id, ref) for ref in range_brush_refs(local, include_original=False)
        }
    return mask


def range_brush_refs(local, *, include_original=True):
    """Save both snapshots for reset, but render only the current brush."""
    refs = set()
    for item in local.get("ranges", []):
        brush = item.get("brush")
        if not isinstance(brush, dict):
            continue
        for snapshot in (brush, brush.get("eye") if include_original else None):
            if isinstance(snapshot, dict) and isinstance(snapshot.get("ref"), str):
                refs.add(snapshot["ref"])
    return refs


def _load_ref(vireo_dir, photo_id, ref):
    if not valid_snapshot_ref(ref):
        return None
    path = ensure_snapshot_for_photo(vireo_dir, photo_id, ref)
    try:
        with Image.open(path) as img:
            return snapshot_pixels(img)
    except (OSError, ValueError):
        log.warning(
            "Edit-mask snapshot missing/unreadable for photo %s ref %s; "
            "adjustments using this mask disabled for this render",
            photo_id, ref,
        )
        return None


def is_stale(recipe, active_mask_row):
    """True when the live active mask no longer matches the recipe snapshot's
    recorded source (prompt moved, detector changed, mask file rewritten, or
    the mask went away). Recipes without a local section are never stale."""
    local = (recipe or {}).get("local") if isinstance(recipe, dict) else None
    if not local:
        return False
    recorded = (local.get("mask") or {}).get("source_digest")
    if not recorded:
        return True
    if not active_mask_row or not active_mask_row.get("path"):
        return True
    try:
        return source_digest(active_mask_row) != recorded
    except OSError:
        return True


class SnapshotTransferError(OSError):
    """A companion merge cannot preserve its referenced edit-mask snapshots."""


def prepare_snapshot_transfer(vireo_dir, old_photo_id, new_photo_id, recipe_values):
    """Copy referenced masks before a recipe moves, retaining rollback's originals.

    Read exact paths from the recipe and its undo/redo values. Enumerating
    edit-masks is unnecessary and can fail even when individual files are
    readable. Publishing each copy atomically makes a partial preparation
    safe to retry; no source file is ever moved or removed here.
    """
    refs = set()
    for value in recipe_values:
        refs.update(re.findall(r'"ref"\s*:\s*"([0-9a-f]{12})"', value or ""))
    if refs and not vireo_dir:
        raise SnapshotTransferError("The edit-mask directory is unavailable")
    for ref in sorted(refs):
        try:
            _copy_snapshot_for_transfer(vireo_dir, old_photo_id, new_photo_id, ref)
        except OSError as exc:
            raise SnapshotTransferError(f"Could not preserve edit-mask {ref}: {exc}") from exc
    return refs


def _copy_snapshot_for_transfer(vireo_dir, old_photo_id, new_photo_id, ref):
    """Publish an immutable copy without exposing a truncated destination."""
    src = snapshot_path(vireo_dir, old_photo_id, ref)
    dest = snapshot_path(vireo_dir, new_photo_id, ref)
    with open(src, "rb") as stream:
        data = stream.read()
    if hashlib.sha1(data).hexdigest()[:12] != ref:
        raise OSError(f"Snapshot content does not match its reference: {src}")
    try:
        with open(dest, "rb") as stream:
            if stream.read() == data:
                # A GC pass may have captured its reference set before
                # the recipe was saved. Renew the grace period even on
                # retry, just as _publish_snapshot does for reused masks.
                os.utime(dest, None)
                return
    except FileNotFoundError:
        pass
    fd, tmp = tempfile.mkstemp(
        prefix=f".{new_photo_id}.{ref}.", suffix=".png.tmp", dir=os.path.dirname(dest),
    )
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        replace_file(tmp, dest)
    finally:
        with contextlib.suppress(OSError):
            os.unlink(tmp)


def cleanup_snapshot_transfer(vireo_dir, old_photo_id, new_photo_id, refs):
    """Remove old copies only after commit and while the new copies are intact."""
    for ref in refs:
        src = snapshot_path(vireo_dir, old_photo_id, ref)
        dest = snapshot_path(vireo_dir, new_photo_id, ref)
        try:
            with open(dest, "rb") as stream:
                if hashlib.sha1(stream.read()).hexdigest()[:12] != ref:
                    continue
            os.remove(src)
        except FileNotFoundError:
            pass
        except OSError:
            log.warning(
                "Could not clean up old edit-mask snapshot %s; retaining it for garbage collection",
                src, exc_info=True,
            )


def _referenced_refs(db):
    """Every subject or range brush ref in recipes, versions or edit history."""
    refs = set()
    pattern = re.compile(r'"ref":\s*"([0-9a-f]{12})"')
    values = [
        *db.edits.recipes_with_local_adjustments(),
        *db.photo_versions.local_recipe_values(),
        *db.edit_history.item_values_with_local_adjustments(),
    ]
    for value in values:
        refs.update(pattern.findall(value or ""))
    return refs


def gc_edit_masks(db, vireo_dir, grace_seconds=GC_GRACE_SECONDS):
    """Delete snapshot files no recipe (current or history) references.

    Files younger than ``grace_seconds`` are kept regardless, which makes
    the sweep safe against snapshots created moments before their recipe
    row commits — no locking needed for a single-process app.
    """
    directory = edit_masks_dir(vireo_dir)
    if not os.path.isdir(directory):
        return {"deleted": 0, "kept": 0}
    refs = _referenced_refs(db)
    cutoff = time.time() - grace_seconds
    deleted = kept = 0
    for name in os.listdir(directory):
        path = os.path.join(directory, name)
        if name.endswith(".tmp"):
            match = None
        else:
            match = _SNAPSHOT_FILE_RE.match(name)
        try:
            if match and match.group(2) in refs:
                kept += 1
                continue
            if os.path.getmtime(path) > cutoff:
                kept += 1
                continue
            # Re-stat immediately before deleting. Between the first mtime
            # check above and here, a concurrent POST /local-mask/snapshot
            # can reuse this file, refresh its mtime via os.utime, and
            # return its ref — deleting after that would break the
            # just-returned ref before the recipe save can pin it. The
            # window remains non-zero (an os.utime after this check still
            # loses), but rechecking shrinks it to the syscall gap and
            # catches every refresh that lands after the initial listdir
            # walk.
            if os.path.getmtime(path) > cutoff:
                kept += 1
                continue
            os.remove(path)
            deleted += 1
        except OSError:
            log.warning("Could not GC edit-mask file %s", path, exc_info=True)
    return {"deleted": deleted, "kept": kept}
