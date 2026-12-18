"""Stitch edited photos into a separate panorama without changing sources."""

import contextlib
import os

import numpy as np
from config import config_value
from export import _claim_export_path, _get_photo_exif_data, load_export_image
from PIL import Image

MAX_PHOTOS = 12
# A camera's focus-shift mode takes up to 300 frames in one bracket.
MAX_STACK_PHOTOS = 300
# 0 asks for each photo at its full size.
INPUT_SIZES = (2048, 4096, 0)
# The surface a panorama is drawn on (panorama_compose describes each).
PROJECTIONS = ("spherical", "cylindrical", "plane")

# What each composite accepts: (word for the photos, most photos, formats).
_KINDS = {
    "panorama": ("overlapping", MAX_PHOTOS, ("jpg", "png")),
    "hdr": ("bracketed", MAX_PHOTOS, ("jpg", "hdr")),
    "focus-stack": ("focus-bracketed", MAX_STACK_PHOTOS, ("jpg", "png")),
}


def validate_options(body, *, kind="panorama"):
    """Validate the entire selection: silently dropping a frame is unsafe."""
    noun, max_photos, formats = _KINDS[kind]
    if not isinstance(body, dict):
        raise ValueError("Request body must be a JSON object")
    ids = body.get("photo_ids")
    if not isinstance(ids, list) or not 2 <= len(ids) <= max_photos:
        raise ValueError(f"Select between 2 and {max_photos} {noun} photos")
    if any(type(pid) is not int or pid <= 0 for pid in ids):
        raise ValueError("photo_ids must contain positive integers")
    if len(set(ids)) != len(ids):
        raise ValueError("Select distinct photos")
    destination = body.get("destination", "")
    if not isinstance(destination, str):
        raise ValueError("Destination must be a folder path")
    destination = destination.strip()
    if destination and not os.path.isabs(destination):
        raise ValueError("Destination must be an absolute folder path")
    output_format = body.get("format", "jpg")
    if output_format not in formats:
        raise ValueError("Format must be " + " or ".join(formats))
    size = body.get("input_size", 2048)
    if type(size) is not int or size not in INPUT_SIZES:
        raise ValueError("Input size must be 2048, 4096 or 0 for full size")
    reveal = body.get("reveal", True)
    if not isinstance(reveal, bool):
        raise ValueError("reveal must be a boolean")
    options = dict(photo_ids=ids, destination=destination, output_format=output_format, input_size=size, reveal=reveal)
    if kind == "hdr":
        # Off for a tripod bracket of a scene with too little detail to align on.
        options["align"] = body.get("align", True)
        if not isinstance(options["align"], bool):
            raise ValueError("align must be a boolean")
    if kind == "panorama":
        options["projection"] = body.get("projection", "spherical")
        if options["projection"] not in PROJECTIONS:
            raise ValueError("Projection must be spherical, cylindrical or plane")
    return options


def _check_status(status):
    if status == 0:
        return
    messages = {
        1: "Not enough matching detail. Select photos with more overlap (about 30–50%).",
        2: "Could not align these photos. Use overlapping views taken from the same position.",
        3: "Could not align the camera views. Try a smaller set with more overlap.",
    }
    raise ValueError(messages.get(status, "Panorama stitching failed"))


def _load_images(db, vireo_dir, photos, folders, *, input_size, config, checkpoint, progress, total):
    """Each photo's export pixels in OpenCV's channel order, current edits included."""
    import cv2

    photo_ids = [photo["id"] for photo in photos]
    recipes = db.edits.get_photo_recipes(photo_ids)
    exif = _get_photo_exif_data(db, photo_ids)
    images = []
    for i, photo in enumerate(photos):
        checkpoint()
        progress(i, total, "Loading " + photo["filename"])
        try:
            with load_export_image(
                photo,
                vireo_dir,
                folders,
                recipe=recipes.get(photo["id"]),
                exif_data=exif.get(photo["id"]),
                max_size=input_size or None,
                wc_max=config_value(config, "working_copy_max_size"),
                developed_dir=config.get("darktable_output_dir", "") or "",
            ) as img:
                if input_size:
                    # The renderer may return a full-size developed image.
                    img.thumbnail((input_size, input_size), Image.Resampling.LANCZOS)
                images.append(cv2.cvtColor(np.asarray(img.convert("RGB")), cv2.COLOR_RGB2BGR))
        except (OSError, ValueError) as exc:
            raise ValueError(f"{photo['filename']}: {exc}") from exc
    return images


def _stitch(images, names, *, projection, output_format, checkpoint, progress, total):
    """Register the photos and blend all of them, or raise ValueError naming what stopped it."""
    import cv2
    from panorama_compose import JPEG_MAX_EDGE, compose

    count = len(images)
    checkpoint()
    stitcher = cv2.Stitcher_create(cv2.Stitcher_PANORAMA)
    try:
        progress(count, total, "Aligning photos")
        _check_status(stitcher.estimateTransform(images))
        # The stitcher reports success after discarding photos it could not
        # connect. Blending the rest would silently omit part of the selection.
        kept = {int(index) for index in stitcher.component()}
        left_out = [name for index, name in enumerate(names) if index not in kept]
        if left_out:
            raise ValueError(
                "Could not stitch all selected photos: no matching detail connects "
                + ", ".join(left_out)
                + " to the others. Select photos that overlap by about 30–50%."
            )
        checkpoint()
        progress(count + 1, total, "Finding seams")
        pixels = compose(
            images, stitcher.cameras(), stitcher.workScale(),
            projection=projection,
            max_edge=JPEG_MAX_EDGE if output_format == "jpg" else None,
            checkpoint=checkpoint,
            blended=lambda done: progress(count + 1 + done, total, f"Blended {done} of {count} photos"),
        )
    except cv2.error as exc:
        raise ValueError("Could not stitch all selected photos. Try fewer photos with more overlap.") from exc
    if not pixels.size:
        raise ValueError("Stitching produced an empty panorama")
    return cv2.cvtColor(pixels, cv2.COLOR_BGR2RGB, dst=pixels)


def create_panorama(
    db, vireo_dir, *, photo_ids, destination, output_format, input_size, config, checkpoint, progress,
    projection="spherical",
):
    """Render, align, blend and save every selected photo as one panorama."""
    photos = db.photos.get_by_ids(photo_ids)
    folders = {f["id"]: f["path"] for f in db.folders.tree()}
    if any(pid not in photos or photos[pid]["folder_id"] not in folders for pid in photo_ids):
        raise ValueError("A selected photo is no longer available in this workspace")
    ordered = [photos[pid] for pid in photo_ids]
    first = ordered[0]
    destination = destination or folders[first["folder_id"]]
    # Do not recreate a disconnected volume's path on the local filesystem.
    if not os.path.isdir(destination):
        raise ValueError("The destination folder is unavailable. Choose an existing folder.")

    # Loading and blending count one step per photo; aligning, finding seams and saving one each.
    total = 2 * len(ordered) + 3
    images = _load_images(
        db, vireo_dir, ordered, folders,
        input_size=input_size, config=config, checkpoint=checkpoint, progress=progress, total=total,
    )
    rgb = _stitch(
        images, [photo["filename"] for photo in ordered],
        projection=projection, output_format=output_format, checkpoint=checkpoint, progress=progress, total=total,
    )

    out_path = None
    try:
        with Image.fromarray(rgb) as output:
            checkpoint()
            progress(total - 1, total, "Saving panorama")
            # Exclusive creation handles concurrent jobs and existing outputs.
            stem = os.path.splitext(os.path.basename(first["filename"]))[0]
            out_path, stream = _claim_export_path(os.path.join(destination, f"{stem}_panorama.{output_format}"))
            with stream:
                if output_format == "jpg":
                    output.save(stream, format="JPEG", quality=95, subsampling=0)
                else:
                    output.save(stream, format="PNG")
            checkpoint()
            width, height = output.size
    except BaseException:  # broad: remove the partial output on any exit, then re-raise
        if out_path:
            with contextlib.suppress(OSError):
                os.unlink(out_path)
        raise
    progress(total, total, "Panorama saved")
    return {
        "path": out_path, "width": width, "height": height, "photo_count": len(photo_ids),
        "projection": projection,
    }
