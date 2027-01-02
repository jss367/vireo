"""Generate and manage local thumbnail cache for the photo browser."""

import contextlib
import logging
import os
import sqlite3
import tempfile
from datetime import UTC, datetime
from functools import partial

from app_paths import default_path, media_root
from camera_denoise import uses_camera_profile
from config import config_value
from file_replace import replace_file
from image_loader import (
    RAW_DECODE_LINEAR,
    RAW_EXTENSIONS,
    get_canonical_image_path,
    load_image,
)
from job_runner.turns import StepAside
from job_runner.work_control import JobCancelled
from PIL import Image
from render_fingerprint import cache_matches, cache_save_options
from render_source import (
    camera_rendering_source,
    recipe_render_source,
    thumbnail_source_dimensions_are_acceptable,
)
from render_source import (
    photo_value as _photo_value,
)
from render_source import (
    recipe_source_dimensions as _recipe_source_dimensions,
)
from render_source import (
    scaled_recipe_source_dimensions as _scaled_recipe_source_dimensions,
)
from render_source import (
    working_copy_path_if_satisfies as _working_copy_path_if_satisfies,
)
from source_volumes import SourceOffline

log = logging.getLogger(__name__)

DEFAULT_CACHE_DIR = default_path("thumbnails")
THUMB_SIZE = 400

# JPEG comments naming what an unedited thumbnail was rendered from. A
# stand-in is another file shown in place of the photo's own rendering (the
# working copy of a RAW whose original could not be read); it is replaced by
# the next render that reaches the original. Thumbnails written before these
# stamps inherited ``vireo-frame:`` from a working copy that carried it.
STAND_IN_STAMP = b"vireo-thumb-source:stand-in"
CAMERA_STAMP = b"vireo-thumb-source:camera"
_INHERITED_WORKING_COPY_STAMP = b"vireo-frame:"


def thumbnail_stamp(thumb_path):
    """The source stamp of a thumbnail file: its JPEG comment, or ``None``.

    ``None`` covers an unstamped, unreadable or missing file alike; callers
    that must tell those apart check the file first.
    """
    try:
        with Image.open(thumb_path) as image:
            comment = image.info.get("comment")
    except (OSError, ValueError):
        return None
    return comment if isinstance(comment, bytes) else None


def is_stand_in_stamp(stamp):
    """Whether a thumbnail stamp names a working copy standing in."""
    return bool(stamp) and (
        stamp == STAND_IN_STAMP or stamp.startswith(_INHERITED_WORKING_COPY_STAMP)
    )


def thumbnail_scene_hash(thumb_path):
    """Compute the scanner's full-frame pHash without reopening a RAW.

    A working-copy substitute can be replaced on the next pass. An
    edited thumbnail can represent just a crop. Neither should become
    permanent evidence about the original frame.
    """
    import imagehash
    from blank_frame import is_blank_frame

    try:
        with Image.open(thumb_path) as image:
            stamp = image.info.get("comment")
            if stamp not in (None, CAMERA_STAMP) or is_blank_frame(image):
                return None
            return str(imagehash.phash(image))
    except (OSError, ValueError, Image.DecompressionBombError):
        # A missing or unreadable cache file leaves grouping unchanged.
        log.debug("Cannot hash thumbnail %s", thumb_path, exc_info=True)
        return None


def is_stand_in_thumbnail(thumb_path):
    """Whether the thumbnail was rendered from a working copy standing in."""
    return is_stand_in_stamp(thumbnail_stamp(thumb_path))


def _is_stand_in_render(recipe, source_path, original_path):
    """Whether an unedited render reads another file than the photo's own."""
    return bool(
        not recipe
        and original_path
        and os.path.abspath(original_path) != os.path.abspath(source_path)
    )


def _cached_thumbnail_serves(thumb_path, stand_in, recipe):
    """Whether an existing unedited thumbnail answers this render request.

    A stand-in thumbnail answers only another stand-in request: a request
    that reads the photo's own file replaces it.
    """
    return bool(recipe) or stand_in or not is_stand_in_thumbnail(thumb_path)


def _recipe_source_path(photo, recipe, max_size, vireo_dir, folders):
    """Thin wrapper around the shared resolver, returning just the path.

    Thumbnail callers don't need the ``using_working_copy`` flag, so the
    second element of :func:`render_source.recipe_render_source` is dropped.
    """
    return recipe_render_source(photo, recipe, max_size, vireo_dir, folders)[0]


def _is_working_copy_source(photo, source_path, vireo_dir):
    """Whether ``source_path`` is this photo's canonical working copy."""
    wc_rel = _photo_value(photo, "working_copy_path")
    if not wc_rel or not source_path or not vireo_dir:
        return False
    wc_path = wc_rel if os.path.isabs(wc_rel) else os.path.join(vireo_dir, wc_rel)
    return os.path.abspath(source_path) == os.path.abspath(wc_path)


def _retry_thumbnail_after_working_copy_eviction(
    photo, source_path, cache_dir, size, quality, recipe, folder_path,
    vireo_dir, cache_name=None,
):
    """Retry the original when a selected working copy vanished on open.

    Returns ``(result, retry_source)``. ``retry_source`` becomes the caller's
    active source even on failure so its existing RAW companion/working-copy
    fallbacks can run with the correct extension and failure semantics.
    """
    if not _is_working_copy_source(photo, source_path, vireo_dir):
        return None, source_path
    filename = _photo_value(photo, "filename")
    photo_id = _photo_value(photo, "id")
    if not filename or not folder_path:
        return None, source_path
    original_path = os.path.join(folder_path, filename)
    if (
        os.path.abspath(original_path) == os.path.abspath(source_path)
        or not os.path.isfile(original_path)
    ):
        return None, original_path
    if _has_current_raw_failure(photo, original_path):
        return None, original_path

    log.info(
        "Thumbnail working copy disappeared for photo %s; retrying original %s",
        photo_id, original_path,
    )
    original_is_raw = (
        os.path.splitext(original_path)[1].lower() in RAW_EXTENSIONS
    )
    raw_decode = (
        RAW_DECODE_LINEAR
        if recipe and original_is_raw else None
    )
    load_max_size = None if recipe and recipe.get("crop") else size
    min_source_size = (
        _scaled_recipe_source_dimensions(photo, load_max_size)
        if recipe and original_is_raw else None
    )
    return generate_thumbnail(
        photo_id,
        original_path,
        cache_dir,
        size=size,
        quality=quality,
        recipe=recipe,
        raw_decode=raw_decode,
        min_source_size=min_source_size,
        native_size=_recipe_source_dimensions(photo) if recipe else None,
        camera_metadata=photo,
        cache_name=cache_name,
    ), original_path


def _has_current_raw_failure(photo, source_path):
    """Whether this RAW row carries an explicit `source` failure marker.

    Only an explicit ``working_copy_failed_source == "source"`` marker
    routes RAW thumbnails to the companion JPEG. Treating legacy NULL
    markers the same way as an explicit source failure made thumbnail
    selection diverge from preview/export, which use only the explicit
    semantics (see ``_has_current_working_copy_failure`` in ``app.py``
    and ``pipeline_job.py``).
    """
    if os.path.splitext(source_path or "")[1].lower() not in RAW_EXTENSIONS:
        return False
    if os.path.splitext(_photo_value(photo, "filename") or "")[1].lower() not in RAW_EXTENSIONS:
        return False
    if _photo_value(photo, "working_copy_failed_source") != "source":
        return False
    failed_at = _photo_value(photo, "working_copy_failed_at")
    failed_mtime = _photo_value(photo, "working_copy_failed_mtime")
    file_mtime = _photo_value(photo, "file_mtime")
    if not failed_at or failed_mtime is None or file_mtime is None:
        return False
    try:
        if float(failed_mtime) != float(file_mtime):
            return False
    except (TypeError, ValueError):
        return False
    try:
        failed_s = str(failed_at).strip()
        if failed_s.endswith("Z"):
            failed_s = failed_s[:-1] + "+00:00"
        failed_dt = datetime.fromisoformat(failed_s)
        if failed_dt.tzinfo is None:
            failed_dt = failed_dt.replace(tzinfo=UTC)
    except (TypeError, ValueError):
        return False
    age = (datetime.now(UTC) - failed_dt.astimezone(UTC)).total_seconds()
    return age < 24 * 60 * 60


def _retry_thumbnail_with_companion(
    db, photo, source_path, cache_dir, size, quality, recipe, folder_path,
    cache_name=None,
):
    if not photo or not folder_path:
        return None
    companion_rel = _photo_value(photo, "companion_path")
    if not companion_rel:
        return None
    companion_abs = os.path.join(folder_path, companion_rel)
    if (
        not os.path.exists(companion_abs)
        or os.path.abspath(companion_abs) == os.path.abspath(source_path)
    ):
        return None
    photo_id = _photo_value(photo, "id")
    log.info(
        "Thumbnail RAW decode failed for photo %s; falling back to companion JPEG",
        photo_id,
    )
    file_mtime = _photo_value(photo, "file_mtime")
    if file_mtime is not None and photo_id is not None and not getattr(db, "closed", True):
        try:
            db.working_copies.mark_raw_decode_failed(photo_id, file_mtime)
            db.commit()
        except sqlite3.Error:
            # Without the marker the RAW decode is simply retried next time.
            log.warning("Could not record RAW decode failure for photo %s", photo_id, exc_info=True)
    recipe_kwargs = {"recipe": recipe} if recipe else {}
    if recipe:
        recipe_kwargs["original_path"] = os.path.join(folder_path, photo["filename"])
        recipe_kwargs["camera_metadata"] = photo
        recipe_kwargs["native_size"] = _recipe_source_dimensions(photo)
    return generate_thumbnail(
        photo_id,
        companion_abs,
        cache_dir,
        size=size,
        quality=quality,
        cache_name=cache_name,
        **recipe_kwargs,
    )


def _retry_thumbnail_with_working_copy(
    db, photo, source_path, cache_dir, size, quality, recipe, vireo_dir,
    cache_name=None,
):
    if not photo or not recipe or not vireo_dir:
        return None
    if os.path.splitext(source_path or "")[1].lower() not in RAW_EXTENSIONS:
        return None
    wc_path = _working_copy_path_if_satisfies(
        photo, recipe, size, vireo_dir, thumbnail_tolerance=True,
    )
    if not wc_path or os.path.abspath(wc_path) == os.path.abspath(source_path):
        return None
    photo_id = _photo_value(photo, "id")
    log.info(
        "Thumbnail RAW decode failed for photo %s; falling back to JPEG "
        "working copy",
        photo_id,
    )
    file_mtime = _photo_value(photo, "file_mtime")
    if file_mtime is not None and photo_id is not None and not getattr(db, "closed", True):
        try:
            db.working_copies.mark_raw_decode_failed(photo_id, file_mtime)
            db.commit()
        except sqlite3.Error:
            # Without the marker the RAW decode is simply retried next time.
            log.warning("Could not record RAW decode failure for photo %s", photo_id, exc_info=True)
    recipe_kwargs = {"recipe": recipe, "native_size": _recipe_source_dimensions(photo), "camera_metadata": photo, "original_path": source_path}
    return generate_thumbnail(
        photo_id,
        wc_path,
        cache_dir,
        size=size,
        quality=quality,
        cache_name=cache_name,
        **recipe_kwargs,
    )


def generate_thumbnail(
    photo_id, source_path, cache_dir, size=THUMB_SIZE, quality=85, recipe=None,
    raw_decode=None, min_source_size=None, native_size=None, cache_name=None, camera_metadata=None, original_path=None,
):
    """Generate a JPEG thumbnail for a photo.

    Args:
        photo_id: database photo id (the default cache filename)
        source_path: path to the original image file
        cache_dir: directory to store thumbnails
        size: max dimension in pixels
        quality: JPEG quality (1-95)
        raw_decode: optional RAW decode mode forwarded to ``load_image``.
            Defaults to ``None``, which uses ``load_image``'s default
            (RAW_DECODE_JPEG_FIRST). Pass
            ``RAW_DECODE_LINEAR`` when regenerating an
            edited RAW thumbnail so the demosaic matches the preview /
            export pipeline instead of falling back to the embedded
            camera JPEG's clipped highlights.
        min_source_size: optional ``(width, height)`` for the image loaded
            before applying ``recipe``. If the RAW loader falls back to an
            embedded preview smaller than either axis, generation returns
            ``None`` so callers can retry a full-size companion JPEG.
        native_size: optional orientation-corrected native ``(width, height)``
            of the photo (see ``render_source.recipe_source_dimensions``),
            which scales the recipe's detail pass (sharpen/NR kernels) to
            this render's resolution.
        cache_name: optional cache filename. The default remains
            ``{photo_id}.jpg``; paired-source views use a distinct filename
            so switching between RAW and JPEG can never return pixels cached
            for the other source.
        original_path: primary photo path when ``source_path`` is a fallback;
            its file identity controls fallback reuse and RAW recovery. An
            unedited render from such a fallback is stamped a stand-in.

    Returns:
        path to the thumbnail file, or None on failure
    """
    thumb_path = os.path.join(cache_dir, cache_name or f"{photo_id}.jpg")
    stand_in = _is_stand_in_render(recipe, source_path, original_path)

    if (
        os.path.exists(thumb_path)
        and cache_matches(thumb_path, camera_metadata, recipe, original_path or source_path)
        and _cached_thumbnail_serves(thumb_path, stand_in, recipe)
    ):
        return thumb_path

    load_max_size = None if recipe and recipe.get("crop") else size
    load_kwargs = {"raw_decode": raw_decode} if raw_decode else {}
    img = load_image(source_path, max_size=load_max_size, **load_kwargs)
    if img is None:
        log.warning("Could not load image for thumbnail: %s", source_path)
        return None
    if min_source_size:
        expected_w, expected_h = min_source_size
        if not thumbnail_source_dimensions_are_acceptable(
            img.size[0], img.size[1], expected_w, expected_h,
        ):
            log.info(
                "Thumbnail source for photo %s is undersized (%dx%d, "
                "expected %dx%d): %s",
                photo_id, img.size[0], img.size[1],
                expected_w, expected_h, source_path,
            )
            img.close()
            return None
    if recipe:
        import local_masks
        from image_edits import apply_recipe_to_loaded_image
        # Resolve the same persistent media root as the app: native thumbnails
        # live in cache storage, but edit-mask snapshots must stay with media.
        img = apply_recipe_to_loaded_image(
            img, recipe, max_size=size, native_size=native_size,
            camera_metadata=camera_metadata,
            local_mask=local_masks.load_snapshot(
                media_root(os.path.abspath(cache_dir)), photo_id, recipe,
            ),
        )

    os.makedirs(cache_dir, exist_ok=True)
    # Atomic write: two concurrent jobs (or two iterations of the same job
    # racing on a freshly added photo) can both see the missing thumb and
    # call img.save() on the same path, producing a half-written or
    # interleaved JPEG. Write to a sibling temp file then os.replace().
    fd, tmp_path = tempfile.mkstemp(
        prefix=f".{photo_id}.", suffix=".jpg.tmp", dir=cache_dir
    )
    os.close(fd)
    try:
        save_options = cache_save_options(camera_metadata, recipe, original_path or source_path, image=img)
        if not recipe:
            save_options = {"comment": STAND_IN_STAMP if stand_in else CAMERA_STAMP}
        img.save(tmp_path, "JPEG", quality=quality, **save_options)
        replace_file(tmp_path, thumb_path)
    except Exception:  # broad: remove the temp file on any failure, then re-raise
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise
    return thumb_path


def get_thumb_path(photo_id, cache_dir):
    """Return the thumbnail path if it exists, None otherwise."""
    thumb_path = os.path.join(cache_dir, f"{photo_id}.jpg")
    if os.path.exists(thumb_path):
        return thumb_path
    return None


def _photos_needing_thumbnails(db, photos, cache_dir, cancel_check, folders=None):
    """Photos with missing or stale camera/lens renders; ``None`` if cancelled."""
    needed = []
    for photo in photos:
        if cancel_check and cancel_check():
            return None
        thumb_path = os.path.join(cache_dir, f"{photo['id']}.jpg")
        if not os.path.exists(thumb_path):
            needed.append(photo)
        else:
            recipe = db.get_photo_edit_recipe(photo["id"])
            adjustments = (recipe or {}).get("adjustments") or {}
            if uses_camera_profile(recipe) or adjustments.get("lens_profile"):
                detail_photo = db.photos.get(photo["id"]) or photo
                folder = (folders or {}).get(photo["folder_id"])
                original_path = os.path.join(folder, photo["filename"]) if folder else None
                if not cache_matches(thumb_path, detail_photo, recipe, original_path):
                    needed.append(photo)
    return needed


def _render_thumbnail_with_fallbacks(
    db, photo, source_photo, source_path, recipe, cache_dir, thumb_size,
    thumb_quality, vireo_dir, folders, *, volumes=None,
):
    """Generate one photo's thumbnail, retrying the fallback sources.

    Returns the written thumbnail path, or ``None`` when every source failed.
    """
    # generate_thumbnail decodes the source image (slow for RAW). Run
    # it before any UPDATE so no transaction is open while it runs;
    # then commit per photo to release the writer lock between
    # iterations and avoid blocking concurrent jobs (a parallel scan's
    # add_photo INSERT) past the 30s busy_timeout.
    recipe_kwargs = {"recipe": recipe} if recipe else {}
    if recipe:
        folder_path = folders.get(source_photo["folder_id"])
        if folder_path:
            recipe_kwargs["original_path"] = os.path.join(folder_path, source_photo["filename"])
        recipe_kwargs["camera_metadata"] = source_photo
        recipe_kwargs["native_size"] = _recipe_source_dimensions(
            source_photo
        )
    # Derive the decode mode from the primary photo's extension so
    # edited RAWs that fall through to the original source path are
    # demosaiced with highlight preservation, matching the preview /
    # export pipeline rather than the default JPEG-first decode.
    raw_decode_kwargs = {}
    if recipe and os.path.splitext(
        source_photo["filename"]
    )[1].lower() in RAW_EXTENSIONS:
        raw_decode_kwargs["raw_decode"] = RAW_DECODE_LINEAR
    min_source_size = None
    if (
        recipe
        and os.path.splitext(source_path)[1].lower() in RAW_EXTENSIONS
    ):
        load_max_size = None if recipe.get("crop") else thumb_size
        min_source_size = _scaled_recipe_source_dimensions(
            source_photo, load_max_size,
        )
    result_path = generate_thumbnail(
        photo["id"],
        source_path,
        cache_dir,
        size=thumb_size,
        quality=thumb_quality,
        min_source_size=min_source_size,
        **recipe_kwargs,
        **raw_decode_kwargs,
    )
    if result_path is None and _is_working_copy_source(
        source_photo, source_path, vireo_dir,
    ):
        result_path, source_path = (
            _retry_thumbnail_after_working_copy_eviction(
                source_photo,
                source_path,
                cache_dir,
                thumb_size,
                thumb_quality,
                recipe,
                folders.get(source_photo["folder_id"]),
                vireo_dir,
            )
        )
    if (
        result_path is None
        and recipe
        and os.path.splitext(source_path)[1].lower() in RAW_EXTENSIONS
    ):
        if volumes:
            # Both fallback paths can record a persistent RAW decode failure.
            volumes.check(folders.get(source_photo["folder_id"]), refresh=True)
        result_path = _retry_thumbnail_with_companion(
            db, source_photo, source_path, cache_dir, thumb_size, thumb_quality,
            recipe, folders.get(source_photo["folder_id"]),
        )
        if result_path is None:
            result_path = _retry_thumbnail_with_working_copy(
                db, source_photo, source_path, cache_dir, thumb_size, thumb_quality, recipe, vireo_dir,
            )
    return result_path


def _is_raw_photo(photo):
    filename = _photo_value(photo, "filename") or ""
    return os.path.splitext(filename)[1].lower() in RAW_EXTENSIONS


def render_unedited_raw_thumbnail(photo, cache_dir, size, quality, vireo_dir, folders, *, volumes=None):
    """Thumbnail an unedited RAW from its camera rendering.

    The original is read first: its default decode is the embedded camera
    JPEG, the rendering previews and the full-size view show. When it cannot
    be read or decoded, the working copy stands in; that thumbnail is darker
    than the camera rendering, so it is stamped and replaced by the next
    render that reaches the original. Returns the thumbnail path, or ``None``
    when neither source rendered.
    """
    photo_id = _photo_value(photo, "id")
    folder_path = folders.get(_photo_value(photo, "folder_id"))
    original = (
        os.path.join(folder_path, _photo_value(photo, "filename"))
        if folder_path else None
    )
    camera_source = camera_rendering_source(
        photo, None, vireo_dir, folders, is_present=os.path.isfile,
    )
    if camera_source:
        result = generate_thumbnail(
            photo_id, camera_source, cache_dir, size=size, quality=quality,
        )
        if result:
            return result
    if volumes:
        # An unmount can look like every RAW needs a working-copy stand-in.
        volumes.check(folder_path, refresh=True)
    stand_in = get_canonical_image_path(photo, vireo_dir, folders)
    if (
        not original
        or os.path.abspath(stand_in) == os.path.abspath(original)
        or not os.path.isfile(stand_in)
    ):
        return None
    log.info(
        "Original of photo %s could not be read for its thumbnail; "
        "the working copy stands in",
        photo_id,
    )
    return generate_thumbnail(
        photo_id, stand_in, cache_dir, size=size, quality=quality,
        original_path=original,
    )


def _render_batch_photo(db, photo, cache_dir, size, quality, vireo_dir, folders, volumes):
    folder = folders.get(photo["folder_id"])
    recipe = db.get_photo_edit_recipe(photo["id"])
    source_photo = (db.photos.get(photo["id"]) or photo) if recipe else photo
    # An edited non-RAW photo whose working copy satisfies the render is
    # rendered from that local file (see recipe_render_source), so an offline
    # original must not pause the job; a failed render re-checks below.
    local_source = bool(
        recipe and vireo_dir and not _is_raw_photo(source_photo)
        and _working_copy_path_if_satisfies(source_photo, recipe, size, vireo_dir)
    )
    if volumes and not local_source:
        volumes.check(folder)
    if vireo_dir and not recipe and _is_raw_photo(photo):
        return render_unedited_raw_thumbnail(
            photo, cache_dir, size, quality, vireo_dir, folders, volumes=volumes,
        )
    source_path = _recipe_source_path(source_photo, recipe, size, vireo_dir, folders)
    if recipe and _has_current_raw_failure(source_photo, source_path):
        return None
    result = _render_thumbnail_with_fallbacks(
        db, photo, source_photo, source_path, recipe, cache_dir, size, quality, vireo_dir, folders,
        volumes=volumes,
    )
    if result is None and volumes:
        volumes.check(folder, refresh=True)
    return result


def _thumbnail_work(db, cache_dir, photo_ids, cancel_check, turn):
    """The photos in scope, the ones to render (``None`` if cancelled) and their folders.

    Stepping aside starts the check again, because a transfer may have moved
    the photos.
    """
    try:
        while True:
            if photo_ids is None:
                photos = db.photos.list_page(per_page=999999)
                folders = db.folders.paths_by_id({p["folder_id"] for p in photos})
            else:
                photos = db.photos.scan_thumbnail_rows(photo_ids)
                folders = {p["folder_id"]: p["folder_path"] for p in photos}
            check = turn.checkpoint if turn else cancel_check
            try:
                return photos, _photos_needing_thumbnails(db, photos, cache_dir, check, folders), folders
            except StepAside:
                turn.step_aside()
    except JobCancelled:
        return photos, None, folders


def _step_aside(db, wait, needed, done, volumes):
    """Park in ``wait``, then read the remaining photos again.

    A transfer may have moved them to another folder. ``needed`` keeps its
    finished photos in front, so the caller's position still holds.
    """
    remaining = [photo["id"] for photo in needed[done:]]
    wait()
    if volumes:
        volumes.roots.clear()
    rows = {row["id"]: row for row in db.photos.scan_thumbnail_rows(remaining)}
    photos = [rows[photo_id] for photo_id in remaining if photo_id in rows]
    return [*needed[:done], *photos], {row["folder_id"]: row["folder_path"] for row in photos}


def generate_all(db, cache_dir, progress_callback=None, config=None, vireo_dir=None,
                 cancel_check=None, *, photo_ids=None, volumes=None, turn=None):
    """Generate thumbnails for photos that don't have one yet.

    Only processes photos missing thumbnails, so re-running is fast.

    Args:
        db: Database instance
        cache_dir: thumbnail cache directory
        progress_callback: optional callable(current, total)
        config: optional config dict; if None, loads from disk
        vireo_dir: media directory for working copies
        photo_ids: photos reported by a scan, or None for library maintenance
        volumes: pause the job and retry the same photo on a source outage
        turn: a ``job_runner.turns.Turn`` to step aside with between photos.
            It also handles pause and cancel, in place of ``cancel_check``.
    """
    import config as cfg
    user_cfg = config or cfg.load()
    thumb_size = user_cfg.get("thumbnail_size", THUMB_SIZE)
    thumb_quality = config_value(user_cfg, "thumbnail_quality")

    os.makedirs(cache_dir, exist_ok=True)

    if turn:
        # ``cancel_check`` can sleep through a pause without parking the job.
        cancel_check = turn.cancelled
    photos, needed, folders = _thumbnail_work(db, cache_dir, photo_ids, cancel_check, turn)
    if needed is None:
        return {"generated": 0, "skipped": 0, "failed": 0}

    total = len(needed)
    skipped = len(photos) - total

    if total == 0:
        log.info("All %d thumbnails up to date", skipped)
        result = {"generated": 0, "skipped": skipped, "failed": 0}
        result["summary"] = format_summary(result)
        return result

    log.info("Generating %d thumbnails (%d already cached)", total, skipped)
    if volumes and progress_callback:
        progress_callback(0, total)

    generated = 0
    failed = 0
    while generated + failed < total:
        wait = turn.step_aside if turn and turn.wanted() else None
        if not wait:
            if cancel_check and cancel_check():
                break
            photo = needed[generated + failed]
            try:
                result_path = _render_batch_photo(
                    db, photo, cache_dir, thumb_size, thumb_quality, vireo_dir, folders, volumes,
                )
            except SourceOffline as outage:
                wait = partial(volumes.pause, outage)
        if wait:
            try:
                needed, folders = _step_aside(db, wait, needed, generated + failed, volumes)
            except JobCancelled:
                break
            total = len(needed)
            continue
        if result_path is not None:
            generated += 1
            # Record on-disk presence in the photos table so the dashboard's
            # coverage query (`thumb_path IS NOT NULL`) reflects this run.
            # Stored value is the bare filename ({id}.jpg) so the column
            # stays correct even if the thumbnail cache dir is later moved.
            with db.transaction():
                db.photos.set_thumb_path(photo["id"], f"{photo['id']}.jpg")
        else:
            failed += 1

        if progress_callback:
            progress_callback(generated + failed, total)

    if failed:
        log.warning("Thumbnail generation: %d of %d failed", failed, total)
    result = {"generated": generated, "skipped": skipped, "failed": failed}
    result["summary"] = format_summary(result)
    return result


def _thumbnail_present(cache_dir, photo_id):
    """Only a missing file on reachable cache storage proves absence."""
    try:
        os.stat(os.path.join(cache_dir, f"{photo_id}.jpg"))
    except FileNotFoundError:
        # A removed/offline cache root must not clear the entire catalog.
        os.stat(cache_dir)
        return False
    return True


def backfill_thumb_paths(db, cache_dir, progress_callback=None,
                         status_callback=None, cancel_check=None):
    """Library-wide self-healing pass that aligns ``photos.thumb_path`` with
    on-disk reality.

    Two corrections:

    * For each photo with ``thumb_path IS NULL`` whose JPEG exists on disk,
      set ``thumb_path = '<id>.jpg'`` so the dashboard's coverage query
      reports it. This is the path that fired in production: thumbnails
      generated before the column was wired up reported 0 forever.
    * For each photo whose ``thumb_path`` is set but the file is gone,
      clear the column — otherwise the dashboard claims coverage that no
      longer exists after a manual cache wipe.

    Returns checked, corrected and unchecked counts from this pass.
    Unchecked records are not a known count of required repairs.

    Sequential by design — each row is a stat() plus at most one tiny
    UPDATE, so single-threaded throughput is fine even on tens of
    thousands of photos.
    """
    from volume_reachability import VolumeReachability

    if not VolumeReachability().check(cache_dir)[1]:
        raise OSError(f"Thumbnail cache storage is unavailable: {cache_dir}")
    os.stat(cache_dir)
    rows = db.caches.thumbnail_path_rows()
    total = len(rows)
    if status_callback:
        status_callback(f"Reconciling thumb_path for {total:,} photos")

    set_count = 0
    cleared_count = 0
    checked = 0
    BATCH = 500
    pending_set = []
    pending_clear = []

    def _flush():
        if pending_set:
            db.caches.set_thumbnail_paths(pending_set)
            pending_set.clear()
        if pending_clear:
            db.caches.clear_thumbnail_paths(pending_clear)
            pending_clear.clear()
        db.commit()

    for i, row in enumerate(rows):
        if cancel_check is not None and cancel_check():
            break
        photo_id = row["id"]
        on_disk = _thumbnail_present(cache_dir, photo_id)
        if row["thumb_path"] is None and on_disk:
            pending_set.append((f"{photo_id}.jpg", photo_id))
            set_count += 1
        elif row["thumb_path"] is not None and not on_disk:
            pending_clear.append((photo_id,))
            cleared_count += 1

        checked += 1
        if (len(pending_set) + len(pending_clear)) >= BATCH:
            _flush()
        if progress_callback is not None:
            progress_callback(i + 1, total)

    _flush()

    log.info(
        "thumb_path backfill: set=%d cleared=%d (of %d photos)",
        set_count, cleared_count, total,
    )
    return {
        "set": set_count,
        "cleared": cleared_count,
        "checked": checked,
        "unchecked": total - checked,
        "summary": (f"Checked {checked:,} thumbnail records; recorded {set_count:,}, "
                    f"cleared {cleared_count:,}; {total - checked:,} unchecked"),
    }


def format_summary(result):
    """Build a human-friendly one-line summary from a thumbnail result dict."""
    generated = result.get("generated", 0)
    skipped = result.get("skipped", 0)
    failed = result.get("failed", 0)

    parts = []
    if generated:
        parts.append(f"{generated} new")
    if skipped:
        parts.append(f"{skipped} already cached")
    if failed:
        parts.append(f"{failed} failed")
    if not parts:
        return "0 thumbnails"
    return ", ".join(parts)
