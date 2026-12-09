"""Shared media source selection, publication guards and response helpers.

Domain routes import these primitives; this module imports no route owners."""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import sqlite3
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, BinaryIO

import volume_reachability
from app_paths import media_root
from flask import (
    Response,
    make_response,
    request,
)
from render_fingerprint import render_cache_fields as _camera_render_cache_fields

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from PIL import Image
    from services.service_types import JsonDict
    from web.web_types import AppConfig, GetDb


log = logging.getLogger(__name__)


# None is a meaningful captured recipe; this sentinel means no recipe guard.
_UNSET = object()


class _ArtifactResponseError(RuntimeError):
    """Carry a producer's non-success Flask response to equal-key waiters."""

    def __init__(self, response: Response) -> None:
        super().__init__(f"artifact producer returned HTTP {response.status_code}")
        self.status_code = response.status_code
        self.data = response.get_data()
        self.mimetype = response.mimetype

    def to_response(self) -> Response:
        return Response(
            self.data, status=self.status_code, mimetype=self.mimetype,
        )


def stalled_volume_response(photo_id: int, path: str | None) -> Response | None:
    """503 when ``path`` is on a volume that is connected but not answering.

    A media route asks this once it has no cached answer and its next step
    reads the photo's folder. Each ``stat`` or read there would hold the
    request thread for the network filesystem's timeout, about a minute.

    Not a 404: the photo exists and the route will answer once the volume
    responds or is ejected, so the response must not be cached and says when
    to ask again. A volume that is not mounted answers ``None``; the route's
    own offline fallbacks handle it.
    """
    message = volume_reachability.stalled_volume_message(path) if path else None
    if message is None:
        return None
    log.info("Photo %s not read from its original: %s", photo_id, message)
    response = Response(message, status=503, mimetype="text/plain")
    response.headers["Retry-After"] = str(int(volume_reachability.STALL_VERDICT_SECONDS))
    response.headers["Cache-Control"] = "no-store"
    return response


def _shed_prefetch_response() -> Response:
    """Return a non-cacheable empty response for declined speculative work."""
    response = Response(status=204)
    response.headers["Cache-Control"] = "no-store"
    return response


_PAIRED_PREVIEW_DIRNAME = "paired"


_PAIRED_PREVIEW_TTL_SEC = 15 * 60


def _paired_render_state_hash(
    photo: Row, size: int, pair_source: str, pair_source_path: str, recipe: JsonDict | None,
) -> str:
    """Signature hash for a paired-source render's shadow cache filename.

    Includes the paired source file's mtime/size, the recipe (whose effect
    depends on the RAW render), the edit-math version, and the request size
    so a swapped source file or an updated recipe yields a distinct
    filename. Recipe invalidation does not remove these shadow files and
    their TTL sweep only fires on the next publish, so keying by state is
    what prevents the shadow cache from returning bytes rendered from a
    prior state.
    """
    from edit_recipe import recipe_to_json
    from image_edits import EDIT_MATH_VERSION

    source_state = None
    if pair_source_path:
        try:
            stat = os.stat(pair_source_path)
        except OSError:
            source_state = None
        else:
            source_state = {
                "size": stat.st_size,
                "mtime_ns": stat.st_mtime_ns,
            }
    signature = json.dumps(
        {
            "photo_id": int(photo["id"]),
            "size": size,
            "pair_source": pair_source,
            "source_state": source_state,
            "recipe": recipe_to_json(recipe) if recipe else None,
            "edit_math_version": EDIT_MATH_VERSION,
            **_camera_render_cache_fields(photo, recipe),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(signature).hexdigest()[:16]


def _send_opened_file(handle: BinaryIO, path: str, mimetype: str) -> Response:
    """``send_file`` an already-open ``handle`` with the validators of ``path``.

    A response sent from a file object carries no ETag or Last-Modified:
    Werkzeug derives both from a path. Routes that must open the file under
    a lock (so eviction cannot unlink it before the response has an fd)
    still owe the client the validators a later ``send_file(path)`` of the
    same file sends, or the first copy a browser gets can never be
    revalidated. Build them the way Werkzeug does for a path: Last-Modified
    is the file's mtime and the ETag is ``"<mtime>-<size>-<adler32 of the
    path>"``, read from the open handle, so the cold and warm responses
    for one file agree and a revalidation of either is a 304.
    """
    from zlib import adler32

    from flask import current_app, send_file

    stat = os.fstat(handle.fileno())
    # Flask's send_file joins a path onto the app root before Werkzeug
    # hashes it; an absolute path is left as it is.
    sent_path = os.path.join(current_app.root_path, path)
    check = adler32(sent_path.encode()) & 0xFFFFFFFF
    return send_file(
        handle,
        mimetype=mimetype,
        etag=f"{stat.st_mtime}-{stat.st_size}-{check}",
        last_modified=stat.st_mtime,
    )


def _source_changed_response() -> _ArtifactResponseError:
    return _ArtifactResponseError(make_response(("Photo source changed", 404)))


@contextlib.contextmanager
def _preparation_publication(
    db: Database, photo_id: int, prepare_source: Row | None, captured_recipe: object = _UNSET,
) -> Iterator[None]:
    """Hold a catalog-writer transaction while a preparation render publishes.

    Refuses late preparation writes after deletion/reimport, so a recycled
    photo ID never receives the previous owner's pixels. Decode and encode
    stay outside this short transaction. ``prepare_source=None`` (an
    interactive request) publishes unguarded.

    ``captured_recipe`` is the edit recipe the render decoded against. When
    passed, publication is also refused if the stored recipe has changed
    since — a user save mid-render invalidated the cache we would overwrite,
    and the ordinary preview filename is not recipe-keyed, so publishing the
    old pixels would serve a different recipe at the next lightbox hit.
    """
    if prepare_source is None:
        yield
        return
    from offline_cache import photo_source_matches

    check_recipe = captured_recipe is not _UNSET

    def check_source() -> None:
        if not photo_source_matches(prepare_source, db.photos.get(photo_id)):
            raise _source_changed_response()
        if check_recipe and db.get_photo_edit_recipe(photo_id) != captured_recipe:
            raise _source_changed_response()

    if db.in_transaction:
        check_source()
        yield
    else:
        with db.transaction(immediate=True):
            check_source()
            yield


def _requested_pair_source(
    get_db: GetDb, config: AppConfig, photo: Row, folder_path: str,
) -> tuple[str | None, str | None]:
    """Resolve an explicit RAW/JPEG display choice for a paired photo.

    Paired files remain one catalog record, but browser image requests can
    select which physical source supplies the pixels with
    ``?source=jpeg`` or ``?source=raw``. Invalid and non-paired choices
    fall back to the canonical rendering path, which requests without
    ``source`` and ordinary photos take. Live files are preferred, with the
    offline-original cache as the fallback; a known pair missing both
    returns the source name with no path so routes can fail explicitly
    instead of showing RAW pixels under a JPEG label.
    """
    requested = (request.args.get("source") or "").strip().lower()
    if requested not in {"jpeg", "raw"}:
        return None, None

    from image_loader import RAW_EXTENSIONS

    primary_ext = os.path.splitext(photo["filename"])[1].lower()
    if primary_ext not in RAW_EXTENSIONS or not photo["companion_path"]:
        return None, None

    def _offline_path(column: str) -> str | None:
        try:
            row = get_db().caches.offline_original_get(photo["id"])
        except sqlite3.Error:
            log.warning("Could not read offline original for photo %s", photo["id"], exc_info=True)
            return None
        if not row or not row[column]:
            return None
        cached = row[column]
        if not os.path.isabs(cached):
            vireo_dir = media_root(config["THUMB_CACHE_DIR"])
            cached = os.path.join(vireo_dir, cached)
        return cached if os.path.isfile(cached) else None

    def _live_readable(path: str) -> bool:
        # A stalled volume would hold the request on this ``stat`` for the
        # network filesystem's timeout; the offline copy is local. A caller
        # with neither answers ``stalled_volume_response`` before its 404.
        return volume_reachability.stalled_mount_root(folder_path) is None and os.path.isfile(path)

    if requested == "raw":
        primary = os.path.join(folder_path, photo["filename"])
        if _live_readable(primary):
            return "raw", primary
        return "raw", _offline_path("original_path")

    companion = os.path.join(folder_path, photo["companion_path"])
    companion_ext = os.path.splitext(companion)[1].lower()
    if companion_ext not in {".jpg", ".jpeg"}:
        return "jpeg", None
    if _live_readable(companion):
        return "jpeg", companion
    return "jpeg", _offline_path("companion_path")


def _comparison_media_subject(
    db: Database, photo: JsonDict | Row, args: Mapping[str, str], effective: JsonDict,
) -> tuple[JsonDict, JsonDict]:
    """Validate selected-subject media without falling back to primary evidence."""
    from focus_crop import valid_subject_box
    from subject_ranking import SubjectComparison, comparison_analysis, resolve_subject
    try:
        detection_id = int(args.get("detection_id", ""))
    except (TypeError, ValueError):
        raise ValueError("Invalid detection_id") from None
    detection, _ = resolve_subject(db, photo["id"], SubjectComparison(subject_overrides={photo["id"]: detection_id}))
    if detection is None:
        raise ValueError("Selected subject identity is unresolved; refresh the comparison")

    if not valid_subject_box(detection):
        raise ValueError("Selected subject coordinates are invalid")
    key, analysis, _ = comparison_analysis(db, photo, detection, effective)
    requested_key = args.get("analysis_key")
    if not requested_key or analysis is None or key != requested_key:
        raise ValueError("Selected subject analysis is unavailable or stale; refresh the comparison")
    digest = args.get("mask_digest")
    if digest is not None:
        import hashlib
        if digest != hashlib.sha256(analysis["mask_png"]).hexdigest():
            raise ValueError("Selected subject mask changed; refresh the comparison")
    return detection, analysis


def _focus_source_image(
    config: AppConfig, photo: JsonDict, folder: JsonDict | Row | None, source_choice: str, subject_evidence: bool = False,
) -> tuple[Image.Image | None, str | None]:
    """Use the upright analysis rendition for original-scale subject evidence."""
    from focus_crop import prefer_original
    from image_loader import RAW_DECODE_ALIGNED, RAW_EXTENSIONS, load_image, load_working_image

    original_path = os.path.join(folder["path"], photo["filename"]) if folder else None

    def original_readable() -> bool:
        # A stalled volume would hold the request for the filesystem's
        # timeout. The caller answers with ``stalled_volume_response`` when
        # no local working copy stands in.
        return bool(
            original_path
            and volume_reachability.stalled_mount_root(original_path) is None
            and os.path.isfile(original_path)
        )

    raw_source = os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
    prefer_evidence = source_choice == "auto" and (subject_evidence or raw_source)
    if source_choice == "original" or prefer_evidence:
        if original_path and original_readable():
            original = load_image(original_path, max_size=None, raw_decode=RAW_DECODE_ALIGNED)
            if original is not None:
                return original, "original"
        if source_choice == "original":
            return None, None

    img, source = load_working_image(
        dict(photo), media_root(config["THUMB_CACHE_DIR"]), max_size=None,
        folders=None, record_access=True, return_source=True,
    )
    if source_choice == "auto" and not prefer_evidence and original_path and (
        img is None or prefer_original(img.size, photo)
    ) and original_readable():
        original = load_image(original_path, max_size=None, raw_decode=RAW_DECODE_ALIGNED)
        if original is not None:
            if img is None:
                return original, "original"
            if max(original.size) > max(img.size):
                img.close()
                return original, "original"
            original.close()
    return img, source
