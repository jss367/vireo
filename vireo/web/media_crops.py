"""Detection and focus crops, native-source inspection and evidence validation."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from typing import TYPE_CHECKING, cast

import volume_reachability
from analysis_moves import reading
from app_paths import media_root
from config import config_value
from flask import (
    Response,
    request,
)
from frame_identity import frame_matches
from services import detection_store
from subject_ranking import source_path
from web.media_common import _comparison_media_subject, _focus_source_image, stalled_volume_response
from web.media_masks import _read_mask_bytes
from working_copy_cache import (
    touch_working_copy_access,
    working_copy_publication_guard,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from sqlite3 import Row

    from db import Database
    from flask.typing import ResponseReturnValue
    from PIL import Image
    from services.service_types import JsonDict, JsonError
    from web.web_types import AppConfig, GetDb


log = logging.getLogger(__name__)


_CROP_FOLDER_MISSING = object()
_CROP_VOLUME_STALLED = object()


class _FocusSourceUnavailable(ValueError):
    """No source image could be decoded for the focus window."""


def _load_crop_source(config: AppConfig, db: Database, photo: Row) -> object | Image.Image | None:
    """Decode the crop source: the working copy first, then the original.

    Returns ``_CROP_FOLDER_MISSING`` when there is no working copy and
    the photo's folder row is gone, ``_CROP_VOLUME_STALLED`` when the
    original is needed and its volume is connected but not answering, and
    ``None`` when nothing decoded.
    """
    from image_loader import load_image

    # Try working copy first, fall back to original
    vireo_dir = media_root(config["THUMB_CACHE_DIR"])
    image_path = None
    using_working_copy = False
    if photo["working_copy_path"]:
        wc = os.path.join(vireo_dir, photo["working_copy_path"])
        if os.path.exists(wc):
            image_path = wc
            using_working_copy = True
    if image_path is None:
        folder = db.folders.get(photo["folder_id"])
        if not folder:
            return _CROP_FOLDER_MISSING
        image_path = os.path.join(folder["path"], photo["filename"])
        if volume_reachability.stalled_mount_root(image_path) is not None:
            return _CROP_VOLUME_STALLED

    if using_working_copy:
        # Stamp access recency — same pattern as
        # ``/photos/<id>/original`` and ``/photos/<id>/edit-preview``.
        # Without this, repeated interactive crop previews leave the
        # working copy's atime unchanged and it stays first in the
        # quota eviction queue even while the user is actively
        # working on the photo.
        #
        # Only the touch runs under the guard, and deliberately so.
        # ``working_copy_publication_guard`` is a process-wide lock
        # that the quota pass holds across a full scandir of the
        # cache; holding it across a decode as well would serialize
        # every interactive image read in the app against every
        # other one and against eviction. A `utime` under the lock
        # costs microseconds. If eviction unlinks the file between
        # the touch and the open, the decode returns None and the
        # original-source fallback below handles it — that path
        # already exists for precisely this race.
        with working_copy_publication_guard():
            touch_working_copy_access(image_path)
    preview_size = 1024 if request.args.get("detection_id") is not None else None
    img = load_image(image_path, max_size=preview_size)
    if img is None and using_working_copy:
        # Quota enforcement can unlink the working copy after the
        # existence check above but before Pillow opens it. Re-resolve
        # the primary source once so an otherwise healthy crop request
        # does not become a transient 500 during eviction.
        folder = db.folders.get(photo["folder_id"])
        original_path = (
            os.path.join(folder["path"], photo["filename"])
            if folder else None
        )
        if original_path and volume_reachability.stalled_mount_root(original_path) is not None:
            return _CROP_VOLUME_STALLED
        if original_path and os.path.isfile(original_path):
            img = load_image(original_path, max_size=preview_size)
    return img


def _crop_to_detection(img: Image.Image, dets: list[Row], requested_detection: int | None) -> Image.Image:
    """Crop to the primary (or requested) subject box with its padding."""
    import config as cfg

    det_box = None
    if dets:
        det_row = dets[0]
        det_box = {
            "x": det_row["box_x"], "y": det_row["box_y"],
            "w": det_row["box_w"], "h": det_row["box_h"],
        }
    if requested_detection is not None:
        from subjects import suggested_crop
        det_box = suggested_crop(det_row)
    if det_box:
        iw, ih = img.size
        padding = 0 if requested_detection is not None else config_value(cfg.load(), "detection_padding")
        pad_w = det_box["w"] * padding
        pad_h = det_box["h"] * padding
        x1 = max(0, int((det_box["x"] - pad_w) * iw))
        y1 = max(0, int((det_box["y"] - pad_h) * ih))
        x2 = min(iw, int((det_box["x"] + det_box["w"] + pad_w) * iw))
        y2 = min(ih, int((det_box["y"] + det_box["h"] + pad_h) * ih))
        crop = img.crop((x1, y1, x2, y2))
        if requested_detection is not None or (crop.size[0] >= 50 and crop.size[1] >= 50):
            img = crop
    return img


def _focus_mask_bytes(db_path: str, db: Database, photo_id: int, boxes: Sequence[Row | JsonDict]) -> bytes | None:
    """Read a mask whose path and owner were captured together, inside the catalog."""
    record = db.masks_features.active_prompt_detection(photo_id, include_mask_path=True)
    if record is None:
        return None
    prompt = dict(record)
    mask_path = prompt.pop("active_mask_path")
    if [prompt] != [dict(box) for box in boxes]:
        raise ValueError("Subject association changed while reading the mask; refresh the inspection")
    masks_dir = os.path.realpath(os.path.join(os.path.dirname(db_path), "masks"))
    abs_mask = os.path.realpath(mask_path)
    inside = abs_mask == masks_dir or abs_mask.startswith(masks_dir + os.sep)
    return _read_mask_bytes(abs_mask) if inside else None



def _focus_masked_crop(img: Image.Image, window: tuple[int, int, int, int], mask_bytes: bytes | None,
                       require_frame_id: bool = False) -> Image.Image:
    from decoded_frame import DecodedFrame
    from focus_crop import shade_focus_mask
    from PIL import Image

    crop = img.crop(window).convert("RGB")
    if mask_bytes is not None:
        try:
            crop = shade_focus_mask(crop, mask_bytes, img.size, window, Image,
                                    frame=DecodedFrame.of(img), require_frame_id=require_frame_id)
        except (OSError, ValueError, Image.DecompressionBombError) as exc:
            raise ValueError("Subject mask is unavailable: unreadable or incompatible with the source raster") from exc
    return crop

def _needs_primary_focus_subject(args: Mapping[str, str], basis: str) -> bool:
    """Manual centers change the window, not the ownership of a requested mask."""
    return args.get("detection_id") is None and (
        args.get("mask") == "1" or (args.get("center") is None and basis not in {"frame", "autofocus"})
    )


def _requested_focus_mask(
    db_path: str, db: Database, photo_id: int, selected_analysis: JsonDict | None,
    boxes: Sequence[Row | JsonDict],
) -> bytes | None:
    if request.args.get("mask") != "1":
        return None
    mask = selected_analysis["mask_png"] if selected_analysis else _focus_mask_bytes(db_path, db, photo_id, boxes)
    if mask is None:
        raise ValueError("Subject mask is unavailable; analyze the subject or inspect without a mask")
    return mask


def _validated_focus_source(
    config: AppConfig, db: Database, photo: JsonDict, args: Mapping[str, str], effective: JsonDict,
    source_choice: str, boxes: Sequence[Row | JsonDict] = (), basis: str = "auto",
) -> tuple[Image.Image | None, str | None]:
    """Decoding may outlive a source replacement; revalidate pinned evidence."""
    img, source = _focus_source_image(config, photo, db.folders.get(photo["folder_id"]), source_choice,
                                      args.get("detection_id") is not None or args.get("mask") == "1")
    if img is not None and args.get("detection_id") is not None:
        try:
            _, analysis = _comparison_media_subject(db, photo, args, effective)
            frame_id = analysis["features"]["analysis"].get("frame_id")
            if frame_id and not frame_matches(frame_id, img.info):
                raise ValueError("Subject analysis uses a different frame. Inspect the original or analyze the subject again.")
        except ValueError:
            img.close()
            raise
    if img is not None and _needs_primary_focus_subject(args, basis):
        from focus_crop import focus_subject_detections
        try:
            current = focus_subject_detections(db, photo["id"])
            if [dict(box) for box in current] != [dict(box) for box in boxes]:
                raise ValueError("Subject association changed while decoding; refresh the inspection")
        except ValueError:
            img.close()
            raise
    return img, source


def _focus_geometry_error(img: Image.Image, photo: JsonDict | Row, used: str, args: Mapping[str, str]) -> str | None:
    from focus_crop import validate_raster_geometry
    if used in {"eye", "subject", "autofocus"} or args.get("mask") == "1":
        try:
            validate_raster_geometry(img.size, photo)
        except ValueError as exc:
            img.close()
            return str(exc)
    return None


def _focus_response(img: Image.Image, source: str | None, photo: JsonDict, boxes: Sequence[Row | JsonDict],
                    center: tuple[float, float], used: str, size: int, effective: JsonDict,
                    mask_bytes: bytes | None, bound: bool) -> Response:
    import io

    from burst_evidence import MAX_FOCUS_CROP_SIZE
    from focus_crop import focus_evidence_headers, focus_headers, focus_window, original_scale
    from image_loader import RAW_EXTENSIONS

    if used == "autofocus":
        # A camera hint can miss by hundreds of pixels. Leave room around
        # it and never attach evidence measured on the discarded box.
        if "size" not in request.args:
            size = MAX_FOCUS_CROP_SIZE
        boxes, bound = [], False
    window, center = focus_window(img.size, center, size)
    require_frame_id = os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
    crop = _focus_masked_crop(img, window, mask_bytes, require_frame_id)
    buf = io.BytesIO()
    crop.save(buf, format="JPEG", quality=config_value(effective, "preview_quality"))
    response = Response(buf.getvalue(), mimetype="image/jpeg")
    response.headers.update(focus_headers(
        used, center, window, img.size, source, mask_bytes is not None,
        scale=original_scale(img.size, photo), subject=boxes[0] if boxes else None,
    ))
    response.headers.update(focus_evidence_headers(photo, boxes, bound=bound))
    response.cache_control.private = True
    response.cache_control.max_age = 0
    return response


def _photo_eye_center(db: Database, photo: JsonDict, detection: JsonDict | Row) -> tuple[float, float] | None:
    """Where the photo's stored eye is, when the crop's subject still owns it.

    The stored eye belongs to the subject of the active mask. It is offered
    only while that mask was prompted with ``detection`` and the eye lies on
    it (``focus_crop.photo_eye_on_mask``); a mask that cannot be read
    offers nothing, and the crop stays on the subject box.
    """
    record = db.masks_features.active_prompt_detection(photo["id"], include_mask_path=True)
    masks_dir = db.masks_features.masks_dir
    if record is None or record["id"] != detection["id"] or not masks_dir:
        return None
    mask_path = os.path.realpath(record["active_mask_path"])
    if not mask_path.startswith(masks_dir + os.sep):
        return None
    mask_bytes = _read_mask_bytes(mask_path)
    if mask_bytes is None:
        return None
    return _eye_in_mask(photo, detection, mask_bytes)


def _eye_in_mask(photo: JsonDict, detection: JsonDict | Row, mask_bytes: bytes) -> tuple[float, float] | None:
    from focus_crop import photo_eye_on_mask
    from PIL import Image

    try:
        return photo_eye_on_mask(photo, detection, mask_bytes, Image)
    except (OSError, ValueError, Image.DecompressionBombError):
        return None


def _focus_request() -> tuple[int, str, str, tuple[float, float] | None]:
    from burst_evidence import (
        DEFAULT_FOCUS_CROP_SIZE,
        MAX_FOCUS_CROP_SIZE,
        MIN_FOCUS_CROP_SIZE,
        numeric_query_arg,
    )
    from focus_crop import parse_center

    size = numeric_query_arg(request.args, "size", DEFAULT_FOCUS_CROP_SIZE,
                             int, MIN_FOCUS_CROP_SIZE, MAX_FOCUS_CROP_SIZE)
    basis = (request.args.get("basis") or "auto").strip().lower()
    if basis not in {"auto", "head", "eye", "subject", "frame", "autofocus"}:
        raise ValueError("basis must be auto, head, eye, subject, autofocus or frame")
    if basis == "autofocus" and (request.args.get("mask") == "1" or any(
        key in request.args for key in ("detection_id", "analysis_key", "mask_digest", "center")
    )):
        raise ValueError("Camera autofocus requires an unmasked crop without a selected subject or manual center")
    source_choice = (request.args.get("source") or "auto").strip().lower()
    if source_choice not in {"auto", "working", "original"}:
        raise ValueError("source must be auto, working or original")
    point = parse_center(request.args["center"]) if "center" in request.args else None
    return size, basis, source_choice, point


def _allow_camera_hint(db: Database, photo_id: int) -> bool:
    """Only an automatic, unmasked inspection can leave the subject box."""
    return (request.args.get("mask") != "1"
            and not any(k in request.args for k in ("detection_id", "analysis_key", "mask_digest", "center"))
            and db.subjects.choice(photo_id) is None)


def _head_selection(
    db: Database, photo: JsonDict, effective: JsonDict, *, local_only: bool,
) -> tuple[JsonDict | None, str | None, JsonDict | None]:
    from focus_crop import focus_subject_detections
    from subject_ranking import SubjectComparison, comparison_analysis, resolve_subject

    requested = request.args.get("detection_id")
    if requested is None:
        boxes = focus_subject_detections(db, photo["id"])
        if not boxes:
            if "analysis_key" in request.args or "mask_digest" in request.args:
                raise ValueError("Selected subject is unavailable")
            return None, None, None
        requested = boxes[0]["id"]
    if "analysis_key" in request.args or "mask_digest" in request.args:
        # Check the pinned generation and mask both before and after decoding.
        args = {**dict(request.args), "detection_id": str(requested)}
        detection, analysis = _comparison_media_subject(db, photo, args, effective)
        return detection, args["analysis_key"], analysis
    try:
        detection_id = int(requested)
    except (TypeError, ValueError):
        raise ValueError("Invalid detection_id") from None
    detection, _ = resolve_subject(db, photo["id"], SubjectComparison(subject_overrides={photo["id"]: detection_id}))
    if detection is None:
        raise ValueError("Selected subject identity is unresolved; choose a manual center")
    # Analysis checks the original file on disk. A local crop can use the
    # catalog's subject and photo eye without claiming aligned measurements.
    if local_only:
        return detection, None, None
    key, analysis, _ = comparison_analysis(db, photo, detection, effective)
    return detection, key, analysis


def _head_response(config: AppConfig, db: Database, photo: JsonDict, effective: JsonDict,
                   source_choice: str, size: int) -> Response | None:
    import config as cfg
    from detection_id import detection_prompt_runtime, prompt_frame_id
    from focus_crop import focus_point, head_focus_point, validate_raster_geometry

    local_only = source_choice == "working"
    detection, key, analysis = _head_selection(db, photo, effective, local_only=local_only)
    features = analysis["features"] if analysis else {}
    boxes = [detection] if detection else []
    # Older generations can carry their exact rendition on the detector prompt.
    frame = (features.get("analysis") or {}).get("frame_id")
    if detection and not frame:
        frame = prompt_frame_id(detection_prompt_runtime(detection))
    aligned = bool(frame and analysis and source_choice != "working")
    if (not aligned and request.args.get("mask") == "1"
            and "basis" not in request.args and "detection_id" not in request.args
            and "analysis_key" not in request.args):
        # Use the active primary mask snapshot below when there is no aligned
        # head analysis. A named or pinned comparison may never fall back.
        return None
    # Use the same rendition for the plain view as for its primary mask.
    primary_mask = (source_choice == "auto" and not aligned and detection is not None
                    and bool(db.masks_features.photo_mask_path(photo["id"])))
    img, source = _focus_source_image(
        config, photo, db.folders.get(photo["folder_id"]), "original" if aligned else source_choice, primary_mask,
    )
    if img is None:
        raise _FocusSourceUnavailable("Focus source unavailable; choose another source or a manual center")
    with img:
        current = db.photos.get(photo["id"], verify_workspace=True)
        if current is None:
            raise ValueError("Photo no longer available")
        latest, latest_key, _ = _head_selection(db, dict(current), db.get_effective_config(cfg.load()), local_only=local_only)
        if latest != detection or latest_key != key:
            raise ValueError("Selected subject changed while decoding; refresh the inspection")
        bound = aligned and frame_matches(frame, img.info)
        if aligned and not bound:
            raise ValueError("Source rendition differs from the subject analysis; place a manual center")
        center, used = (head_focus_point(features, detection, img.size, size,
                                        prefer_eye=request.args.get("anchor") == "eye")
                        if bound else (None, "subject"))
        if center is None and detection and "detection_id" not in request.args:
            # No head was measured for this subject: look where the photo's
            # own eye keypoint is, and say that is what the crop shows.
            center, used = _photo_eye_center(db, dict(current), detection), "photo_eye"
        if center is None:
            center, used = focus_point(current, boxes, "auto", eye_enabled=False,
                                       allow_camera="basis" not in request.args and _allow_camera_hint(db, photo["id"]))
        if used == "autofocus":
            bound = False
        if boxes or used == "autofocus":
            validate_raster_geometry(img.size, photo)
        mask = None
        if request.args.get("mask") == "1":
            if not bound or not analysis or not analysis["mask_png"]:
                raise ValueError("Subject mask unavailable for this frame")
            mask = analysis["mask_png"]
        response = _focus_response(img, source, {**photo, "eye_x": None, "eye_y": None, **features} if bound else photo, boxes,
                                   center, used, size, effective, mask, bound)
        if used == "photo_eye":
            response.headers["X-Vireo-Focus-Eye-Status"] = "photo_level"
        if bound:
            if used == "eye" and features.get("eye_tenengrad") is not None:
                if features.get("eye_measurement_box"):
                    response.headers["X-Vireo-Focus-Eye-Box"] = ",".join(map(str, features["eye_measurement_box"]))
                response.headers["X-Vireo-Focus-Eye-Detail"] = str(features["eye_tenengrad"])
            response.headers["X-Vireo-Analysis-Key"] = str(key)
            response.headers["X-Vireo-Detection-Id"] = str(boxes[0]["id"])
        return response


class CropRoutes:
    """Per-app dependencies for this group of media views."""

    def __init__(self, get_db: GetDb, config: AppConfig, db_path: str, json_error: JsonError) -> None:
        self._get_db = get_db
        self._config = config
        self._db_path = db_path
        self._json_error = json_error

    def _stalled_response(self, db: Database, photo: Mapping[str, object]) -> Response | None:
        """503 when the photo's folder is on a volume that is connected but not answering."""
        folder = db.folders.get(photo["folder_id"])
        return stalled_volume_response(cast("int", photo["id"]), folder["path"] if folder else None)

    def serve_crop_preview(self, photo_id: int) -> ResponseReturnValue:
        """Serve the cropped region that would be sent to BioCLIP."""
        import config as cfg
        from PIL import Image

        db = self._get_db()
        # verify_workspace: don't serve image bytes for photos hidden from
        # the library (mirrors serve_thumbnail).
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return "Not found", 404

        # Get primary detection box — global detections table, threshold
        # resolved from effective library config in get_detections.
        requested_detection = request.args.get("detection_id")
        # An explicit detection_id may name a region the user rejected as
        # background (the subject panel shows its crop next to Restore) or
        # one the detector labeled person or vehicle (shown next to "This is
        # an animal").
        dets = detection_store.get_detections(
            db, photo_id, min_conf=0 if requested_detection is not None else None,
            include_rejected=requested_detection is not None,
        )
        if requested_detection is not None:
            from focus_crop import valid_subject_box
            try:
                requested_detection = int(requested_detection)
            except ValueError:
                return self._json_error("Invalid detection_id")
            dets = [d for d in dets if d["id"] == requested_detection
                    and d["detector_model"] != "full-image" and valid_subject_box(d)]
            if not dets:
                return self._json_error("Subject not found", 404)

        loaded = _load_crop_source(self._config, db, photo)
        if loaded is _CROP_FOLDER_MISSING:
            return "Not found", 404
        if loaded is _CROP_VOLUME_STALLED:
            return self._stalled_response(db, photo) or ("Could not load image", 500)
        if loaded is None:
            return "Could not load image", 500
        # The sentinel and None were answered above.
        img = cast("Image.Image", loaded)

        if requested_detection is not None:
            geometry_error = _focus_geometry_error(img, photo, "subject", request.args)
            if geometry_error:
                return self._json_error(geometry_error, 404)
        img = _crop_to_detection(img, dets, requested_detection)

        if requested_detection is not None and request.args.get("suggested") == "1":
            exposure_ev = db.detections.subject_exposure_ev(requested_detection)
            if exposure_ev is not None:
                from image_edits import apply_recipe
                img = apply_recipe(img, {"adjustments": {"exposure": exposure_ev}})
        img.thumbnail((800, 800), Image.Resampling.LANCZOS)
        import io

        preview_quality = config_value(cfg.load(), "preview_quality")
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=preview_quality)
        buf.seek(0)
        response = Response(buf.read(), mimetype="image/jpeg")
        if requested_detection is not None:
            # URLs include the analysis source fingerprint. Reusing a crop in
            # the subject strip or toggling correction can use browser cache.
            response.cache_control.private = True
            response.cache_control.max_age = 3600 if request.args.get("v") else 0
            response.add_etag()
            response.make_conditional(request)
        return response

    def serve_focus_crop(self, photo_id: int) -> ResponseReturnValue:
        """Read a mounted original only for an explicitly selected evidence frame."""
        db = self._get_db()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return "Not found", 404
        source = (request.args.get("source") or "auto").strip().lower()
        pinned = "analysis_key" in request.args or "mask_digest" in request.args
        if source == "working" and not pinned:
            return self._serve_focus_crop(photo_id)
        try:
            # Even a non-verifying move lookup can stat a pinned original.
            # Only unpinned automatic requests may fall back to local pixels.
            stalled = self._stalled_response(db, photo)
            if stalled is not None:
                if source != "auto" or pinned or "detection_id" in request.args:
                    return stalled
                return self._serve_focus_crop(photo_id, stalled=stalled)
            if source == "working":
                return self._serve_focus_crop(photo_id)
            verify = bool(request.args.get("analysis_key") and request.args.get("detection_id"))
            with reading(db, photo_id, source_path(db, photo), verify=verify):
                return self._serve_focus_crop(photo_id)
        except (ValueError, OSError) as exc:
            return self._json_error(str(exc), 404)

    def _serve_focus_crop(self, photo_id: int, *, stalled: Response | None = None) -> ResponseReturnValue:
        """Native upright-source window. Eyes require detection and generation binding."""
        import config as cfg
        from focus_crop import (
            focus_point,
            focus_subject_detections,
        )
        from scoring import _normalize_scoring_config

        db = self._get_db()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return "Not found", 404
        try:
            size, basis, source_choice, point = _focus_request()
        except ValueError as exc:
            return self._json_error(str(exc))
        if stalled is not None:
            source_choice = "working"
        effective = db.get_effective_config(cfg.load())
        default_head = ("basis" not in request.args
                        and ("detection_id" not in request.args or "analysis_key" in request.args))
        if (basis == "head" or default_head) and point is None:
            try:
                head = _head_response(self._config, db, dict(photo), effective, source_choice, size)
                if head is not None:
                    return head
            except _FocusSourceUnavailable as exc:
                if source_choice != "working":
                    stalled = self._stalled_response(db, photo)
                return stalled or self._json_error(str(exc), 404)
            except ValueError as exc:
                return self._json_error(str(exc), 404)
        eye_enabled = bool(_normalize_scoring_config(effective).get("eye_detect_enabled", False))
        boxes = []
        if _needs_primary_focus_subject(request.args, basis):
            try:
                boxes = focus_subject_detections(db, photo_id)
            except ValueError as exc:
                return self._json_error(str(exc), 404)
        selected_analysis = None
        if request.args.get("detection_id") is not None:
            try:
                detection, selected_analysis = _comparison_media_subject(db, photo, request.args, effective)
            except ValueError as exc:
                return self._json_error(str(exc), 404)
            photo = {**dict(photo), "eye_x": None, "eye_y": None, "eye_tenengrad": None,
                     **selected_analysis["features"]}
            boxes = [detection]
        primary_eye = dict(photo) if default_head and point is None and selected_analysis is None else None
        if selected_analysis is None:
            if basis == "eye" and point is None:
                return self._json_error("Eye evidence has no subject/generation binding; analyze the selected subject", 404)
            # Legacy eyes have no detection/mask-generation binding, even when boxes overlap.
            photo = {**dict(photo), "eye_x": None, "eye_y": None, "eye_tenengrad": None}
        img = None
        try:
            center, used = focus_point(photo, boxes, basis, eye_enabled=eye_enabled, point=point,
                                       allow_camera=basis == "auto" and _allow_camera_hint(db, photo_id))
            img, source = _validated_focus_source(self._config, db, photo, request.args, effective, source_choice, boxes, basis)
            mask_bytes = _requested_focus_mask(self._db_path, db, photo_id, selected_analysis, boxes)
        except ValueError as exc:
            if img is not None:
                img.close()
            return self._json_error(str(exc), 404)
        if img is None:
            if source_choice != "working":
                stalled = self._stalled_response(db, photo)
            if stalled is not None:
                return stalled
            if source_choice in {"working", "original"}:
                return self._json_error(f"The {source_choice} image is not available", 404)
            return "Could not load image", 500
        geometry_error = _focus_geometry_error(img, photo, used, request.args)
        if geometry_error:
            return self._json_error(geometry_error, 404)
        with img:
            if primary_eye and mask_bytes and boxes:
                eye = _eye_in_mask(primary_eye, boxes[0], mask_bytes)
                if eye is not None:
                    center, used = eye, "photo_eye"
            try:
                response = _focus_response(img, source, photo, boxes, center, used, size, effective,
                                           mask_bytes, selected_analysis is not None)
            except ValueError as exc:
                return self._json_error(str(exc), 404)
        if used == "photo_eye":
            response.headers["X-Vireo-Focus-Eye-Status"] = "photo_level"
        if selected_analysis:
            response.headers["X-Vireo-Detection-Id"] = str(detection["id"])
            response.headers["X-Vireo-Analysis-Key"] = request.args["analysis_key"]
        return response
