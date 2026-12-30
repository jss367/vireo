"""Editor image and mask previews, cancellation, auto tone, and the preview worker entry point."""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Protocol

from app_paths import media_root
from config import config_value
from flask import (
    Response,
    jsonify,
    request,
)
from render_source import (
    recipe_source_dimensions as _recipe_source_dimensions,
)
from render_source import (
    scaled_recipe_source_dimensions as _scaled_recipe_source_dimensions,
)
from services import detection_store
from services.edit_source import SOURCE_ORIGIN_RAW, EditSource, edit_source_origin
from services.subject_masks import load_active_mask as _load_active_mask
from working_copy_cache import (
    working_copy_publication_guard,
)

if TYPE_CHECKING:
    from sqlite3 import Row

    import numpy as np
    from db import Database
    from flask.typing import ResponseReturnValue
    from float_image import FloatImage
    from PIL import Image
    from services.preview_workers import PreviewGuard, PreviewResult
    from services.service_types import JsonDict, JsonError
    from web.web_types import AppConfig, GetDb


log = logging.getLogger(__name__)


def _requested_edit_recipe(db: Database, photo_id: int) -> JsonDict:
    """Explicit previews and saved versions never fall back to a different edit."""
    raw = request.args.get("recipe")
    if raw:
        recipe = json.loads(raw)
    elif request.args.get("version_id"):
        version = db.photo_versions.get(photo_id, request.args["version_id"])
        if version is None:
            raise LookupError("Version not found")
        recipe = version["recipe"] or {}
    else:
        recipe = db.get_photo_edit_recipe(photo_id) or {}
    if not isinstance(recipe, dict):
        raise ValueError("Invalid recipe")
    return recipe


class _RenderEditPreview(Protocol):
    """``PreviewWorkers.render``: ``(status, body, source_origin)``."""

    def __call__(
        self, payload: JsonDict, session: str, sequence: int, *, guard: PreviewGuard | None = None,
    ) -> PreviewResult: ...


class _EditPreviewRequest(EditSource):
    """One ``/photos/<id>/edit-preview`` request: its source, render and range overlays."""

    def render(self, img: Image.Image | FloatImage, range_index: int | None = None) -> Image.Image | FloatImage:
        """Apply the display recipe, or draw one local range's coverage."""
        if range_index is None:
            return super().render(img)
        import local_masks
        from image_edits import range_overlay_weight

        snapshot = local_masks.load_snapshot(self.vireo_dir, self.photo_id, self.display_recipe)
        weight = range_overlay_weight(
            img, self.display_recipe, snapshot, range_index, self.detail_scale(), self.photo,
        )
        return _tinted_mask(weight)


def _source_encoding(source_origin: str) -> str:
    """``linear`` or ``srgb``: the pixel encoding an origin's decode has."""
    return 'linear' if source_origin == SOURCE_ORIGIN_RAW else 'srgb'


def render_edit_preview_job(payload: JsonDict, output_path: str) -> tuple[int, str, str]:
    """Child-process entry: all decode/render work, without constructing Flask."""
    import config as cfg
    import cv2
    from db import Database
    from detail_backend import detail_thread_budget
    from edit_recipe import RecipeError

    cfg.CONFIG_PATH = payload['config_path']
    cv2.setNumThreads(payload.get('threads', 2))
    if payload.get('clear_source_cache'):
        import image_loader
        with image_loader._linear_cache_lock:
            image_loader._linear_cache.clear()
    with Database(payload['db_path'], initialize_schema=False) as db:
        edit = _EditPreviewRequest(
            db, payload['photo_id'], payload['photo'], payload['folder'],
            payload['vireo_dir'], payload['recipe'], payload['display_recipe'],
            payload['size'], payload['apply_crop'],
        )
        source = edit.load()
        if source is None:
            return 500, 'Could not load image', ''
        source_origin = edit_source_origin(edit, source)
        rendered = None
        try:
            with detail_thread_budget(payload.get("threads", 2)):
                rendered = edit.render(source, payload.get("range_index"))
            fmt = "PNG" if payload.get("range_index") is not None else "JPEG"
            rendered.save(output_path, format=fmt, quality=payload['quality'])
        except RecipeError as error:
            return 400, str(error), ''
        finally:
            if rendered is not None and rendered is not source:
                rendered.close()
            source.close()
    return 200, '', source_origin


@contextlib.contextmanager
def _edit_preview_source_guard(photo: Row, folder: Row, cancelled: threading.Event) -> Iterator[None]:
    # The eviction guard is process-local. Keep ownership in the parent when
    # the working copy is the only source; the child must not race its eviction.
    working_copy = photo['working_copy_path']
    if working_copy:
        with working_copy_publication_guard(cancelled=cancelled.is_set):
            if not os.path.exists(os.path.join(folder['path'], photo['filename'])):
                yield
                return
    yield


def _edit_mask_preview_geometry(
    photo: Row, normalized: JsonDict, native_dims: tuple[int, int], size: int, apply_crop: bool,
    snapshot: Image.Image,
) -> tuple[tuple[int, int], float | None]:
    """Source dimensions and feather scale for ``/photos/<id>/edit-mask-preview``.

    Returns ``(source_dims, preview_detail_scale)``: the size the local
    weight map is rendered at (falling back to the snapshot's own size when
    the photo's dimensions are unknown) and the detail scale of the saved
    render, or ``None`` when it cannot be derived.
    """
    from image_edits import detail_render_scale
    from render_source import rendered_recipe_long_edge

    source_size = size
    if apply_crop and normalized.get("crop") and all(native_dims):
        native_source_long = max(native_dims)
        rendered_long = rendered_recipe_long_edge(
            native_dims[0], native_dims[1], normalized,
        )
        if rendered_long > 0:
            source_size = min(
                native_source_long,
                int(math.ceil(size * native_source_long / rendered_long)),
            )
    source_dims = _scaled_recipe_source_dimensions(photo, source_size)
    if not source_dims[0] or not source_dims[1]:
        source_dims = snapshot.size
    # Feather scale must reflect the saved cropped render in both modes.
    # In crop-edit mode the overlay itself is aligned with the uncropped
    # preview, but its feather still needs to match the pixels the saved
    # render will actually weight.
    preview_detail_scale = None
    if native_dims and native_dims[0] and native_dims[1]:
        saved_native_long = float(rendered_recipe_long_edge(
            native_dims[0], native_dims[1], normalized,
        ))
        if saved_native_long > 0:
            saved_rendered_long = min(float(size), saved_native_long)
            preview_detail_scale = detail_render_scale(
                (saved_rendered_long, saved_rendered_long),
                native_dims,
                normalized,
            )
    return source_dims, preview_detail_scale


def _tinted_mask(weight: np.ndarray) -> Image.Image:
    """Tint the selected pixels for the editor overlay."""
    import numpy as np
    from PIL import Image

    height, width = weight.shape
    rgba = np.zeros((height, width, 4), dtype=np.uint8)
    # Accent teal at up to ~60% opacity where the subject weight is 1.
    rgba[..., 0] = 112
    rgba[..., 1] = 199
    rgba[..., 2] = 186
    rgba[..., 3] = np.clip(weight * 150.0 + 0.5, 0, 255).astype(np.uint8)
    return Image.fromarray(rgba, "RGBA")


def _tinted_mask_png(weight: np.ndarray) -> bytes:
    import io

    buf = io.BytesIO()
    _tinted_mask(weight).save(buf, format="PNG")
    return buf.getvalue()


class EditingRoutes:
    """Per-app dependencies for this group of media views."""

    def __init__(self, get_db: GetDb, db_path: str, config: AppConfig, json_error: JsonError, render_edit_preview: _RenderEditPreview, cancel_edit_preview: Callable[[str, int], None]) -> None:
        self._get_db = get_db
        self._db_path = db_path
        self._config = config
        self._json_error = json_error
        self._render_edit_preview = render_edit_preview
        self._cancel_edit_preview = cancel_edit_preview
        self._preview_sources: OrderedDict[tuple[str, str, int], str] = OrderedDict()
        self._preview_sources_lock = threading.Lock()

    def _preview_response(self, photo_id: int, body: bytes | str, status: int, source_origin: str) -> Response:
        mime = "image/png" if "range_index" in request.args else "image/jpeg"
        response = Response(body, status=status, mimetype=mime if status == 200 else "text/plain")
        response.headers['Cache-Control'] = 'no-store'
        if status == 200 and source_origin:
            response.headers['X-Vireo-Preview-Source'] = _source_encoding(source_origin)
            response.headers['X-Vireo-Preview-Origin'] = source_origin
            session, sequence = request.args.get('preview_session'), request.args.get('preview_seq')
            if session and sequence:
                with self._preview_sources_lock:
                    self._preview_sources[session, sequence, photo_id] = source_origin
                    while len(self._preview_sources) > 128:
                        self._preview_sources.popitem(last=False)
        return response

    def _preview_source_status(self, photo_id: int, filename: str) -> Response:
        """The receipt for one rendered preview: where its pixels came from.

        ``origin`` is the ``SOURCE_ORIGIN_*`` value recorded for that render
        (``None`` once the bounded receipt store dropped it), ``source`` its
        pixel encoding, and ``original_is_raw`` whether the photo's original
        is a RAW file, so a JPEG origin can be told apart from a fallback.
        """
        from image_loader import RAW_EXTENSIONS

        key = (request.args.get('preview_session', ''), request.args.get('preview_seq', ''), photo_id)
        with self._preview_sources_lock:
            origin = self._preview_sources.get(key)
        response = jsonify(
            source=_source_encoding(origin) if origin else None,
            origin=origin,
            original_is_raw=os.path.splitext(filename)[1].lower() in RAW_EXTENSIONS,
        )
        response.headers['Cache-Control'] = 'no-store'
        return response

    def serve_edit_mask_preview(self, photo_id: int) -> ResponseReturnValue:
        """Serve a recipe's transformed, feathered local-weight map as a
        tinted RGBA PNG aligned with the editor preview.

        The existing lightbox mask endpoint serves the live photo_masks file
        untouched; this one shows the pixels the renderer actually weights —
        the recipe's snapshot after geometry and feathering — so the editor
        overlay can never disagree with the saved render.

        A recipe with no local section previews the photo's active mask
        instead (the one the first local slider would freeze), feathered by
        the ``feather`` arg, so Show Mask works before any local edit.
        """
        db = self._get_db()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return "Not found", 404
        try:
            size = int(request.args.get("size", "1920"))
        except ValueError:
            return "Invalid size", 400
        # The overlay is stretched over the displayed editor image, which the
        # client caps at the overlay-preview size, so allocating a native-res
        # RGBA buffer here would be hundreds of MB to over 1 GB with no
        # visible benefit. Keep the mask endpoint at the overlay cap; only
        # /edit-preview needs the raised limit for true 1:1 zoom.
        size = max(256, min(3840, size))

        raw_recipe = request.args.get("recipe")
        if raw_recipe:
            try:
                recipe = json.loads(raw_recipe)
            except (TypeError, ValueError):
                return "Invalid recipe", 400
        elif request.args.get("version_id"):
            version = db.photo_versions.get(photo_id, request.args["version_id"])
            if version is None:
                return "Version not found", 404
            recipe = version["recipe"] or {}
        else:
            recipe = db.get_photo_edit_recipe(photo_id) or {}

        import local_masks
        from edit_recipe import LOCAL_FEATHER_RANGE, RecipeError, normalize_recipe
        from image_edits import local_weight_map
        try:
            normalized = normalize_recipe(recipe) or {}
        except RecipeError as e:
            return str(e), 400
        preview_feather = None
        if not normalized.get("local"):
            try:
                preview_feather = float(request.args.get("feather", "0"))
            except ValueError:
                return "Invalid feather", 400
            lo, hi = LOCAL_FEATHER_RANGE
            if not math.isfinite(preview_feather) or not (
                lo <= preview_feather <= hi
            ):
                return "Invalid feather", 400
        apply_crop = request.args.get("apply_crop") == "1"
        # Crop editing uses the whole source; after the crop is committed the
        # editor displays the real cropped render and the overlay must follow.
        display_recipe = dict(normalized)
        if not apply_crop:
            display_recipe.pop("crop", None)

        vireo_dir = media_root(self._config["THUMB_CACHE_DIR"])
        if preview_feather is None:
            snapshot = local_masks.load_snapshot(vireo_dir, photo_id, normalized)
            if snapshot is None:
                return "No usable edit-mask snapshot", 404
        else:
            snapshot = _load_active_mask(db, photo_id)
            if snapshot is None:
                return "Photo has no active subject mask", 404
        native_dims = _recipe_source_dimensions(photo)
        if request.args.get("profile_source") == "linear":
            from raw_mask_alignment import sensor_mask
            folder = db.folders.get(photo["folder_id"])
            if folder:
                snapshot = sensor_mask(snapshot, os.path.join(folder["path"], photo["filename"]))
        source_dims, preview_detail_scale = _edit_mask_preview_geometry(
            photo, normalized, native_dims, size, apply_crop, snapshot,
        )
        weight = local_weight_map(
            snapshot, source_dims, display_recipe,
            native_size=native_dims,
            detail_scale=preview_detail_scale,
            feather=preview_feather,
            camera_metadata=photo if request.args.get('profile_source') == 'linear' else None,
        )
        if weight is None:
            return "Mask does not fit this photo", 404

        return Response(_tinted_mask_png(weight), mimetype="image/png")

    def api_cancel_edit_preview(self) -> ResponseReturnValue:
        from services.preview_workers import parse_request

        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return self._json_error('Expected a preview session and sequence')
        try:
            session, sequence = parse_request(body.get('session'), str(body.get('sequence', '')))
        except ValueError as error:
            return self._json_error(str(error))
        self._cancel_edit_preview(session, sequence)
        return '', 204

    def serve_photo_edit_preview(self, photo_id: int) -> ResponseReturnValue:
        """Serve a preview for an in-progress or committed edit recipe.

        Crop editing intentionally uses the whole transformed source. Once a
        crop is committed, ``apply_crop=1`` returns the actual cropped pixels
        so the editor can fit the finished frame in the stage.
        """
        import io

        import config as cfg

        db = self._get_db()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return "Not found", 404
        if request.args.get('source_status') == '1':
            return self._preview_source_status(photo_id, photo['filename'])
        try:
            size = int(request.args.get("size", "1920"))
        except ValueError:
            return "Invalid size", 400
        # 16384 (not 3840) so the editor's 100% zoom can request a
        # native-resolution render and be a true 1:1 view.
        size = max(256, min(16384, size))

        try:
            recipe = _requested_edit_recipe(db, photo_id)
        except LookupError:
            return "Version not found", 404
        except ValueError:
            return "Invalid recipe", 400

        try:
            from edit_recipe import RecipeError, normalize_recipe
            recipe = normalize_recipe(recipe) or {}
            range_index = None
            if "range_index" in request.args:
                range_index = request.args.get("range_index", type=int)
                ranges = recipe.get("local", {}).get("ranges", [])
                if range_index is None or not 0 <= range_index < len(ranges):
                    return "Invalid range mask index", 400
                size = min(size, 3840)
            apply_crop = request.args.get("apply_crop") == "1"
            display_recipe = dict(recipe)
            if not apply_crop:
                display_recipe.pop("crop", None)
            vireo_dir = media_root(self._config["THUMB_CACHE_DIR"])
            folder_row = db.folders.get(photo["folder_id"])
            if not folder_row:
                return "Not found", 404
            if not self._config.get('EDIT_PREVIEW_IN_PROCESS', False):
                import uuid

                from services.preview_workers import parse_request

                try:
                    session, sequence = parse_request(
                        request.args.get('preview_session', uuid.uuid4().hex),
                        request.args.get('preview_seq', '0'),
                    )
                except ValueError as error:
                    return str(error), 400
                payload = {
                    'db_path': self._db_path, 'config_path': str(cfg.CONFIG_PATH),
                    'photo_id': photo_id, 'photo': dict(photo), 'folder': dict(folder_row),
                    'vireo_dir': vireo_dir, 'recipe': recipe, 'display_recipe': display_recipe,
                    'size': size, 'apply_crop': apply_crop, 'range_index': range_index,
                    'quality': config_value(cfg.load(), "preview_quality"),
                    'clear_source_cache': self._config.get('EDIT_PREVIEW_CLEAR_SOURCE_CACHE', False),
                    'threads': self._config.get('EDIT_PREVIEW_THREADS', 2),
                }
                status, body, source_origin = self._render_edit_preview(
                    payload, session, sequence,
                    guard=lambda cancelled: _edit_preview_source_guard(photo, folder_row, cancelled),
                )
                return self._preview_response(photo_id, body, status, source_origin)
            # Explicit in-process test seam for source/fallback monkeypatches.
            edit = _EditPreviewRequest(db, photo_id, photo, folder_row, vireo_dir,
                                       recipe, display_recipe, size, apply_crop)
            img = edit.load()
            if img is None:
                return "Could not load image", 500
            source_origin = edit_source_origin(edit, img)
            img = edit.render(img, range_index)
        except RecipeError as e:
            return str(e), 400

        buf = io.BytesIO()
        fmt = "PNG" if range_index is not None else "JPEG"
        img.save(buf, format=fmt, quality=config_value(cfg.load(), "preview_quality"))
        img.close()
        return self._preview_response(photo_id, buf.getvalue(), 200, source_origin)

    def api_auto_tone(self, photo_id: int) -> ResponseReturnValue:
        """Fit Auto Tone to the photo as framed by ``recipe``, in ``style``.

        Returns the fitted exposure, highlights, shadows, contrast, whites,
        blacks, vibrance and saturation, whether metering weighted the
        subject (and from its mask or detection box), and plain-language
        notes on what changed. Reads the same highlight-preserving source as
        the edit preview; the recipe's tonal values do not affect the fit.
        """
        import auto_tone

        db = self._get_db()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return self._json_error("Photo not found", 404)
        try:
            recipe = json.loads(request.args.get("recipe") or "{}")
        except (TypeError, ValueError):
            return self._json_error("Invalid recipe")
        if not isinstance(recipe, dict):
            return self._json_error("Invalid recipe")
        style = request.args.get("style") or "balanced"
        if style not in auto_tone.STYLES:
            return self._json_error("Unknown Auto Tone style")

        from edit_recipe import RecipeError, normalize_recipe
        try:
            recipe = normalize_recipe(recipe) or {}
        except RecipeError as e:
            return self._json_error(str(e))
        # Source selection and decode size depend only on the frame.
        frame_recipe = {
            key: recipe[key]
            for key in ("version", "rotation", "flip", "straighten", "crop")
            if key in recipe
        }
        folder_row = db.folders.get(photo["folder_id"])
        if not folder_row:
            return self._json_error("Photo not found", 404)
        edit = _EditPreviewRequest(
            db,
            photo_id,
            photo,
            folder_row,
            media_root(self._config["THUMB_CACHE_DIR"]),
            frame_recipe,
            frame_recipe,
            auto_tone.SOURCE_LONG_EDGE,
            True,
            analysis=True,
        )
        img = edit.load()
        if img is None:
            return self._json_error("Could not load image", 500)
        box = None
        # A saved or corrected mask can differ from the active detection.
        # Meter the same pixels that will receive the local lift.
        if style == "subject" and recipe.get("local"):
            import local_masks

            mask = local_masks.load_snapshot(media_root(self._config["THUMB_CACHE_DIR"]), photo_id, recipe)
            if mask is None:
                img.close()
                return self._json_error("Could not load the saved subject mask")
        else:
            mask = _load_active_mask(db, photo_id)
        detections = [
            detection for detection in detection_store.get_detections(db, photo_id)
            if detection["category"] == "animal" and detection["detector_model"] != "full-image"
        ]
        if detections:
            primary = detections[0]
            box = {
                "x": primary["box_x"], "y": primary["box_y"],
                "w": primary["box_w"], "h": primary["box_h"],
            }
        try:
            result = auto_tone.fit_loaded_image(
                img, recipe, native_size=edit.native_dims, mask=mask, box=box,
                style=style, camera_metadata=photo,
            )
        finally:
            img.close()
            if mask is not None:
                mask.close()
        return jsonify(result)
