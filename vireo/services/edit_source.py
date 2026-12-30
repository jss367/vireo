"""The source image of a photo edit, decoded with every recovery path.

``EditSource`` selects the file an edit renders from (the RAW original for a
highlight-preserving decode, else the working copy, the companion JPEG or the
original), decodes it at the size the request needs and recovers when that
file vanished, came back too small or would not decode. ``edit_source_origin``
names the file that supplied the pixels. The editor preview routes, Auto Tone
and the suggested-edit job all read their pixels through it, so a suggestion
is fitted on the same pixels the editor shows.

No Flask: callers pass the catalog rows and the media root.
"""

from __future__ import annotations

import contextlib
import logging
import math
import os
from typing import TYPE_CHECKING, cast

from raw_cache import cache_raw_reads
from render_source import (
    companion_image_can_replace_raw_result as _companion_image_can_replace_raw_result,
)
from render_source import (
    has_current_working_copy_failure as _has_current_working_copy_failure,
)
from render_source import (
    image_is_smaller_than_expected as _image_is_smaller_than_expected,
)
from render_source import (
    image_size_after_exif_orientation as _image_size_after_exif_orientation,
)
from render_source import (
    recipe_render_source as _recipe_render_source,
)
from render_source import (
    recipe_source_dimensions as _recipe_source_dimensions,
)
from render_source import (
    record_working_copy_failure as _record_working_copy_failure,
)
from render_source import (
    scaled_recipe_source_dimensions as _scaled_recipe_source_dimensions,
)
from working_copy_cache import (
    touch_working_copy_access,
    working_copy_publication_guard,
)

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from float_image import FloatImage
    from PIL import Image
    from services.service_types import JsonDict

log = logging.getLogger(__name__)


class EditSource:
    """The decoded source of one photo edit: which file, at what size.

    ``recipe`` is the normalized edit recipe and ``display_recipe`` the copy
    actually rendered (without the crop unless ``apply_crop``). The selected
    source and its decode bound are filled in by ``load_source``; the
    recovery steps move ``canonical`` when they swap in another file.
    """

    def __init__(
        self,
        db: Database,
        photo_id: int,
        photo: Row,
        folder_row: Row,
        vireo_dir: str,
        recipe: JsonDict,
        display_recipe: JsonDict,
        size: int,
        apply_crop: bool,
        analysis: bool = False,
    ) -> None:
        self.db = db
        self.photo_id = photo_id
        self.photo = photo
        self.folder_row = folder_row
        self.vireo_dir = vireo_dir
        self.recipe = recipe
        self.display_recipe = display_recipe
        self.size = size
        self.apply_crop = apply_crop
        self.analysis = analysis
        self.original_abs = os.path.join(
            folder_row["path"], photo["filename"],
        )
        # Late-bound: _select_and_load_source sets the selected source and
        # its decode bound before anything reads them.
        self.canonical = cast(str, None)
        self.using_working_copy = False
        self.selected_ext = cast(str, None)
        self.load_max_size: int | None = None
        self.native_dims = cast("tuple[int, int]", None)
        self.source_failure_current = False

    def load(self) -> Image.Image | FloatImage | None:
        """Decode the edit source with every recovery path; ``None`` on failure.

        Retries the original when an evicted working copy vanished, swaps an
        undersized RAW decode for a larger companion JPEG, and falls back to
        the companion when the RAW will not decode. A failure the RAW already
        recorded for this source mtime is not retried or re-recorded.
        """
        from image_loader import RAW_EXTENSIONS

        photo = self.photo
        img = self.load_source()
        if self.source_failure_current:
            log.info(
                "Skipping edit-preview generation for photo %s; RAW "
                "working-copy extraction already failed for current source mtime",
                self.photo_id,
            )
            return None
        if img is None and self.using_working_copy:
            img = self.retry_original_source()
        if (
            img is not None
            and self.selected_ext in RAW_EXTENSIONS
            and photo["width"]
            and photo["height"]
        ):
            img = self.replace_undersized_raw_decode(img)
        if img is None and self.selected_ext in RAW_EXTENSIONS:
            img = self.load_companion_after_raw_failure()
        if img is None:
            _record_working_copy_failure(self.db, photo, self.canonical)
        return img

    def load_source(self) -> Image.Image | FloatImage | None:
        """Select the edit source and decode it; ``None`` when it failed.

        If the original volume is offline, the working copy is the only
        local edit source. Hold the publication/eviction guard from source
        selection through Pillow decode so quota enforcement cannot unlink it
        in the exists/open window. Once load_image returns, the decoded PIL
        image no longer depends on the path.
        """
        if not self.analysis:
            from media_budget import note_review
            note_review(self.db, self.photo_id)
        source_guard = contextlib.nullcontext()
        if self.photo["working_copy_path"] and not os.path.exists(self.original_abs):
            source_guard = working_copy_publication_guard()
        with source_guard:
            return self._select_and_load_source()

    def _source_recipe(self) -> JsonDict:
        """The recipe ``_recipe_render_source`` selects the source with.

        Resolve the source with the actual recipe (not None) so
        _recipe_render_source applies its RAW-primary gating: a RAW photo
        with a legacy JPEG working copy must use the RAW source here too, so
        the in-progress edit preview matches the saved preview/export bytes
        from the highlight-preserving decode. Auto Tone strips tonal
        adjustments to sample neutral pixels; for a RAW primary that can
        leave recipe empty, which would normally short-circuit
        _recipe_render_source to the canonical working copy. Pass a sentinel
        non-empty recipe in that case so the same RAW-primary gating applies
        and analysis reads the highlight-preserved RAW decode rather than
        clipped legacy working-copy bytes. The same sentinel applies when the
        request asks for more pixels than the (size-capped) working copy
        holds — the editor's 100% zoom requests a native-resolution render,
        and short-circuiting to a 4096-capped working copy would silently
        serve half-resolution pixels as "1:1".
        """
        from edit_recipe import SCHEMA_VERSION
        from image_loader import RAW_EXTENSIONS

        photo = self.photo
        recipe = self.recipe
        source_recipe = recipe
        if not recipe:
            from render_source import working_copy_satisfies_recipe_render

            undersized_wc = photo["working_copy_path"] and (
                not working_copy_satisfies_recipe_render(
                    photo, recipe, self.size, self.vireo_dir,
                )
            )
            if (
                self.analysis or undersized_wc
                or os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
            ):
                source_recipe = {"version": SCHEMA_VERSION}
        return source_recipe

    def _select_and_load_source(self) -> Image.Image | FloatImage | None:
        from image_loader import (
            RAW_DECODE_LINEAR,
            RAW_EXTENSIONS,
            load_image,
        )

        photo = self.photo
        folder_row = self.folder_row
        source_recipe = self._source_recipe()
        canonical, using_working_copy = _recipe_render_source(
            photo, source_recipe, self.size, self.vireo_dir,
            {folder_row["id"]: folder_row["path"]},
        )
        selected_ext = os.path.splitext(canonical)[1].lower()
        self.canonical = canonical
        self.using_working_copy = using_working_copy
        self.selected_ext = selected_ext
        self.source_failure_current = (
            not using_working_copy
            and selected_ext in RAW_EXTENSIONS
            and _has_current_working_copy_failure(
                photo,
                self.vireo_dir,
                trust_existing_working_copy=False,
                live_source_path=canonical,
                folder_path=folder_row["path"],
            )
        )
        raw_decode = (
            RAW_DECODE_LINEAR
            if selected_ext in RAW_EXTENSIONS
            else None
        )
        load_kwargs = {"raw_decode": raw_decode} if raw_decode else {}
        self.native_dims = _recipe_source_dimensions(photo)
        self.load_max_size = self._source_load_max_size()
        img = None
        if not self.source_failure_current:
            if using_working_copy:
                # Record access on the working copy whenever we
                # read it as an edit-preview source. Without the
                # touch the interactive editor's repeated
                # ``/edit-preview`` requests never advance the
                # WC's recency and an actively edited photo
                # stays the oldest eviction candidate. The touch
                # runs under the guard because it races
                # ``_evict_once``'s identity check, which would
                # otherwise skip this file as "replaced" and
                # silently overshoot a lowered quota.
                #
                # The decode stays OUTSIDE the guard: it is a
                # process-wide lock and the editor fires these
                # on every slider move, so holding it across
                # Pillow would serialize the whole app's image
                # reads behind one preview. If eviction unlinks
                # the copy in the exists/open window, ``img`` is
                # None and the original-source retry below
                # recovers. The offline-only ``source_guard``
                # below still wraps the decode for the case
                # where the WC is the only local source; the
                # guard is an RLock, so the touch reentering it
                # from there is safe.
                with working_copy_publication_guard():
                    touch_working_copy_access(canonical)
            with cache_raw_reads(self.vireo_dir):
                img = load_image(
                    canonical, max_size=self.load_max_size, **load_kwargs,
                )
        return img

    def _source_load_max_size(self) -> int | None:
        """The long edge to decode the selected source at.

        A cropped output needs more source pixels than its requested long
        edge. Scale the source request by the crop ratio, then let the recipe
        renderer crop and cap the result to ``size``. At 100% this naturally
        reaches the full source and stays truly 1:1 without forcing a native
        decode for every fitted slider update.
        """
        from image_loader import RAW_EXTENSIONS
        from render_source import rendered_recipe_long_edge

        size = self.size
        recipe = self.recipe
        canonical = self.canonical
        load_max_size = size
        if self.apply_crop and recipe.get("crop"):
            selected_dims = self.native_dims
            try:
                from PIL import Image as _PILImage

                if self.selected_ext not in RAW_EXTENSIONS:
                    with _PILImage.open(canonical) as selected_image:
                        candidate_dims = _image_size_after_exif_orientation(
                            selected_image,
                        )
                    if all(candidate_dims):
                        selected_dims = candidate_dims
            except Exception:
                # broad: some RAW formats cannot be opened by Pillow. Their
                # stored native dimensions remain the best available
                # decode bound.
                log.debug("Could not read dimensions of %s", canonical, exc_info=True)
            if all(selected_dims):
                selected_source_long = max(selected_dims)
                rendered_long = rendered_recipe_long_edge(
                    selected_dims[0], selected_dims[1], recipe,
                )
                if rendered_long > 0:
                    load_max_size = min(
                        selected_source_long,
                        int(math.ceil(
                            size * selected_source_long / rendered_long
                        )),
                    )
            else:
                load_max_size = None
        return load_max_size

    def retry_original_source(self) -> Image.Image | FloatImage | None:
        """Decode the original after the working copy vanished; may be None.

        Quota enforcement can unlink the selected working copy after
        _recipe_render_source returned but before load_image opens it. Retry
        the original source once so an otherwise healthy edit preview does
        not become a transient 500 during eviction; mirrors the crop and
        preview materializer recovery paths.
        """
        from image_loader import (
            RAW_DECODE_LINEAR,
            RAW_EXTENSIONS,
            load_image,
        )

        original_abs = self.original_abs
        img = None
        original_ext = os.path.splitext(original_abs)[1].lower()
        original_is_raw = original_ext in RAW_EXTENSIONS
        original_failure_current = (
            original_is_raw
            and _has_current_working_copy_failure(
                self.photo,
                self.vireo_dir,
                trust_existing_working_copy=False,
                live_source_path=original_abs,
                folder_path=self.folder_row["path"],
            )
        )
        if (
            os.path.abspath(original_abs)
            != os.path.abspath(self.canonical)
            and os.path.isfile(original_abs)
            and not original_failure_current
        ):
            fallback_raw_decode = (
                RAW_DECODE_LINEAR
                if original_is_raw else None
            )
            fallback_kwargs = (
                {"raw_decode": fallback_raw_decode}
                if fallback_raw_decode else {}
            )
            with cache_raw_reads(self.vireo_dir):
                img = load_image(
                    original_abs,
                    max_size=self.load_max_size,
                    **fallback_kwargs,
                )
            if img is not None:
                self.canonical = original_abs
                self.selected_ext = original_ext
                self.using_working_copy = False
        return img

    def replace_undersized_raw_decode(self, img: Image.Image | FloatImage) -> Image.Image | FloatImage | None:
        """Swap an undersized RAW decode for the companion JPEG if larger.

        _load_raw falls back to an embedded camera JPEG when libraw can't
        demosaic; that preview is often a fraction of sensor resolution, so
        non-None can still be undersized. Mirror serve_preview's cache-miss
        undersized check so the in-progress editor doesn't render against a
        clipped downscaled preview when a full-size companion JPEG is sitting
        next to the RAW.
        """
        from image_loader import load_image

        photo = self.photo
        expected_w, expected_h = _scaled_recipe_source_dimensions(
            photo, self.load_max_size,
        )
        if _image_is_smaller_than_expected(img, expected_w, expected_h):
            companion_rel = photo["companion_path"]
            if companion_rel:
                companion_abs = os.path.join(
                    self.folder_row["path"], companion_rel,
                )
                if (
                    os.path.exists(companion_abs)
                    and companion_abs != self.canonical
                ):
                    companion_img = load_image(
                        companion_abs, max_size=self.load_max_size,
                    )
                    if companion_img is not None and _companion_image_can_replace_raw_result(
                        companion_img, img, expected_w, expected_h,
                    ):
                        log.info(
                            "RAW decode for photo %s edit-preview "
                            "returned undersized embedded preview "
                            "(%dx%d, expected %dx%d); falling "
                            "back to companion JPEG",
                            self.photo_id, img.size[0], img.size[1],
                            expected_w, expected_h,
                        )
                        img.close()
                        img = companion_img
                        self.canonical = companion_abs
                    elif companion_img is not None:
                        companion_img.close()
        return img

    def load_companion_after_raw_failure(self) -> Image.Image | None:
        """Decode the companion JPEG after the RAW failed; may be None.

        Same companion fallback as serve_preview's cache-miss path: an
        unsupported RAW shouldn't kill the in-progress edit preview when a
        usable companion JPEG sits next to it.
        """
        from image_loader import load_image

        img = None
        companion_rel = self.photo["companion_path"]
        if companion_rel:
            companion_abs = os.path.join(self.folder_row["path"], companion_rel)
            if (
                os.path.exists(companion_abs)
                and companion_abs != self.canonical
            ):
                log.info(
                    "RAW decode failed for photo %s edit-preview; "
                    "falling back to companion JPEG", self.photo_id,
                )
                _record_working_copy_failure(self.db, self.photo, self.canonical)
                img = load_image(companion_abs, max_size=self.load_max_size)
                if img is not None:
                    self.canonical = companion_abs
        return img

    def detail_scale(self) -> float | None:
        """The detail-pass scale of the saved, cropped render.

        A tighter crop must not make the saved output's sharpening or noise
        reduction stronger than a preview of the uncropped frame showed.
        """
        from image_edits import detail_render_scale
        from render_source import rendered_recipe_long_edge

        native_dims = self.native_dims
        if not (native_dims and native_dims[0] and native_dims[1]):
            return None
        saved_native_long = float(rendered_recipe_long_edge(
            native_dims[0], native_dims[1], self.recipe,
        ))
        if saved_native_long <= 0:
            return None
        saved_rendered_long = min(float(self.size), saved_native_long)
        return detail_render_scale(
            (saved_rendered_long, saved_rendered_long), native_dims, self.recipe,
        )

    def render(self, img: Image.Image | FloatImage) -> Image.Image | FloatImage:
        """Apply the display recipe to the decoded source."""
        import local_masks
        from image_edits import apply_recipe_to_loaded_image

        return apply_recipe_to_loaded_image(
            img, self.display_recipe, max_size=self.size,
            camera_metadata=self.photo,
            native_size=self.native_dims,
            detail_scale=self.detail_scale(),
            local_mask=local_masks.load_snapshot(self.vireo_dir, self.photo_id, self.display_recipe),
        )


# Which file supplied an edit preview's pixels. ``raw`` is the only linear
# source; every other origin is display-encoded (sRGB) pixels.
SOURCE_ORIGIN_RAW = 'raw'
SOURCE_ORIGIN_EMBEDDED = 'embedded'
SOURCE_ORIGIN_COMPANION = 'companion'
SOURCE_ORIGIN_WORKING_COPY = 'working_copy'
SOURCE_ORIGIN_ORIGINAL = 'original'


def edit_source_origin(edit: EditSource, source: Image.Image | FloatImage) -> str:
    """Name the file whose pixels ``edit.load()`` returned as ``source``.

    ``raw``: sensor data demosaiced from the RAW original. ``embedded``: the
    camera JPEG inside a RAW whose sensor data libraw could not decode.
    ``working_copy``: Vireo's working-copy JPEG. ``companion``: the JPEG
    paired with the original. ``original``: a non-RAW original.

    Decided from the decoded result and the path the recovery steps ended
    on, not from the file first selected: a RAW path yields ``raw`` only
    when the decode came back linear.
    """
    from float_image import FloatImage
    from image_loader import RAW_EXTENSIONS

    if isinstance(source, FloatImage) and source.encoding == 'linear':
        return SOURCE_ORIGIN_RAW
    supplied = os.path.abspath(edit.canonical)
    working_copy = edit.photo['working_copy_path']
    if working_copy and supplied == os.path.abspath(os.path.join(edit.vireo_dir or '', working_copy)):
        return SOURCE_ORIGIN_WORKING_COPY
    if supplied != os.path.abspath(edit.original_abs):
        return SOURCE_ORIGIN_COMPANION
    if os.path.splitext(supplied)[1].lower() in RAW_EXTENSIONS:
        return SOURCE_ORIGIN_EMBEDDED
    return SOURCE_ORIGIN_ORIGINAL
