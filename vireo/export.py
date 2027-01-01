"""Photo export with resize, quality control, and template-based naming."""

import contextlib
import hashlib
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid

from config import config_value
from edit_recipe import recipe_to_json
from export_metadata import (
    SPECIES_FIELDS,
    filename_species,
    is_place_point,
    species_for_export,
    species_keywords,
    timestamp_parts,
)
from export_metadata import export_metadata_args as _export_metadata_args
from image_edits import apply_recipe_to_loaded_image
from image_loader import RAW_DECODE_CAMERA_RENDERED, RAW_DECODE_LINEAR, RAW_EXTENSIONS, load_image
from proc import no_window_kwargs
from render_source import (
    companion_image_can_replace_raw_result,
    image_is_smaller_than_expected,
    rendered_recipe_long_edge,
    scaled_recipe_source_dimensions,
)
from render_source import (
    image_size_after_exif_orientation as _image_size_after_exif_orientation,
)
from render_source import (
    recipe_source_dimensions as _recipe_source_dimensions,
)
from services import export_history
from working_copy_cache import working_copy_publication_guard

log = logging.getLogger(__name__)

# Characters not allowed in filenames (covers Windows + macOS + Linux)
_UNSAFE_RE = re.compile(r'[<>:"/|?*\\]')
_WINDOWS_RESERVED_SUBFOLDER_RE = re.compile(
    r"^(?:con|prn|aux|nul|conin\$|conout\$|com[1-9¹²³]|lpt[1-9¹²³])(?:\..*)?$",
    re.IGNORECASE,
)
_OUTPUT_FORMATS = {
    "jpg": {"extension": "jpg", "pil_format": "JPEG", "quality": True},
    "jpeg": {"extension": "jpg", "pil_format": "JPEG", "quality": True},
    "png": {"extension": "png", "pil_format": "PNG", "quality": False},
    "tif": {"extension": "tiff", "pil_format": "TIFF", "quality": False},
    "tiff": {"extension": "tiff", "pil_format": "TIFF", "quality": False},
}
EXPORT_METADATA_FIELDS = frozenset({
    "species",
    "common_name",
    "scientific_name",
    "capture_date",
    "capture_time",
    "rating",
    "location",
    "camera",
    "export_id",
})


class ExportPreflightError(RuntimeError):
    """Raised when collision behavior cannot be verified safely."""


def reveal_exported_files(paths):
    """Show successful exports in the platform's file manager.

    A single export is selected when the platform supports it. For a batch,
    open each resolved output directory so the user is not sent to an image
    viewer and exports beside originals remain discoverable across folders.
    Returns true when every file-manager command was dispatched successfully.
    """
    existing_paths = [
        os.path.abspath(path)
        for path in paths or []
        if path and os.path.isfile(path)
    ]
    if not existing_paths:
        return False

    if len(existing_paths) == 1:
        return _reveal_targets(existing_paths, is_directory=False)
    return reveal_export_folders(os.path.dirname(path) for path in existing_paths)


def reveal_export_folders(paths):
    """Open each output folder once, in export order."""
    return _reveal_targets(dict.fromkeys(paths), is_directory=True)


def _reveal_targets(targets, *, is_directory):
    if not targets:
        return False
    all_revealed = True
    for target in targets:
        if is_directory and not os.path.isdir(target):
            all_revealed = False
            continue
        try:
            if sys.platform == "darwin":
                command = (
                    ["open", "--", target]
                    if is_directory
                    else ["open", "-R", "--", target]
                )
            elif sys.platform.startswith("win"):
                command = (
                    ["explorer", target]
                    if is_directory
                    else ["explorer", f"/select,{target}"]
                )
            else:
                folder = target if is_directory else os.path.dirname(target)
                command = ["xdg-open", os.path.abspath(folder)]
            result = subprocess.run(
                command,
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
                **no_window_kwargs(),
            )
            # Explorer commonly returns 1 even after opening successfully.
            if not sys.platform.startswith("win") and result.returncode != 0:
                all_revealed = False
        except (OSError, subprocess.TimeoutExpired):
            all_revealed = False
    return all_revealed


def open_with_default_app(path):
    """Open an existing file in the platform's default app; true on success.

    A published site's ``index.html`` opens in the default web browser.
    """
    target = os.path.abspath(path)
    if not os.path.isfile(target):
        return False
    try:
        if sys.platform.startswith("win"):
            os.startfile(target)  # type: ignore[attr-defined]  # Windows only
            return True
        command = ["open", "--", target] if sys.platform == "darwin" else ["xdg-open", target]
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=5, check=False,
            **no_window_kwargs(),
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def sanitize_filename(name):
    """Replace filesystem-unsafe characters with underscores."""
    return _UNSAFE_RE.sub("_", name)


def normalize_output_format(output_format):
    """Return export format metadata for a user/API format value."""
    fmt = str(output_format or "jpg").strip().lower()
    if fmt not in _OUTPUT_FORMATS:
        supported = ", ".join(sorted({"jpg", "png", "tiff"}))
        raise ValueError(f"format must be one of: {supported}")
    return _OUTPUT_FORMATS[fmt]


def normalize_quality(quality, default=92):
    """Return an integer JPEG quality in Pillow's accepted 1-100 range."""
    if quality in (None, ""):
        quality = default
    if isinstance(quality, bool):
        raise ValueError("quality must be an integer from 1 to 100")
    try:
        value = int(quality)
    except (TypeError, ValueError) as exc:
        raise ValueError("quality must be an integer from 1 to 100") from exc
    if value < 1 or value > 100:
        raise ValueError("quality must be an integer from 1 to 100")
    return value


def normalize_metadata_fields(fields):
    """Validate and deduplicate requested export metadata fields."""
    if fields in (None, ""):
        return []
    if not isinstance(fields, (list, tuple, set)):
        raise ValueError("metadata_fields must be a list")
    normalized = []
    for field in fields:
        if not isinstance(field, str) or field not in EXPORT_METADATA_FIELDS:
            supported = ", ".join(sorted(EXPORT_METADATA_FIELDS))
            raise ValueError(f"metadata_fields entries must be one of: {supported}")
        if field not in normalized:
            normalized.append(field)
    return normalized


def export_metadata_selection(fields):
    """Describe the explicit selection, including an intentional empty one."""
    fields = normalize_metadata_fields(fields)
    labels = {
        "species": "Species keywords", "common_name": "Common names",
        "scientific_name": "Scientific names", "capture_date": "Capture date",
        "capture_time": "Capture time", "rating": "Rating",
        "location": "Location (GPS)", "camera": "Camera & exposure", "export_id": "Export ID",
    }
    return {
        "requested_fields": fields,
        "metadata_free": not fields,
        "description": (
            ", ".join(labels[field] for field in fields)
            if fields else "None selected — metadata-free export"
        ),
    }


class _ExportMetadataReport:
    """Count photo/category outcomes independently of image creation.

    A category is available when at least one assignment can be generated.
    Missing values within a category (e.g. an unknown lens) are never invented.
    Unreached photos remain not_attempted, including render failures/cancellation.
    """

    def __init__(self, fields, photo_count):
        self.summary = export_metadata_selection(fields)
        self.summary["categories"] = {
            field: {"requested": photo_count, "unavailable": 0, "written": 0,
                    "failed": 0, "not_attempted": photo_count}
            for field in fields
        }
        self.pending = {}

    def prepare(self, path, photo, species, camera, location, *, source_metadata=None, report=None, export_id=None):
        fields = self.summary["requested_fields"]
        # Generate the complete command first, including combined date/time tags.
        # The report dict carries per-field provenance for the real command;
        # availability probes must not overwrite it.
        args = _export_metadata_args(
            fields, photo, species, camera, location,
            source_metadata=source_metadata, report=report,
        )
        assignments = set(args)
        available = []
        for field in fields:
            if field == "export_id":
                # Generated per finished copy. The random ID is intentionally
                # outside the deterministic preview of the source metadata.
                args.append("-XMP-xmpMM:InstanceID=xmp.iid:" + export_id)
                available.append(field)
                if report is not None:
                    report["export_id"] = "generated"
                continue
            if field in SPECIES_FIELDS:
                # A common name and a catalog tag can share one keyword.
                present = any(species_keywords(species, field))
            else:
                without_field = _export_metadata_args(
                    [other for other in fields if other != field], photo, species, camera, location,
                    source_metadata=source_metadata,
                )
                # Date and time can enable an assignment together.
                present = bool(assignments.difference(without_field))
            if present:
                available.append(field)
            else:
                counts = self.summary["categories"][field]
                counts["unavailable"] += 1
                counts["not_attempted"] -= 1
        self.pending[path] = available
        return args

    def finish(self, path, success):
        for field in self.pending.pop(path, []):
            counts = self.summary["categories"][field]
            counts["written" if success else "failed"] += 1
            counts["not_attempted"] -= 1


DEFAULT_EXPORT_SUBFOLDER = "exported"

MAX_EXPORT_SUBFOLDER_LEN = 120
# Cross-platform component byte cap. ext4/HFS+/APFS all limit a path
# component to 255 bytes, so multi-byte names (CJK, emoji) that pass the
# character count above can still be uncreatable. Leave a small margin
# below 255 so a following extension doesn't push a rendered file name
# over on the odd filesystem that measures per-component encoded lengths.
MAX_EXPORT_SUBFOLDER_BYTES = 240


def normalize_subfolder_name(name):
    """Validate a user-chosen export subfolder name (one path component).

    ``None`` and blank strings fall back to the historical "exported"
    default so requests that never send the field keep their behavior.
    """
    if name is None:
        return DEFAULT_EXPORT_SUBFOLDER
    if not isinstance(name, str):
        raise ValueError("subfolder_name must be a string")
    name = name.strip()
    if not name:
        return DEFAULT_EXPORT_SUBFOLDER
    if len(name) > MAX_EXPORT_SUBFOLDER_LEN:
        raise ValueError(
            f"subfolder_name must be {MAX_EXPORT_SUBFOLDER_LEN} characters or fewer"
        )
    if len(name.encode("utf-8")) > MAX_EXPORT_SUBFOLDER_BYTES:
        raise ValueError(
            f"subfolder_name must be {MAX_EXPORT_SUBFOLDER_BYTES} bytes or fewer when encoded"
        )
    if name in (".", ".."):
        raise ValueError("subfolder_name must not be '.' or '..'")
    if name.endswith("."):
        raise ValueError("subfolder_name must not end with a period")
    if _WINDOWS_RESERVED_SUBFOLDER_RE.fullmatch(name):
        raise ValueError("subfolder_name must not be a reserved Windows device name")
    if _UNSAFE_RE.search(name) or any(ord(ch) < 32 for ch in name):
        raise ValueError(
            'subfolder_name must not contain path separators or < > : " | ? *'
        )
    return name


def normalize_max_size(max_size):
    """Validate the optional max long-edge resize; None disables resizing."""
    if max_size in (None, "", 0):
        return None
    if isinstance(max_size, bool):
        raise ValueError("max_size must be a positive integer")
    try:
        value = int(max_size)
    except (TypeError, ValueError) as exc:
        raise ValueError("max_size must be a positive integer") from exc
    if value < 1 or value > 50000:
        raise ValueError("max_size must be between 1 and 50000")
    return value


MAX_EXPORT_PRESET_NAME_LEN = 80

EXPORT_PRESET_SETTING_KEYS = frozenset({
    "destination",
    "export_to_subfolder",
    "subfolder_name",
    "reveal_after_export",
    "format",
    "max_size",
    "quality",
    "naming_template",
    "metadata_fields",
})


def normalize_export_preset_name(name):
    """Validate a saved-export-preset display name."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("preset name is required")
    name = name.strip()
    if len(name) > MAX_EXPORT_PRESET_NAME_LEN:
        raise ValueError(
            f"preset name must be {MAX_EXPORT_PRESET_NAME_LEN} characters or fewer"
        )
    # Names travel in the DELETE route path, so keep them URL-path safe.
    # Reject "." and ".." explicitly: encodeURIComponent leaves them
    # unchanged and browser URL resolution collapses the segment, so the
    # UI cannot address such a preset for deletion.
    if name in (".", ".."):
        raise ValueError("preset name must not be '.' or '..'")
    if "/" in name or "\\" in name or any(ord(ch) < 32 for ch in name):
        raise ValueError("preset name must not contain slashes or control characters")
    return name


def normalize_export_preset_settings(settings):
    """Validate and normalize a saved export preset's settings dict.

    Presets snapshot the full export dialog, so every field the
    /api/jobs/export endpoint accepts is validated here with the same
    rules, and unknown keys are rejected rather than silently stored.
    """
    if not isinstance(settings, dict):
        raise ValueError("preset settings must be an object")
    unknown = sorted(set(settings) - EXPORT_PRESET_SETTING_KEYS)
    if unknown:
        raise ValueError(f"unknown preset settings: {', '.join(unknown)}")

    destination = settings.get("destination", "")
    if not isinstance(destination, str):
        raise ValueError("destination must be a string")
    destination = destination.strip()
    if destination and not os.path.isabs(destination):
        raise ValueError("destination must be an absolute path")

    export_to_subfolder = settings.get("export_to_subfolder", False)
    if not isinstance(export_to_subfolder, bool):
        raise ValueError("export_to_subfolder must be a boolean")
    reveal_after_export = settings.get("reveal_after_export", False)
    if not isinstance(reveal_after_export, bool):
        raise ValueError("reveal_after_export must be a boolean")

    naming_template = settings.get("naming_template", "{original}")
    if not isinstance(naming_template, str):
        raise ValueError("naming_template must be a string")
    naming_template = naming_template.strip() or "{original}"

    raw_subfolder_name = settings.get("subfolder_name")
    if export_to_subfolder:
        subfolder_name = normalize_subfolder_name(raw_subfolder_name)
    else:
        # A disabled subfolder value is inert at export time. Preserve a
        # valid dormant name for later toggling, but normalize invalid stale
        # UI/config values to the safe default instead of rejecting the
        # whole preset.
        try:
            subfolder_name = normalize_subfolder_name(raw_subfolder_name)
        except ValueError:
            subfolder_name = DEFAULT_EXPORT_SUBFOLDER

    return {
        "destination": destination,
        "export_to_subfolder": export_to_subfolder,
        "subfolder_name": subfolder_name,
        "reveal_after_export": reveal_after_export,
        "format": normalize_output_format(settings.get("format", "jpg"))["extension"],
        "max_size": normalize_max_size(settings.get("max_size")),
        "quality": normalize_quality(settings.get("quality", 92)),
        "naming_template": naming_template,
        "metadata_fields": normalize_metadata_fields(settings.get("metadata_fields")),
    }


def resolve_template(template, photo, species=None, seq=1, *, scientific_name=None):
    """Resolve a naming template against photo metadata.

    Args:
        template: naming template with {variable} placeholders
        photo: dict with filename, timestamp, rating, folder_name
        species: species name string or None (falls back to "unknown")
        seq: sequence number (1-based)
        scientific_name: linked name for the same species, if available

    Returns:
        Resolved path string (may contain '/' for subdirectories)
    """
    stem = os.path.splitext(photo["filename"])[0]
    ts = photo.get("timestamp") or ""

    if ts:
        date_part = ts[:10]
        time_part = ts[11:19].replace(":", "") if len(ts) >= 19 else "000000"
    else:
        date_part = "unknown-date"
        time_part = "000000"

    species_name = species or "unknown"

    replacements = {
        "original": stem,
        "date": date_part,
        "datetime": f"{date_part}_{time_part}",
        "species": sanitize_filename(species_name),
        "scientific_name": sanitize_filename(scientific_name or "unknown"),
        "rating": str(photo.get("rating") or 0),
        "seq": f"{seq:04d}",
        "folder": sanitize_filename(photo.get("folder_name") or ""),
    }

    # A filename or catalog tag can itself contain braces. Expand only
    # tokens the photographer actually put in the template.
    return re.sub(r"\{([a-z_]+)\}", lambda m: replacements.get(m[1], m[0]), template)


def _select_pinned_export_source(
    photo, vireo_dir, folders, load_selected_source, *, recipe, exif_data,
    max_size, wc_max,
):
    """Select a source, decoding offline working copies under their guard."""
    folder_path = folders.get(photo["folder_id"], "")
    original_abs = os.path.join(folder_path, photo["filename"]) if folder_path else ""
    wc_rel = photo["working_copy_path"]
    wc_abs = os.path.join(vireo_dir, wc_rel) if wc_rel else None
    pin_offline_working_copy = bool(
        wc_abs and not os.path.isfile(original_abs)
    )
    source_guard = (
        working_copy_publication_guard()
        if pin_offline_working_copy else contextlib.nullcontext()
    )
    pinned_img = None
    pinned_source_is_raw = False
    pinned_decode_attempted = False
    with source_guard:
        source_path = _select_export_source(
            photo=photo,
            folder_path=folder_path,
            folders=folders,
            recipe=recipe,
            max_size=max_size,
            wc_max=wc_max,
            vireo_dir=vireo_dir,
            exif_data=exif_data,
        )
        if source_path and not os.path.isfile(source_path):
            # A working copy can be evicted between _select_export_source
            # returning and this pre-loop existence check (concurrent
            # scanner/on-demand write, a config-driven quota shrink).
            # Fall back to the primary source so a photo whose original
            # is on disk is never dropped as "source file missing" merely
            # because its resized-export shortcut vanished mid-flight.
            fallback = _fallback_source_after_wc_eviction(
                source_path, photo, folder_path, vireo_dir,
            )
            if fallback:
                log.info(
                    "Working copy %s evicted before export of %s; using "
                    "primary source %s",
                    source_path, photo["filename"], fallback,
                )
                source_path = fallback
        if (
            pin_offline_working_copy
            and source_path
            and os.path.abspath(source_path) == os.path.abspath(wc_abs)
            and os.path.isfile(source_path)
        ):
            # The original volume is offline, so retry-to-original cannot
            # recover if quota eviction wins after source selection. Keep
            # the working copy pinned through validation and decode; the
            # resulting PIL image is independent of the path afterward.
            pinned_decode_attempted = True
            pinned_img, pinned_source_is_raw = load_selected_source(
                source_path,
            )
    return source_path, pinned_img, pinned_source_is_raw, pinned_decode_attempted


def _export_raw_companion(img, photo, folder_path, recipe, max_size,
                         load_max_size, exif_data):
    """Replace failed or undersized RAW pixels with a sufficient companion."""
    # RAW decode either failed outright (`img is None`) or
    # silently fell back to the embedded JPEG. ``_load_raw``
    # returns ``raw.extract_thumb()`` when libraw cannot
    # demosaic the RAW; that preview can be much smaller than
    # the full-size companion JPEG, so the export would
    # quietly produce undersized bytes for unsupported RAW+JPEG
    # files. Compare *both* loaded dimensions against the
    # source's expected dimensions (capped by
    # ``load_max_size`` when set) — a long-edge-only check
    # accepts e.g. 6000x3376 embedded previews for 6000x4000
    # photos, dropping short-edge content.
    needs_companion = img is None
    expected_w, expected_h = 0, 0
    if img is not None:
        expected_w, expected_h = scaled_recipe_source_dimensions(
            photo, load_max_size, exif_data,
        )
        if image_is_smaller_than_expected(img, expected_w, expected_h):
            needs_companion = True
    if needs_companion:
        companion_fallback = _companion_can_satisfy_export(
            photo, folder_path, recipe, max_size,
            exif_data=exif_data, skip_raw_primary=False,
        )
        if companion_fallback:
            companion_img = load_image(
                companion_fallback, max_size=load_max_size,
            )
            # Prefer companion when it covers img on both
            # axes — a long-edge-only check misses cases
            # like a 6000x3376 embedded preview "tying" a
            # 6000x4000 sidecar and losing the short-edge
            # content.
            if companion_image_can_replace_raw_result(
                companion_img, img, expected_w, expected_h,
            ):
                if img is None:
                    log.info(
                        "RAW decode failed for %s; falling back "
                        "to companion JPEG",
                        photo["filename"],
                    )
                else:
                    log.info(
                        "RAW decode fell back to undersized "
                        "embedded JPEG (%dx%d, expected %dx%d) "
                        "for %s; using companion JPEG (%dx%d) "
                        "instead",
                        img.size[0], img.size[1],
                        expected_w, expected_h,
                        photo["filename"],
                        companion_img.size[0],
                        companion_img.size[1],
                    )
                    img.close()
                img = companion_img
            elif companion_img is not None:
                companion_img.close()
    return img


#: Set in a rendered image's ``info`` when its edit was applied to the camera's
#: JPEG because the RAW data could not be decoded.
_CAMERA_JPEG = "vireo_camera_jpeg"


def used_camera_jpeg(img):
    """Whether an edited RAW photo was rendered from the camera's 8-bit JPEG.

    The edit was adjusted on the RAW data, which holds more highlight and
    shadow detail, so brightness can differ from the edit preview.
    """
    return bool(img.info.get(_CAMERA_JPEG))


def camera_jpeg_report(filenames):
    """Job result fields naming the edited photos rendered from the camera's JPEG."""
    if not filenames:
        return {}
    return {"camera_jpeg_count": len(filenames), "camera_jpeg_files": filenames[:20]}


def load_export_image(photo, vireo_dir, folders, *, recipe=None, exif_data=None,
                      max_size=None, wc_max=4096, output_ext="jpg"):
    """Load the final export pixels, including edits and source fallbacks.

    The caller owns the returned image and must close it. Both photo exports
    and website publishing use this renderer so working-copy sizing, RAW
    fallback, and local masks stay consistent. ``used_camera_jpeg`` tells
    whether an edited RAW had to be rendered from the camera's JPEG.
    """
    pid = photo["id"]
    # A TIFF requested from a RAW should retain sensor precision even when no
    # edits are saved. Use the same linear decode as an edited RAW.
    if (
        not recipe and output_ext in ("tif", "tiff")
        and os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
    ):
        recipe = {"version": 1}
    folder_path = folders.get(photo["folder_id"], "")
    load_max_size = (
        None if recipe and recipe.get("crop") else (max_size or None)
    )

    def _load_selected_source(
        path, *, _recipe=recipe, _load_max_size=load_max_size,
    ):
        is_raw = os.path.splitext(path)[1].lower() in RAW_EXTENSIONS
        if not is_raw:
            return load_image(path, max_size=_load_max_size), False
        raw_decode = RAW_DECODE_LINEAR if _recipe else RAW_DECODE_CAMERA_RENDERED
        from raw_cache import cache_raw_reads

        with cache_raw_reads(vireo_dir):
            return load_image(path, max_size=_load_max_size, raw_decode=raw_decode), True

    source_path, pinned_img, pinned_source_is_raw, pinned_decode_attempted = (
        _select_pinned_export_source(
            photo, vireo_dir, folders, _load_selected_source, recipe=recipe,
            exif_data=exif_data, max_size=max_size, wc_max=wc_max,
        )
    )
    if (
        not source_path
        or (pinned_img is None and not os.path.isfile(source_path))
    ):
        raise FileNotFoundError("source file missing")

    img = None
    try:
        if pinned_decode_attempted:
            img = pinned_img
            source_is_raw = pinned_source_is_raw
        else:
            img, source_is_raw = _load_selected_source(source_path)
        if img is None:
            fallback_source = _fallback_source_after_wc_eviction(
                source_path, photo, folder_path, vireo_dir,
            )
            if fallback_source:
                log.info(
                    "Working copy for %s vanished mid-export; "
                    "falling back to original %s",
                    photo["filename"], fallback_source,
                )
                source_path = fallback_source
                img, source_is_raw = _load_selected_source(source_path)
        # A linear decode is sensor data. Anything else is a JPEG fallback.
        camera_jpeg = bool(source_is_raw and recipe and getattr(img, "encoding", None) != "linear")
        if source_is_raw:
            img = _export_raw_companion(
                img, photo, folder_path, recipe, max_size, load_max_size,
                exif_data,
            )
        if img is None:
            raise ValueError("failed to load image")
        if recipe:
            import local_masks
            img = apply_recipe_to_loaded_image(
                img, recipe, max_size=max_size,
                camera_metadata={
                    **dict(photo),
                    "exif_data": exif_data if exif_data is not None else _photo_value(photo, "exif_data"),
                },
                native_size=_recipe_source_dimensions(photo, exif_data),
                local_mask=local_masks.load_snapshot(
                    vireo_dir, pid, recipe,
                ),
            )
        if camera_jpeg:
            log.warning("Applied the edit for %s to the camera's JPEG; its RAW data could not be decoded",
                        photo["filename"])
            img.info[_CAMERA_JPEG] = True
        return img
    except BaseException:  # broad: close the decoded image on any exit, then re-raise
        if img is not None:
            img.close()
        raise


def export_photos(db, vireo_dir, photo_ids, destination=None, options=None,
                  progress_cb=None, cancel_check=None, cancel_only_check=None, *, volumes=None):
    """Export photos with optional resize and renaming.

    Args:
        db: Database instance
        vireo_dir: path to ~/.vireo/
        photo_ids: list of photo IDs to export
        destination: absolute path to a shared output directory. When empty,
            each photo is exported beside its original.
        options: dict with keys:
            naming_template: str (default "{original}")
            max_size: int or None -- max long-edge pixels
            format: str -- output format: jpg, png, or tiff (default jpg)
            quality: int 1-100 (default 92)
            working_copy_max_size: int -- the cap used when generating
                working copies (default 4096); decides whether the
                working copy can satisfy the requested max_size.
            metadata_fields: list of metadata names to embed in each rendered
                file. Supported values are species, common_name, scientific_name, capture_date,
                capture_time, rating, location, camera, and export_id. The default is an
                empty list, preserving the existing metadata-free export.
            expected_content: dict -- photo id to the ``(path, content_key)``
                ``describe_export_files`` gave it. When any differs now, the
                run writes nothing and reports each changed photo; a file that
                appears at a path during the run fails that photo instead of
                renaming its output, and so does a source file that changes.
            export_to_subfolder: bool -- create a subfolder beneath the
                shared destination or each original photo's folder.
            subfolder_name: str -- name of that subfolder (a single path
                component, validated by ``normalize_subfolder_name``).
                Defaults to ``exported`` when omitted or blank.
            collect_files: bool -- include every exported path in the result.
                Defaults to false so large background exports keep a compact
                job result.
        progress_cb: optional callback(current, total, current_file)
        cancel_check: optional callable; stop before the next photo when true.
        cancel_only_check: non-parking cancellation probe for polling a live
            metadata subprocess. Defaults to cancel_check for existing callers.

    Returns:
        dict with the export count, errors, destination mode, and resolved
        output directories. ``destination`` remains a string for compatibility;
        when beside-original exports span multiple folders, the complete list
        is available in ``destinations``. A single successful output records
        its final path in ``single_file``. When collect_files is true, ``files``
        contains only successful output paths and is not guaranteed to remain
        positionally aligned with photo_ids. Metadata selections also return
        ``metadata_summary`` provenance/unavailable counts for successful files;
        collect_files adds per-output ``metadata_details``. Source precedence
        and format limitations are documented in docs/export-metadata.md.
    """
    return _PhotoExportBatch(
        db, vireo_dir, photo_ids, destination, options,
        progress_cb, cancel_check, cancel_only_check, volumes,
    ).run()


def _filename_subjects(entries, label):
    """A checklist chooses one focal bird even when the photo has multiple species."""
    return [{"name": label}] if label else entries


def _export_requested_path(photo, folder_path, photo_destination, template,
                          output_ext, species_list, seq_counters):
    """Allocate a sequence and return a contained output path, or None."""
    photo_info = {
        "filename": photo["filename"],
        "timestamp": photo["timestamp"],
        "rating": photo["rating"],
        "folder_name": os.path.basename(folder_path),
    }
    subject = filename_species(species_list, scientific="{scientific_name}" in template)
    names = dict(species=subject.get("name"), scientific_name=subject.get("scientific_name"))
    subdir_key = (
        photo_destination,
        os.path.dirname(resolve_template(template, photo_info, seq=0, **names)),
    )
    seq_counters.setdefault(subdir_key, 0)
    seq_counters[subdir_key] += 1
    rel_path = resolve_template(
        template, photo_info, seq=seq_counters[subdir_key], **names,
    )
    # Strip leading slashes/dots, then check the resolved path as templates
    # and directory symlinks must both stay within the destination.
    rel_path_safe = os.path.normpath(rel_path).lstrip(os.sep + ".")
    requested_path = os.path.join(photo_destination, rel_path_safe + f".{output_ext}")
    dest_real = os.path.realpath(photo_destination)
    requested_real = os.path.realpath(requested_path)
    dest_prefix = dest_real if dest_real.endswith(os.sep) else dest_real + os.sep
    if not requested_real.startswith(dest_prefix) and requested_real != dest_real:
        return None
    return requested_path


def _export_location_map(db, photo_ids):
    """Each photo's coordinates and named place, as export metadata writes them."""
    locations = db.locations.get_effective(photo_ids, verify_workspace=False)
    leaves = db.locations.get_photo_leaves(photo_ids)
    paths = db.locations.get_photo_paths(leaves)
    cached = db.locations.cached_place_details([
        row["place_id"] for row in leaves.values() if row["place_id"]
    ])
    for pid, row in leaves.items():
        locations.setdefault(pid, {}).update({
            "hierarchy": paths[pid], "place_id": row["place_id"],
            "place_details": cached.get(row["place_id"]),
        })
    return locations


#: The photo columns a render reads: its frame, its fallback companion, and the
#: camera and lens identity behind camera denoising and lens correction. The
#: photo's EXIF is the other input, and is digested whole.
RENDER_COLUMNS = (
    "filename", "extension", "width", "height", "companion_path", "camera_make", "camera_model",
    "iso", "lens", "focal_length", "aperture",
)


def _file_identity(path):
    """The file at ``path`` now, so that a replacement reads as another file.

    Inode and change time catch a rewrite that keeps the size and modification
    time. The content is not hashed: an export can name hundreds of RAW files
    on a network volume, and this runs three times per export.

    The device number is left out. macOS gives a network volume a new one each
    time it is mounted, and website publishing keeps these identities between
    runs, so every photo on the volume would read as replaced.
    """
    try:
        stat = os.stat(path)
    except (OSError, TypeError):
        return [path]
    return [path, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_ino]


def _source_identities(photo, folder_path, source_path):
    """The selected source and the companion a RAW render can fall back to."""
    companion = _photo_value(photo, "companion_path")
    return [
        _file_identity(source_path),
        _file_identity(os.path.join(folder_path, companion)) if companion else None,
    ]


def _export_content_key(photo, folder_path, source_path, recipe, exif_data, metadata_args):
    """A digest of everything that decides one output's pixels and metadata."""
    state = [
        _source_identities(photo, folder_path, source_path),
        [_photo_value(photo, column) for column in RENDER_COLUMNS],
        exif_data, recipe_to_json(recipe), metadata_args,
    ]
    return hashlib.sha256(json.dumps(state, default=str).encode()).hexdigest()[:16]


def describe_export_files(db, files, metadata_fields, recipe_overrides=None):
    """What each previewed output would carry, with a key over all of it.

    ``files`` are ``preview_export``'s entries. ``content_key`` digests the
    source files' identity, the edit, what the renderer reads from the catalog
    and the exact metadata values the export would write, so any catalog or
    file change that would alter an output alters its key.
    """
    ids = [entry["photo_id"] for entry in files]
    fields = normalize_metadata_fields(metadata_fields)
    photos = db.photos.get_by_ids(ids)
    species = species_for_export(db, ids)
    exif = _get_photo_exif_data(db, ids)
    camera = _get_photo_camera_data(db, ids) if "camera" in fields else {}
    locations = _export_location_map(db, ids)
    recipes = {**db.edits.get_photo_recipes(ids), **(recipe_overrides or {})}
    folders = db.workspace_folders.visible_folder_paths(db.catalog_key)

    def described(entry):
        pid = entry["photo_id"]
        location = locations.get(pid, {})
        edit = recipes.get(pid)
        metadata = _export_metadata_args(
            fields, photos[pid], species.get(pid, []), camera.get(pid, {}), location,
            source_metadata=exif.get(pid),
        )
        return {
            "photo_id": pid, "path": entry["path"], "edited": recipe_to_json(edit) is not None,
            "has_coordinates": location.get("latitude") is not None and location.get("longitude") is not None,
            "approximate_coordinates": is_place_point(location),
            "has_place_name": bool(location.get("hierarchy")),
            "content_key": _export_content_key(
                photos[pid], folders.get(photos[pid]["folder_id"], ""), entry["source_path"], edit,
                exif.get(pid), metadata,
            ),
        }

    return [described(entry) for entry in files]


class _PhotoExportBatch:
    """Per-run catalog inputs, output accounting, and metadata completion."""

    def __init__(self, db, vireo_dir, photo_ids, destination, options,
                 progress_cb, cancel_check, cancel_only_check, volumes=None):
        self.volumes = volumes
        self.vireo_dir = vireo_dir
        self.photo_ids = photo_ids
        self.destination = destination
        self.progress_cb = progress_cb
        self.cancel_check = cancel_check
        self.cancel_only_check = cancel_only_check
        options = options or {}
        self.ebird_names = options.get("ebird_names", {})
        self.output_quality = {}
        self.recipe_overrides = options.get("recipe_overrides") or {}
        self.automatic_ids = set(options.get("automatic_ids", []))
        self.template = options.get("naming_template", "{original}")
        self.max_size = options.get("max_size")
        if self.max_size is not None:
            self.max_size = int(self.max_size)
        self.format_info = normalize_output_format(
            options.get("format", options.get("output_format", "jpg"))
        )
        self.output_ext = self.format_info["extension"]
        self.quality = normalize_quality(options.get("quality", 92))
        try:
            self.wc_max = int(config_value(options, "working_copy_max_size"))
        except (ValueError, TypeError):
            self.wc_max = 4096
        self.metadata_fields = normalize_metadata_fields(options.get("metadata_fields"))
        self.subfolder = (
            normalize_subfolder_name(options.get("subfolder_name"))
            if options.get("export_to_subfolder") else ""
        )
        collect_files = bool(options.get("collect_files", False))
        self.expected_content = options.get("expected_content")
        self.previewed_sources = {}

        self.db = db
        self.record_history = options.get("record_history", True)
        self.version = options.get("export_version")
        self.preset = options.get("preset_name")
        self.settings = {
            "destination": str(destination or ""), "export_to_subfolder": bool(self.subfolder),
            "subfolder_name": self.subfolder or DEFAULT_EXPORT_SUBFOLDER,
            "format": self.output_ext, "quality": self.quality, "max_size": self.max_size,
            "metadata_fields": self.metadata_fields, "naming_template": self.template,
            "reveal_after_export": bool(options.get("reveal_after_export")),
        }
        if self.ebird_names:
            self.settings["publication"] = "eBird " + options["ebird_checklist"]
        self.outputs = {}
        self._load_catalog(db)

        # Track sequence numbers per subdirectory
        self.seq_counters = {}
        self.exported = 0
        self.single_file = None
        self.renamed_outputs = []
        self.camera_jpegs = []
        self.exported_files = [] if collect_files else None
        self.receipts = [] if options.get("collect_receipts") else None
        self.errors = []
        self.history_error_count = 0
        self.metadata_jobs = []
        self.metadata_report = _ExportMetadataReport(self.metadata_fields, len(self.photo_ids))
        self.metadata_reports = {}
        self.resolved_destinations = []
        self.resolved_destination_set = set()
        # Destinations that received at least one finished file. A destination is
        # resolved before its photo is written, so a folder whose only photo
        # failed is in resolved_destinations but not here.
        self.written_destination_set = set()
        self.metadata_job_destinations = {}

        # A custom destination is known even if every individual photo later
        # fails. Beside-original destinations are collected as each catalog folder
        # is resolved below because a single export can span several folders.
        if self.destination:
            custom_destination = (
                os.path.join(self.destination, self.subfolder) if self.subfolder else self.destination
            )
            custom_destination = os.path.normpath(custom_destination)
            self.resolved_destinations.append(custom_destination)
            self.resolved_destination_set.add(custom_destination)

    def _load_catalog(self, db):
        """Fetch catalog data once for the whole batch."""
        self.photos_map = db.photos.get_by_ids(self.photo_ids)
        self.folders = db.workspace_folders.visible_folder_paths(db.catalog_key)
        self.exif_data_map = _get_photo_exif_data(db, self.photo_ids)
        self.camera_data_map = (
            _get_photo_camera_data(db, self.photo_ids) if "camera" in self.metadata_fields else {}
        )
        self.location_map = (
            _export_location_map(db, self.photo_ids) if "location" in self.metadata_fields else {}
        )

        self.species_map = species_for_export(db, self.photo_ids)
        self.edit_recipes = db.edits.get_photo_recipes(self.photo_ids)
        self.edit_recipes.update(self.recipe_overrides)

    def run(self):
        """Export each photo, then finish queued metadata writes."""
        if self._refuse_changed_content():
            return self._result()
        if self.destination:
            os.makedirs(self.destination, exist_ok=True)
        for i, pid in enumerate(self.photo_ids):
            if self.cancel_check and self.cancel_check():
                break
            photo = self.photos_map.get(pid)
            if not photo:
                self.errors.append(f"Photo {pid} not found in database")
                if self.progress_cb:
                    self.progress_cb(i + 1, len(self.photo_ids), "")
                continue

            self._export_photo(photo)
            if self.progress_cb:
                self.progress_cb(i + 1, len(self.photo_ids), photo["filename"])
        self._finish_metadata()
        return self._result()

    def _refuse_changed_content(self):
        """Whether any photo differs from what the caller previewed.

        Compares the loaded catalog data this run renders from and the output
        paths it would use, so nothing is written when an edit, a metadata
        value, a source file or a name changed after the preview. Each changed
        photo is an error.
        """
        if self.expected_content is None:
            return False
        seq_counters = {}
        reservations = {}
        try:
            for pid in self.photo_ids:
                photo = self.photos_map.get(pid)
                planned = self._planned_output(photo, seq_counters, reservations) if photo is not None else None
                if planned is None or planned != self.expected_content.get(pid):
                    name = photo["filename"] if photo is not None else f"Photo {pid}"
                    self.errors.append(f"{name}: changed since the export was previewed; nothing was exported")
        finally:
            for group in reservations.values():
                for reservation in group:
                    reservation.close()
        return bool(self.errors)

    def _planned_output(self, photo, seq_counters, reservations):
        """This photo's ``(path, content key)`` now, or None when it would not be written."""
        pid = photo["id"]
        folder_path = self.folders.get(photo["folder_id"], "")
        recipe, exif_data = self.edit_recipes.get(pid), self.exif_data_map.get(pid)
        species = self.species_map.get(pid, [])
        # Taken before the key, so a change between the two fails the later check.
        self.previewed_sources[pid] = self._source_files(photo)
        source_path = self._source_path(photo)
        requested, _base, reason = _preview_requested_path(
            photo, folder_path, source_path, self.destination, self.subfolder, self.template,
            self.output_ext, _filename_subjects(species, self.ebird_names.get(pid)), seq_counters,
        )
        if reason:
            return None
        metadata = _export_metadata_args(
            self.metadata_fields, photo, species, self.camera_data_map.get(pid, {}),
            self.location_map.get(pid, {}), source_metadata=exif_data,
        )
        return (
            _reserve_preview_export_path(requested, reservations),
            _export_content_key(photo, folder_path, source_path, recipe, exif_data, metadata),
        )

    def _source_path(self, photo):
        pid = photo["id"]
        return _select_export_source(
            photo=photo, folder_path=self.folders.get(photo["folder_id"], ""), folders=self.folders,
            recipe=self.edit_recipes.get(pid), max_size=self.max_size, wc_max=self.wc_max,
            vireo_dir=self.vireo_dir,
            exif_data=self.exif_data_map.get(pid),
        )

    def _source_files(self, photo):
        """The identity of every file this photo's pixels can come from."""
        folder_path = self.folders.get(photo["folder_id"], "")
        return _source_identities(photo, folder_path, self._source_path(photo))

    def _claim_output(self, photo, out_path):
        """Open the output for pixels that are already decoded.

        With a preview, the files they came from must still be the previewed
        ones: checked after decoding, this also catches a source replaced or
        a working copy evicted while earlier photos rendered. Only the
        previewed path is written.
        """
        if self.expected_content is None:
            return _claim_export_path(out_path)
        if self._source_files(photo) != self.previewed_sources[photo["id"]]:
            raise ValueError("source file changed since the export was previewed")
        path = self.expected_content[photo["id"]][0]
        os.makedirs(os.path.dirname(path), exist_ok=True)
        try:
            return path, open(path, "xb")
        except FileExistsError:
            raise FileExistsError(f"{path} appeared after the export was previewed") from None

    def _export_photo(self, photo):
        """Resolve the destination for one photo."""
        pid = photo["id"]
        species_list = self.species_map.get(pid, [])

        folder_path = self.folders.get(photo["folder_id"], "")

        # Resolve this photo's destination. An empty shared destination means
        # "beside the original", so selections spanning folders stay beside
        # their respective originals instead of being collapsed together.
        destination_base = self.destination or folder_path
        if not destination_base:
            self.errors.append(f"{photo['filename']}: original folder unavailable")
            return
        if not self.destination and not self._source_read(
            photo, os.path.isdir, destination_base, failed=lambda exists: not exists,
        ):
            if self.cancel_check and self.cancel_check():
                return
            # Do not recreate an offline volume's catalog path on the local
            # filesystem merely because a working copy can still be read.
            self.errors.append(
                f"{photo['filename']}: original folder is offline "
                f"({destination_base})"
            )
            return
        photo_destination = (
            os.path.join(destination_base, self.subfolder)
            if self.subfolder else destination_base
        )
        photo_destination = os.path.normpath(photo_destination)
        if photo_destination not in self.resolved_destination_set:
            self.resolved_destinations.append(photo_destination)
            self.resolved_destination_set.add(photo_destination)

        self._write_photo(photo, species_list, photo_destination, folder_path)

    def _source_read(self, photo, read, *args, failed=None, **kwargs):
        """Retry only before claiming an output or writing export history."""
        if not self.volumes:
            return read(*args, **kwargs)
        return self.volumes.read(
            self.folders.get(photo["folder_id"]), read, *args,
            local=bool(self.destination and photo["working_copy_path"]),
            failed=failed, errors=(OSError, ValueError), **kwargs,
        )

    def _has_source(self, photo, folder_path):
        if folder_path and os.path.isfile(os.path.join(folder_path, photo["filename"])):
            return True
        source = self._source_path(photo)
        return bool(source and os.path.isfile(source))

    def _write_photo(self, photo, species_list, photo_destination, folder_path):
        """Render one derivative and count it or queue its requested metadata."""
        pid = photo["id"]
        # Load, resize, and save
        claimed_out_path = None
        try:
            # Preflight numbers existing sources, even if a later decode fails.
            # Only probe alternate sources when the original is unavailable.
            if "{seq}" in self.template and not self._source_read(
                photo, self._has_source, photo, folder_path, failed=lambda exists: not exists,
            ):
                if self.cancel_check and self.cancel_check():
                    return
                raise FileNotFoundError("source file missing")
            requested_out_path = _export_requested_path(
                photo, folder_path, photo_destination, self.template, self.output_ext,
                _filename_subjects(species_list, self.ebird_names.get(pid)), self.seq_counters,
            )
            if requested_out_path is None:
                raise ValueError("unsafe output path rejected")
            img = self._source_read(
                photo, load_export_image, photo, self.vireo_dir, self.folders, recipe=self.edit_recipes.get(pid),
                exif_data=self.exif_data_map.get(pid), max_size=self.max_size,
                wc_max=self.wc_max,
                output_ext=self.output_ext,
            )
            if img is None:
                return
            try:
                out_path, output_stream = self._claim_output(photo, requested_out_path)
                claimed_out_path = out_path
                self.outputs[out_path] = (pid, str(uuid.uuid4()), img.size, used_camera_jpeg(img))
                try:
                    if self.ebird_names:
                        self.output_quality[pid] = _save_ebird_jpeg(img, output_stream, self.quality)
                    else:
                        _save_export_image(img, output_stream, self.format_info, self.quality)
                finally:
                    output_stream.close()
            finally:
                img.close()
            if self.metadata_fields:
                try:
                    report = {}
                    metadata_args = self.metadata_report.prepare(
                        out_path,
                        photo,
                        species_list,
                        self.camera_data_map.get(pid, {}),
                        self.location_map.get(pid, {}),
                        source_metadata=self.exif_data_map.get(pid),
                        report=report, export_id=self.outputs[out_path][1],
                    )
                    self.metadata_reports[out_path] = {"photo_id": pid, "fields": report}
                except Exception:  # broad: remove the untagged output on any failure, then re-raise
                    # A checked metadata option is part of the requested
                    # output contract. Do not leave behind an apparently
                    # successful but silently untagged derivative.
                    with contextlib.suppress(OSError):
                        os.unlink(out_path)
                    raise
                if metadata_args:
                    self.metadata_jobs.append((out_path, photo["filename"], metadata_args))
                    self.metadata_job_destinations[out_path] = photo_destination
                else:
                    self._record_success(out_path, photo_destination)
            else:
                self._record_success(out_path, photo_destination)
            if out_path != requested_out_path:
                self.renamed_outputs.append({
                    "path": out_path,
                    "requested_name": os.path.basename(requested_out_path),
                    "export_name": os.path.basename(out_path),
                })
        except Exception as exc:  # broad: per-photo boundary; the failure is listed in the export's errors
            if claimed_out_path:
                with contextlib.suppress(OSError):
                    os.unlink(claimed_out_path)
            log.warning("Export failed for %s: %s", photo["filename"], exc, exc_info=True)
            self.errors.append(f"{photo['filename']}: {exc}")

    def _record_success(self, out_path, photo_destination):
        """Publish one history entry and count a finished output.

        Runs only after pixels and requested metadata succeed. A lone finished
        file is retained in ``single_file`` for manual reveal.
        """
        pid, export_id, size, camera_jpeg = self.outputs.pop(out_path)
        settings = self.settings
        if self.ebird_names:
            settings = dict(settings, quality=self.output_quality[pid])
            if os.path.getsize(out_path) >= 20_000_000:
                self.errors.append(f"{out_path} exceeds eBird’s 20 MB limit after metadata. Export at a smaller size.")
        if self.record_history:
            try:
                photo = self.photos_map[pid]
                export_history.record(
                    self.db, photo, self.folders[photo["folder_id"]], export_id, out_path, size,
                    {**settings, "automatic": True} if pid in self.automatic_ids else settings,
                    self.edit_recipes.get(pid), self.version, self.preset,
                )
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
                export_id = None
                # A catalog failure must never delete a finished image.
                log.warning("Could not save export history for %s", out_path, exc_info=True)
                self.history_error_count += 1
                self.errors.append(f"{out_path} was written but its export history could not be saved: {exc}")
        if self.receipts is not None:
            self.receipts.append(dict(photo_id=pid, id=export_id, path=out_path))
        self.metadata_report.finish(out_path, True)
        self.exported += 1
        if camera_jpeg:
            self.camera_jpegs.append(self.photos_map[pid]["filename"])
        self.single_file = out_path if self.exported == 1 else None
        self.written_destination_set.add(photo_destination)
        if self.exported_files is not None:
            self.exported_files.append(out_path)
        report = self.metadata_reports.get(out_path)
        if report is not None:
            report["written"] = True

    def _finish_metadata(self):
        """Count only metadata successes, retaining cancellation and pause boundaries."""
        if self.metadata_jobs:
            _count, metadata_errors, metadata_success_paths = _write_export_metadata_batch(
                self.metadata_jobs, cancel_check=self.cancel_only_check or self.cancel_check,
            )
            # The subprocess has exited, so a pending pause can now park safely.
            # Keep completed outputs in the result even if cancellation arrived.
            if self.cancel_check:
                self.cancel_check()
            self.errors.extend(metadata_errors)
            success_set = set(metadata_success_paths)
            for path, _filename, _args in self.metadata_jobs:
                if path in success_set:
                    self._record_success(path, self.metadata_job_destinations[path])
                else:
                    self.metadata_report.finish(path, False)
            # A failed metadata job's output cannot be reported as a rename even
            # when its cleanup unlink was silently swallowed (locked file on
            # Windows, destination permissions change). Track metadata success
            # explicitly rather than relying on os.path.isfile as a proxy.
            failed_metadata_paths = {out_path for out_path, _f, _a in self.metadata_jobs} - success_set
            if failed_metadata_paths:
                self.renamed_outputs = [r for r in self.renamed_outputs if r["path"] not in failed_metadata_paths]

    def _result(self):
        """Report successful outputs separately from resolved destinations."""
        # For the common one-directory case, make the long-standing singular field
        # useful even when the caller selected "beside originals" (whose request
        # value is intentionally empty). Multiple beside-original roots cannot be
        # represented honestly by one path, so retain the empty sentinel there and
        # expose every resolved root through ``destinations``.
        result_destination = (
            self.resolved_destinations[0]
            if len(self.resolved_destinations) == 1
            else self.destination
        )
        result = {
            "exported": self.exported,
            "renamed": len(self.renamed_outputs),
            "renames": [{key: value for key, value in rename.items() if key != "path"}
                        for rename in self.renamed_outputs[:20]],
            "errors": self.errors,
            "destination": result_destination,
            "destinations": self.resolved_destinations,
            "written_destinations": [
                path for path in self.resolved_destinations if path in self.written_destination_set
            ],
            "destination_mode": "custom" if self.destination else "original",
            "subfolder": self.subfolder,
            "metadata": self.metadata_report.summary,
            **camera_jpeg_report(self.camera_jpegs),
        }
        if self.history_error_count:
            result["history_error_count"] = self.history_error_count
        if self.single_file is not None:
            result["single_file"] = self.single_file
        if self.exported_files is not None:
            result["files"] = self.exported_files
        if self.receipts is not None:
            result["receipts"] = self.receipts
        if self.metadata_fields:
            result.update(self._metadata_result())
        return result

    def _metadata_result(self):
        """Aggregate provenance and missing fields only for finished outputs."""
        summary = {}
        details = []
        for path, report in self.metadata_reports.items():
            if not report.get("written"):
                continue
            for field, source in report["fields"].items():
                counts = summary.setdefault(field, {})
                counts[source] = counts.get(source, 0) + 1
            if self.exported_files is not None:
                details.append({"photo_id": report["photo_id"], "path": path, "fields": report["fields"]})
        result = {"metadata_summary": summary}
        if self.exported_files is not None:
            result["metadata_details"] = details
        return result


def save_publication_jpeg(img, output, quality):
    """Write only the rendered pixels. Destination metadata is added separately."""
    img.info.clear()
    _save_export_image(img, output, normalize_output_format("jpg"), quality)


def _save_ebird_jpeg(img, stream, quality):
    """Reserve space for metadata. Encode each attempt from the original pixels."""
    while True:
        _save_export_image(img, stream, normalize_output_format("jpg"), quality)
        if stream.tell() < 19_500_000:
            return quality
        if quality <= 70:
            raise ValueError("Too large for eBird. Choose a smaller long edge.")
        stream.seek(0)
        stream.truncate()
        quality = max(70, quality - 5)


def _save_export_image(img, output, format_info, quality):
    """Save a rendered export image in the requested output format."""
    pil_format = format_info["pil_format"]
    save_img = img
    if pil_format == "JPEG" and img.mode not in ("RGB", "L"):
        save_img = img.convert("RGB")
    save_kwargs = {}
    if img.info.get("icc_profile"):
        save_kwargs["icc_profile"] = img.info["icc_profile"]
    if format_info["quality"]:
        save_kwargs["quality"] = quality
    elif pil_format == "TIFF":
        save_kwargs["compression"] = "tiff_lzw"
    try:
        save_img.save(output, pil_format, **save_kwargs)
    finally:
        if save_img is not img:
            save_img.close()


def _get_photo_exif_data(db, photo_ids):
    """Return a photo_id -> exif_data map without bloating list photo queries."""
    # Closed databases and test fakes have no connection: nothing to read.
    if not photo_ids or not hasattr(db, "conn"):
        return {}
    return db.photo_metadata.exif_data_by_ids(photo_ids)


def _get_photo_camera_data(db, photo_ids):
    """Return promoted camera/exposure fields for an export selection."""
    if not photo_ids or not hasattr(db, "conn"):
        return {}
    return db.photo_metadata.camera_data_by_ids(photo_ids)


def _photo_value(photo, key, default=None):
    """Read a value from either a sqlite Row or a plain mapping."""
    try:
        return photo[key]
    except (KeyError, IndexError, TypeError):
        return default


def _export_timestamp_parts(timestamp):
    """Compatibility entry point for export timestamp formatting."""
    return timestamp_parts(timestamp)


def _exiftool_argfile_path(path):
    """Encode a path as one ExifTool argfile C-string line."""
    escaped = str(path).replace("\\", "\\\\")
    escaped = escaped.replace("\r", "\\r").replace("\n", "\\n")
    return f"#[CSTR]{escaped}"


def _run_cancellable_metadata(command, payload, timeout, cancel_check):
    """Run ExifTool while polling cancellation, and always reap its process."""
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, encoding="utf-8", **no_window_kwargs(),
    ) as process:
        deadline = time.monotonic() + timeout
        try:
            while True:
                if cancel_check():
                    return None
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(command, timeout)
                try:
                    stdout, stderr = process.communicate(
                        input=payload, timeout=min(0.1, remaining),
                    )
                except subprocess.TimeoutExpired:
                    # communicate retains its buffered input across retries.
                    payload = None
                    continue
                return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)
        finally:
            if process.poll() is None:
                process.kill()
            process.communicate()


def _write_export_metadata_batch(jobs, cancel_check=None):
    """Write per-file metadata commands through one ExifTool process."""
    from metadata import _exiftool_command, find_exiftool

    if cancel_check and cancel_check():
        return _fail_export_metadata_jobs(jobs, "Export cancelled before metadata completed")

    exiftool = find_exiftool()
    if not exiftool:
        detail = "ExifTool is required to include export metadata"
        return _fail_export_metadata_jobs(jobs, detail)

    argfile_lines = []
    marker_prefix = "VIREO_METADATA_STATUS_"
    for index, (out_path, _filename, args) in enumerate(jobs, start=1):
        argfile_lines.extend([
            "-overwrite_original",
            "-n",
            *args,
            _exiftool_argfile_path(os.path.abspath(out_path)),
            "-echo3",
            f"{marker_prefix}{index}_${{status}}",
            f"-execute{index}",
        ])

    timeout = max(120, min(3600, len(jobs) * 5))
    try:
        command = [*_exiftool_command(exiftool), "-@", "-"]
        payload = "\n".join(argfile_lines) + "\n"
        if cancel_check is not None:
            result = _run_cancellable_metadata(command, payload, timeout, cancel_check)
            if result is None:
                for out_path, _filename, _args in jobs:
                    with contextlib.suppress(OSError):
                        os.unlink(out_path + "_exiftool_tmp")
                return _fail_export_metadata_jobs(
                    jobs, "Export cancelled before metadata completed",
                )
        else:
            result = subprocess.run(
                command, input=payload, capture_output=True, text=True,
                encoding="utf-8", timeout=timeout, **no_window_kwargs(),
            )
    except subprocess.TimeoutExpired:
        return _fail_export_metadata_jobs(jobs, "ExifTool metadata write timed out")
    except OSError as exc:
        return _fail_export_metadata_jobs(
            jobs, f"ExifTool could not start: {exc}"
        )
    except UnicodeError as exc:
        return _fail_export_metadata_jobs(
            jobs, f"ExifTool metadata could not be encoded: {exc}"
        )

    statuses = {
        int(index): int(status)
        for index, status in re.findall(
            rf"^{marker_prefix}(\d+)_(\d+)$", result.stdout, re.MULTILINE,
        )
    }
    invocation_failed = result.returncode != 0 and not statuses
    error_lines = [line.strip() for line in result.stderr.splitlines() if line.strip()]
    exported = 0
    errors = []
    successful_paths = []
    for index, (out_path, filename, _args) in enumerate(jobs, start=1):
        status = statuses.get(index)
        if not invocation_failed and status == 0:
            exported += 1
            successful_paths.append(out_path)
            continue
        detail = next(
            (line for line in error_lines if out_path in line),
            error_lines[0] if error_lines else "ExifTool could not write export metadata",
        )
        with contextlib.suppress(OSError):
            os.unlink(out_path)
        errors.append(f"{filename}: {detail}")
    return exported, errors, successful_paths


def _fail_export_metadata_jobs(jobs, detail):
    """Remove derivatives for a failed metadata batch and return job errors."""
    errors = []
    for out_path, filename, _args in jobs:
        with contextlib.suppress(OSError):
            os.unlink(out_path)
        errors.append(f"{filename}: {detail}")
    return 0, errors, []


def _recipe_result_dimensions(width, height, recipe):
    """Return rendered dimensions after right-angle rotation and crop."""
    rotation = (recipe or {}).get("rotation", 0)
    if rotation in (90, 270):
        width, height = height, width
    crop = (recipe or {}).get("crop") if recipe else None
    if crop:
        width = float(crop["w"]) * width
        height = float(crop["h"]) * height
    return width, height


def _scale_dimensions_to_max(width, height, max_size):
    if max_size is None:
        return width, height
    long_edge = max(width, height)
    if long_edge > max_size:
        scale = max_size / long_edge
        width = round(width * scale)
        height = round(height * scale)
    return width, height


def _recipe_result_long_edge(width, height, recipe):
    """Return the rendered long edge after right-angle rotation and crop."""
    return rendered_recipe_long_edge(width, height, recipe)


def _working_copy_can_satisfy_export(
    photo, recipe, max_size, wc_max, vireo_dir, exif_data=None, folder_path=None
):
    """Return True when the working copy can preserve requested export pixels."""
    if not max_size or max_size <= 0:
        return False
    if max_size > wc_max:
        return False
    # RAW working copies preserve highlights for editing and can look much
    # darker than the camera rendering. Older copies may have clipped highlights
    # instead. Use the original for both display and edits when it is online.
    if (
        os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
        and folder_path
        and os.path.isfile(os.path.join(folder_path, photo["filename"]))
    ):
        return False
    wc_rel = photo["working_copy_path"]
    if not wc_rel:
        return False
    wc_path = os.path.join(vireo_dir, wc_rel)
    if not os.path.exists(wc_path):
        return False
    try:
        from PIL import Image
        with Image.open(wc_path) as wc_img:
            wc_w, wc_h = wc_img.size
    except Exception:  # broad: PIL raises a wide set on bad files; the working copy is treated as too small
        log.debug("Could not read the working copy size of %s", wc_path, exc_info=True)
        return False

    wc_render_long = _recipe_result_long_edge(wc_w, wc_h, recipe)
    crop = (recipe or {}).get("crop") if recipe else None

    width, height = _recipe_source_dimensions(photo, exif_data)
    if not crop:
        if width > 0 and height > 0:
            required_long = min(max_size, max(width, height))
        else:
            required_long = max_size
        return wc_render_long >= required_long

    if width <= 0 or height <= 0:
        # Missing dimensions: prefer the original over silently exporting a
        # cropped derivative from an undersized working copy.
        return False

    original_render_long = _recipe_result_long_edge(width, height, recipe)
    if original_render_long <= 0:
        return False
    required_long = min(max_size, original_render_long)
    return wc_render_long >= required_long


def _companion_can_satisfy_export(
    photo, folder_path, recipe, max_size, exif_data=None,
    *, skip_raw_primary=True,
):
    """Return a full-resolution companion path when it can satisfy edited export.

    By default RAW primaries are skipped so the export decodes the RAW with
    ``RAW_DECODE_LINEAR`` instead of the camera JPEG (whose
    highlights are already clipped). Pass ``skip_raw_primary=False`` to get
    the companion path as a fallback when the RAW decode itself fails — a
    rendered camera JPEG is still better than a failed export.
    """
    if not recipe:
        return None
    if (
        skip_raw_primary
        and os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
    ):
        return None
    companion_rel = photo["companion_path"]
    if not companion_rel or not folder_path:
        return None
    companion = os.path.join(folder_path, companion_rel)
    if not os.path.isfile(companion):
        return None
    try:
        from PIL import Image
        with Image.open(companion) as img:
            comp_w, comp_h = _image_size_after_exif_orientation(img)
    except Exception:  # broad: PIL raises a wide set on bad files; the companion is not used
        log.debug("Could not read the companion JPEG size of %s", companion, exc_info=True)
        return None

    original_w, original_h = _recipe_source_dimensions(photo, exif_data)
    if original_w <= 0 or original_h <= 0:
        return None
    required_w, required_h = _recipe_result_dimensions(
        original_w, original_h, recipe,
    )
    comp_render_w, comp_render_h = _recipe_result_dimensions(
        comp_w, comp_h, recipe,
    )
    required_w, required_h = _scale_dimensions_to_max(
        required_w, required_h, max_size,
    )
    comp_render_w, comp_render_h = _scale_dimensions_to_max(
        comp_render_w, comp_render_h, max_size,
    )
    if comp_render_w + 1 >= required_w and comp_render_h + 1 >= required_h:
        return companion
    return None


def _fallback_source_after_wc_eviction(
    source_path, photo, folder_path, vireo_dir,
):
    """Return the original path when a working-copy source vanished mid-export.

    Quota eviction can unlink ``working/<id>.jpg`` between
    ``_select_export_source`` and ``load_image``, turning an otherwise valid
    export into a "failed to load image" error. When the failed source is a
    working copy that is now missing (as opposed to a corrupt-but-present
    file), fall back to the photo's original file so the export still
    succeeds.
    """
    if not vireo_dir or not folder_path:
        return None
    working_root = os.path.join(os.path.abspath(vireo_dir), "working")
    try:
        abs_source = os.path.abspath(source_path)
    except (TypeError, ValueError):
        return None
    if not abs_source.startswith(working_root + os.sep):
        return None
    if os.path.isfile(source_path):
        return None
    fallback = os.path.join(folder_path, photo["filename"])
    if not fallback or not os.path.isfile(fallback):
        return None
    return fallback


def _resolve_source(photo, vireo_dir, folders, use_working_copy=False):
    """Return the best available source path for a photo.

    Only use a working copy approved for this export, and fall back to
    the original if that copy has since been evicted.
    """
    if use_working_copy:
        wc_path = photo["working_copy_path"]
        if wc_path:
            wc = os.path.join(vireo_dir, wc_path)
            if os.path.exists(wc):
                return wc
    folder_path = folders.get(photo["folder_id"], "")
    # An unknown folder must never resolve against the process working directory.
    return os.path.join(folder_path, photo["filename"]) if folder_path else None


def _select_export_source(
    *, photo, folder_path, folders, recipe, max_size, wc_max, vireo_dir,
    exif_data,
):
    """Resolve the source candidate used before export allocates a filename."""
    use_wc = _working_copy_can_satisfy_export(
        photo, recipe, max_size, wc_max, vireo_dir,
        exif_data=exif_data, folder_path=folder_path,
    )
    if not use_wc:
        primary_path = (
            os.path.join(folder_path, photo["filename"])
            if folder_path else ""
        )
        primary_is_raw = (
            os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
        )
        companion = _companion_can_satisfy_export(
            photo,
            folder_path,
            recipe,
            max_size,
            exif_data=exif_data,
            skip_raw_primary=(
                not primary_is_raw or os.path.isfile(primary_path)
            ),
        )
        if companion:
            return companion
    return _resolve_source(
        photo, vireo_dir, folders, use_working_copy=use_wc,
    )


def _deduplicate_path(
    path, reserved_paths=None, path_key=None, is_reserved=None,
):
    """Append _2, _3, etc. if a path exists or is reserved by this batch."""
    reserved_paths = reserved_paths or set()
    path_key = path_key or (lambda candidate: candidate)

    def reserved(candidate):
        if is_reserved is not None:
            return is_reserved(candidate)
        return path_key(candidate) in reserved_paths

    if not os.path.lexists(path) and not reserved(path):
        return path
    stem, ext = os.path.splitext(path)
    counter = 2
    while (
        os.path.lexists(f"{stem}_{counter}{ext}")
        or reserved(f"{stem}_{counter}{ext}")
    ):
        counter += 1
    return f"{stem}_{counter}{ext}"


def _claim_export_path(path):
    """Atomically claim a non-overwriting output path and open stream."""
    out_dir = os.path.dirname(path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    stem, ext = os.path.splitext(path)
    counter = 1
    while True:
        candidate = path if counter == 1 else f"{stem}_{counter}{ext}"
        try:
            return candidate, open(candidate, "xb")
        except FileExistsError:
            counter += 1


def _nearest_existing_directory(path):
    """Return the directory whose filesystem will contain a planned path."""
    existing_path = os.path.realpath(path)
    while not os.path.isdir(existing_path):
        parent = os.path.dirname(existing_path)
        if parent == existing_path:
            break
        existing_path = parent
    return existing_path


def _destination_path_identity(path):
    """Return a stable identity for an existing destination directory."""
    existing_path = _nearest_existing_directory(path)
    try:
        destination_stat = os.stat(existing_path)
    except OSError:
        return ("path", os.path.normcase(os.path.realpath(existing_path)))
    return (
        "filesystem",
        destination_stat.st_dev,
        destination_stat.st_ino,
    )


class _DestinationPathReservations:
    """Mirror planned paths on the destination volume to detect aliases."""

    def __init__(self, destination):
        self.destination = os.path.realpath(destination)
        probe_path = os.path.realpath(destination)
        while not os.path.isdir(probe_path):
            parent = os.path.dirname(probe_path)
            if parent == probe_path:
                break
            probe_path = parent
        try:
            self._temporary_directory = tempfile.TemporaryDirectory(
                prefix=".VireoExportReservation-", dir=probe_path,
            )
        except OSError as exc:
            raise ExportPreflightError(
                "Vireo could not verify filename collisions on the destination "
                "volume. Check the folder permissions and try again."
            ) from exc
        self.root = self._temporary_directory.name

    def __enter__(self):
        return self

    def __exit__(self, _exc_type, _exc_value, _traceback):
        self.close()

    def close(self):
        self._temporary_directory.cleanup()
        self.root = None

    def matches_destination(self, destination):
        """Check whether destination can see this reservation's probe marker."""
        marker_name = os.path.basename(self.root)
        return os.path.isdir(os.path.join(os.path.realpath(destination), marker_name))

    def _relative_path(self, candidate, destination=None):
        destination = os.path.realpath(destination or self.destination)
        relative = os.path.relpath(os.path.realpath(candidate), destination)
        if relative == os.pardir or relative.startswith(os.pardir + os.sep):
            return None
        return relative

    def contains(self, candidate, destination=None):
        relative = self._relative_path(candidate, destination)
        if relative is None:
            return False
        return os.path.exists(os.path.join(self.root, relative))

    def add(self, candidate, destination=None):
        relative = self._relative_path(candidate, destination)
        if relative is None:
            return
        shadow_path = os.path.join(self.root, relative)
        os.makedirs(os.path.dirname(shadow_path), exist_ok=True)
        try:
            with open(shadow_path, "xb"):
                pass
        except FileExistsError:
            # A filesystem alias can race between contains() and add(); either
            # spelling represents the same reserved destination.
            pass


def preview_export_renames(db, photo_ids, destination=None, options=None):
    """Return filename changes that export collision handling would make."""
    return preview_export(db, photo_ids, destination, options)["renames"]


def _reserve_preview_export_path(requested_path, destination_reservations):
    """Reserve a path using collision rules from its destination filesystem."""
    reservation_destination = _nearest_existing_directory(
        os.path.dirname(requested_path)
    )
    reservation_key = _destination_path_identity(reservation_destination)
    reservation_group = destination_reservations.setdefault(
        reservation_key, []
    )
    reservations = next((
        candidate for candidate in reservation_group
        if (
            candidate.matches_destination(reservation_destination)
            if hasattr(candidate, "matches_destination")
            else os.path.realpath(candidate.destination)
            == os.path.realpath(reservation_destination)
        )
    ), None)
    if reservations is None:
        reservations = _DestinationPathReservations(
            reservation_destination
        )
        reservation_group.append(reservations)

    def is_reserved(
        candidate,
        current_destination=reservation_destination,
        current_reservations=reservations,
    ):
        return current_reservations.contains(candidate, current_destination)

    export_path = _deduplicate_path(
        requested_path,
        is_reserved=is_reserved,
    )
    reservations.add(export_path, reservation_destination)
    return export_path


def _preview_requested_path(photo, folder_path, source_path, destination, subfolder,
                            template, output_ext, species_list, seq_counters):
    """``(path, destination_base, None)``, or why this photo would not be written."""
    if not source_path or not os.path.isfile(source_path):
        return None, None, "no readable original or working copy"
    base = destination or folder_path
    if not base or (not destination and not os.path.isdir(base)):
        return None, None, "original folder is offline"
    photo_destination = os.path.normpath(os.path.join(base, subfolder) if subfolder else base)
    path = _export_requested_path(
        photo, folder_path, photo_destination, template, output_ext,
        species_list, seq_counters,
    )
    return (path, base, None) if path is not None else (None, None, "unsafe output path")


def preview_export(db, photo_ids, destination=None, options=None):
    """Preview where an export would write and which names it would change.

    Returns ``{"renames", "destination_folders", "files", "skipped"}``: the
    distinct template roots in export order, before any export subfolder, one
    ``files`` entry per output, and why each other photo would not be written.
    Source, naming, sequence and deduplication rules match export without
    rendering files. Later filesystem changes can still introduce collisions.
    """
    options = options or {}
    template = options.get("naming_template", "{original}")
    output_ext = normalize_output_format(
        options.get("format", options.get("output_format", "jpg"))
    )["extension"]
    max_size = options.get("max_size")
    if max_size is not None:
        max_size = int(max_size)
    try:
        wc_max = int(config_value(options, "working_copy_max_size"))
    except (ValueError, TypeError):
        wc_max = 4096
    vireo_dir = options.get("vireo_dir") or ""
    subfolder = (
        normalize_subfolder_name(options.get("subfolder_name"))
        if options.get("export_to_subfolder") else ""
    )

    photos_map = db.photos.get_by_ids(photo_ids)
    folders = db.workspace_folders.visible_folder_paths(db.catalog_key)
    species_map = species_for_export(db, photo_ids)
    exif_data_map = _get_photo_exif_data(db, photo_ids)
    edit_recipes = db.edits.get_photo_recipes(photo_ids)
    edit_recipes.update(options.get("recipe_overrides") or {})
    seq_counters = {}
    destination_reservations = {}
    renames = []
    files = []
    skipped = []
    destination_folders = []
    seen_destination_folders = set()

    for pid in photo_ids:
        photo = photos_map.get(pid)
        if not photo:
            skipped.append({"photo_id": pid, "reason": "not in the catalog"})
            continue

        folder_path = folders.get(photo["folder_id"], "")
        source_path = _select_export_source(
            photo=photo,
            folder_path=folder_path,
            folders=folders,
            recipe=edit_recipes.get(pid),
            max_size=max_size,
            wc_max=wc_max,
            vireo_dir=vireo_dir,
            exif_data=exif_data_map.get(pid),
        )
        requested_path, destination_base, reason = _preview_requested_path(
            photo, folder_path, source_path, destination, subfolder, template,
            output_ext, _filename_subjects(species_map.get(pid, []), options.get("ebird_names", {}).get(pid)), seq_counters,
        )
        if reason:
            skipped.append({"photo_id": pid, "reason": reason})
            continue

        export_path = _reserve_preview_export_path(
            requested_path, destination_reservations,
        )
        files.append({"photo_id": pid, "path": export_path, "source_path": source_path})
        destination_folder = os.path.normpath(destination_base)
        if destination_folder not in seen_destination_folders:
            seen_destination_folders.add(destination_folder)
            destination_folders.append(destination_folder)
        if export_path != requested_path:
            renames.append({
                "photo_id": pid,
                "requested_name": os.path.basename(requested_path),
                "export_name": os.path.basename(export_path),
                "destination": os.path.dirname(export_path),
            })

    for reservation_group in destination_reservations.values():
        for reservations in reservation_group:
            reservations.close()
    return {"renames": renames, "destination_folders": destination_folders,
            "files": files, "skipped": skipped}
