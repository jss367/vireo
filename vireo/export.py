"""Photo export with resize, quality control, and template-based naming."""

import contextlib
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

from config import config_value
from edit_recipe import recipe_to_json
from export_metadata import export_metadata_args as _export_metadata_args
from export_metadata import timestamp_parts
from image_edits import apply_recipe_to_loaded_image
from image_loader import RAW_DECODE_LINEAR, RAW_EXTENSIONS, load_image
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
    "capture_date",
    "capture_time",
    "rating",
    "location",
    "camera",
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
        targets = [(existing_paths[0], False)]
    else:
        candidate_dirs = [os.path.dirname(path) for path in existing_paths]
        # Preserve export order while avoiding duplicate file-manager windows.
        targets = [(path, True) for path in dict.fromkeys(candidate_dirs)]

    all_revealed = True
    for target, is_directory in targets:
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
        "species": "Species keywords", "capture_date": "Capture date",
        "capture_time": "Capture time", "rating": "Rating",
        "location": "Location (GPS)", "camera": "Camera & exposure",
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

    def prepare(self, path, photo, species, camera, location, *, source_metadata=None, report=None):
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
            without_field = _export_metadata_args(
                [other for other in fields if other != field], photo, species, camera, location,
                source_metadata=source_metadata,
            )
            # Count assignments enabled jointly by date and time, even when
            # standalone IPTC time is unavailable without a UTC offset.
            if assignments.difference(without_field):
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


def resolve_template(template, photo, species=None, seq=1):
    """Resolve a naming template against photo metadata.

    Args:
        template: naming template with {variable} placeholders
        photo: dict with filename, timestamp, rating, folder_name
        species: species name string or None (falls back to "unknown")
        seq: sequence number (1-based)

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
        "rating": str(photo.get("rating") or 0),
        "seq": f"{seq:04d}",
        "folder": sanitize_filename(photo.get("folder_name") or ""),
    }

    result = template
    for key, value in replacements.items():
        result = result.replace("{" + key + "}", value)

    return result


def _select_pinned_export_source(
    photo, vireo_dir, folders, load_selected_source, *, recipe, exif_data,
    max_size, wc_max, developed_dir, developed_index, output_ext,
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
            developed_dir=developed_dir,
            developed_index=developed_index,
            output_ext=output_ext,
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


def load_export_image(photo, vireo_dir, folders, *, recipe=None, exif_data=None,
                      max_size=None, wc_max=4096, developed_dir="",
                      developed_index=None, output_ext="jpg"):
    """Load the final export pixels, including edits and source fallbacks.

    The caller owns the returned image and must close it. Both photo exports
    and website publishing use this renderer so working-copy sizing, RAW
    fallback, local masks, and developed-output selection stay consistent.
    """
    pid = photo["id"]
    # A TIFF requested from a RAW should retain sensor precision even when no
    # edits are saved. The sentinel also prevents selecting a JPEG working copy
    # solely because it has enough pixels for a resized TIFF export.
    if (
        not recipe and output_ext in ("tif", "tiff")
        and os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
    ):
        recipe = {"version": 1}
    if developed_index is None:
        developed_index = _DevelopedDirIndex()
    # Prefer developed pixels, then a sufficient working copy, then the
    # original. Full-resolution exports do not use capped working copies.
    folder_path = folders.get(photo["folder_id"], "")
    load_max_size = (
        None if recipe and recipe.get("crop") else (max_size or None)
    )

    def _load_selected_source(
        path, *, _recipe=recipe, _load_max_size=load_max_size,
    ):
        is_raw = os.path.splitext(path)[1].lower() in RAW_EXTENSIONS
        raw_decode = (
            RAW_DECODE_LINEAR if _recipe and is_raw else None
        )
        load_kwargs = {"raw_decode": raw_decode} if raw_decode else {}
        return (
            load_image(path, max_size=_load_max_size, **load_kwargs),
            is_raw,
        )

    source_path, pinned_img, pinned_source_is_raw, pinned_decode_attempted = (
        _select_pinned_export_source(
            photo, vireo_dir, folders, _load_selected_source, recipe=recipe,
            exif_data=exif_data, max_size=max_size, wc_max=wc_max,
            developed_dir=developed_dir, developed_index=developed_index,
            output_ext=output_ext,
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
        return img
    except BaseException:  # broad: close the decoded image on any exit, then re-raise
        if img is not None:
            img.close()
        raise


def export_photos(db, vireo_dir, photo_ids, destination=None, options=None,
                  progress_cb=None, cancel_check=None, cancel_only_check=None):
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
            developed_dir: str -- optional path to darktable-developed
                outputs (mirrors darktable_output_dir config). Export
                prefers a developed JPG/TIFF at
                <developed_dir>/<path_key>/<stem>.<ext> (or at the
                default <folder>/developed/<stem>.<ext>) over
                re-decoding the RAW. `path_key` is a stable hash of the
                source folder's path (see `developed_folder_key`), so the
                per-folder nesting matches the develop job's write
                convention, keeps lookups one-to-one when two source
                folders share a basename, and survives SQLite row-id
                reuse after folder deletion. As a legacy fallback,
                <developed_dir>/<stem>.<ext> is also probed so libraries
                developed before the per-folder nesting convention was
                introduced still pick up their developed outputs.
            metadata_fields: list of metadata names to embed in each rendered
                file. Supported values are species, capture_date,
                capture_time, rating, location, and camera. The default is an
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
        is available in ``destinations``. When collect_files is true, ``files``
        contains only successful output paths and is not guaranteed to remain
        positionally aligned with photo_ids. Metadata selections also return
        ``metadata_summary`` provenance/unavailable counts for successful files;
        collect_files adds per-output ``metadata_details``. Source precedence
        and format limitations are documented in docs/export-metadata.md.
    """
    return _PhotoExportBatch(
        db, vireo_dir, photo_ids, destination, options,
        progress_cb, cancel_check, cancel_only_check,
    ).run()


def _export_requested_path(photo, folder_path, photo_destination, template,
                          output_ext, species, seq_counters):
    """Allocate a sequence and return a contained output path, or None."""
    photo_info = {
        "filename": photo["filename"],
        "timestamp": photo["timestamp"],
        "rating": photo["rating"],
        "folder_name": os.path.basename(folder_path),
    }
    subdir_key = (
        photo_destination,
        os.path.dirname(resolve_template(template, photo_info, species=species, seq=0)),
    )
    seq_counters.setdefault(subdir_key, 0)
    seq_counters[subdir_key] += 1
    rel_path = resolve_template(
        template, photo_info, species=species, seq=seq_counters[subdir_key],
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
_RENDER_COLUMNS = (
    "filename", "extension", "width", "height", "companion_path", "camera_make", "camera_model",
    "iso", "lens", "focal_length", "aperture",
)


def _file_identity(path):
    """The file at ``path`` now, so that a replacement reads as another file.

    Inode and change time catch a rewrite that keeps the size and modification
    time. The content is not hashed: an export can name hundreds of RAW files
    on a network volume, and this runs three times per export.
    """
    try:
        stat = os.stat(path)
    except (OSError, TypeError):
        return [path]
    return [path, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_dev, stat.st_ino]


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
        [_photo_value(photo, column) for column in _RENDER_COLUMNS],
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
    species = db.photo_species.get_species_for_photos(ids)
    exif = _get_photo_exif_data(db, ids)
    camera = _get_photo_camera_data(db, ids) if "camera" in fields else {}
    locations = _export_location_map(db, ids)
    recipes = {**db.edits.get_photo_recipes(ids), **(recipe_overrides or {})}
    folders = db.workspace_folders.visible_folder_paths(db.require_workspace_id())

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
                 progress_cb, cancel_check, cancel_only_check):
        self.vireo_dir = vireo_dir
        self.photo_ids = photo_ids
        self.destination = destination
        self.progress_cb = progress_cb
        self.cancel_check = cancel_check
        self.cancel_only_check = cancel_only_check
        options = options or {}
        self.recipe_overrides = options.get("recipe_overrides") or {}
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
        self.developed_dir = options.get("developed_dir") or ""
        self.metadata_fields = normalize_metadata_fields(options.get("metadata_fields"))
        self.subfolder = (
            normalize_subfolder_name(options.get("subfolder_name"))
            if options.get("export_to_subfolder") else ""
        )
        collect_files = bool(options.get("collect_files", False))
        self.expected_content = options.get("expected_content")
        self.previewed_sources = {}

        self._load_catalog(db)

        # Track sequence numbers per subdirectory
        self.seq_counters = {}
        self.exported = 0
        self.renamed_outputs = []
        self.exported_files = [] if collect_files else None
        self.errors = []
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

        # Per-export cache of developed-directory scans. Keyed by directory
        # path; each value is the (stem, ext_lower) → absolute-path map that
        # _find_developed_output would otherwise rebuild for every photo.
        # Large exports routinely probe the same directory N times; caching
        # keeps that cost O(1) per photo after the first hit.
        self.developed_index = _DevelopedDirIndex()

    def _load_catalog(self, db):
        """Fetch catalog data once for the whole batch."""
        self.photos_map = db.photos.get_by_ids(self.photo_ids)
        self.folders = db.workspace_folders.visible_folder_paths(db.require_workspace_id())
        self.exif_data_map = _get_photo_exif_data(db, self.photo_ids)
        self.camera_data_map = (
            _get_photo_camera_data(db, self.photo_ids) if "camera" in self.metadata_fields else {}
        )
        self.location_map = (
            _export_location_map(db, self.photo_ids) if "location" in self.metadata_fields else {}
        )

        # Get species keywords for all photos in one query
        self.species_map = db.photo_species.get_species_for_photos(self.photo_ids)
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
            self.output_ext, species, seq_counters,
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
            vireo_dir=self.vireo_dir, developed_dir=self.developed_dir,
            developed_index=self.developed_index, output_ext=self.output_ext,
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
        if not self.destination and not os.path.isdir(destination_base):
            # Do not recreate an offline volume's catalog path on the local
            # filesystem merely because a working copy can still be read.
            self.errors.append(
                f"{photo['filename']}: original folder is not reachable "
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

    def _write_photo(self, photo, species_list, photo_destination, folder_path):
        """Render one derivative and count it or queue its requested metadata."""
        pid = photo["id"]
        # Load, resize, and save
        claimed_out_path = None
        try:
            # Preflight numbers existing sources, even if a later decode fails.
            # Only probe alternate sources when the original is unavailable.
            if "{seq}" in self.template and not (
                folder_path and os.path.isfile(os.path.join(folder_path, photo["filename"]))
            ):
                source_path = self._source_path(photo)
                if not source_path or not os.path.isfile(source_path):
                    raise FileNotFoundError("source file missing")
            requested_out_path = _export_requested_path(
                photo, folder_path, photo_destination, self.template, self.output_ext,
                species_list[0] if species_list else None, self.seq_counters,
            )
            if requested_out_path is None:
                raise ValueError("unsafe output path rejected")
            img = load_export_image(
                photo, self.vireo_dir, self.folders, recipe=self.edit_recipes.get(pid),
                exif_data=self.exif_data_map.get(pid), max_size=self.max_size,
                wc_max=self.wc_max, developed_dir=self.developed_dir,
                developed_index=self.developed_index, output_ext=self.output_ext,
            )
            try:
                out_path, output_stream = self._claim_output(photo, requested_out_path)
                claimed_out_path = out_path
                try:
                    _save_export_image(
                        img, output_stream, self.format_info, self.quality,
                    )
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
                        report=report,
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
        """Count an output that does not need a deferred metadata write."""
        self.metadata_report.finish(out_path, True)
        self.exported += 1
        self.written_destination_set.add(photo_destination)
        if self.exported_files is not None:
            self.exported_files.append(out_path)
        report = self.metadata_reports.get(out_path)
        if report is not None:
            report["written"] = True

    def _finish_metadata(self):
        """Count only metadata successes, retaining cancellation and pause boundaries."""
        if self.metadata_jobs:
            metadata_exported, metadata_errors, metadata_success_paths = _write_export_metadata_batch(
                self.metadata_jobs, cancel_check=self.cancel_only_check or self.cancel_check,
            )
            # The subprocess has exited, so a pending pause can now park safely.
            # Keep completed outputs in the result even if cancellation arrived.
            if self.cancel_check:
                self.cancel_check()
            self.exported += metadata_exported
            self.errors.extend(metadata_errors)
            success_set = set(metadata_success_paths)
            for path, _filename, _args in self.metadata_jobs:
                self.metadata_report.finish(path, path in success_set)
            for path in success_set:
                self.metadata_reports[path]["written"] = True
            self.written_destination_set.update(
                self.metadata_job_destinations[path] for path in success_set
                if path in self.metadata_job_destinations
            )
            # A failed metadata job's output cannot be reported as a rename even
            # when its cleanup unlink was silently swallowed (locked file on
            # Windows, destination permissions change). Track metadata success
            # explicitly rather than relying on os.path.isfile as a proxy.
            failed_metadata_paths = {out_path for out_path, _f, _a in self.metadata_jobs} - success_set
            if failed_metadata_paths:
                self.renamed_outputs = [r for r in self.renamed_outputs if r["path"] not in failed_metadata_paths]
            if self.exported_files is not None:
                self.exported_files.extend(
                    out_path
                    for out_path, _filename, _args in self.metadata_jobs
                    if out_path in success_set
                )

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
        }
        if self.exported_files is not None:
            result["files"] = self.exported_files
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


_PREFERRED_DEVELOPED_EXTS = ("jpg", "jpeg", "tiff", "tif")
_TIFF_FIRST_DEVELOPED_EXTS = ("tiff", "tif", "jpg", "jpeg")


def _developed_ext_preference(output_ext):
    """Return source developed-output preference for the requested export type."""
    if output_ext != "jpg":
        return _TIFF_FIRST_DEVELOPED_EXTS
    return _PREFERRED_DEVELOPED_EXTS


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


def _developed_can_satisfy_size(dev_path, photo, max_size, recipe=None, exif_data=None):
    """Return True if the developed file is large enough for this export.

    The develop job may have written a downscaled output (`--width` is
    honored by darktable-cli), so preferring it unconditionally would
    silently ship a smaller image than the user asked for. This guard
    compares the developed file's long edge against:

      * the requested `max_size` when resize is in effect, or
      * the original photo's stored dimensions when a full-resolution
        export is requested.

    If we can't determine the required size (no max_size and no stored
    dimensions on the photo row), fall back to preferring the developed
    output so the primary "ship the perfected render" feature keeps
    working for libraries scanned before the dimension columns were
    populated.
    """
    from PIL import Image

    try:
        with Image.open(dev_path) as img:
            dev_w, dev_h = _image_size_after_exif_orientation(img)
    except Exception:
        # broad: PIL raises a wide set (OSError, SyntaxError, DecompressionBombError);
        # an unreadable developed file keeps the documented default.
        log.debug("Could not read the developed output size of %s", dev_path, exc_info=True)
        return True
    dev_long = _recipe_result_long_edge(dev_w, dev_h, recipe)
    original_w, original_h = _recipe_source_dimensions(photo, exif_data)
    if original_w and original_h:
        required_long = _recipe_result_long_edge(original_w, original_h, recipe)
        if max_size is not None:
            required_long = min(max_size, required_long)
        return dev_long >= required_long
    if max_size is not None:
        return dev_long >= max_size
    return True


def developed_folder_key(folder_path):
    """Return a stable filesystem-safe key for the given source folder path.

    Derived from the folder's canonical path rather than its SQLite row id
    so the key survives folder churn. `folders.id` is an INTEGER PRIMARY
    KEY, which SQLite happily reuses after a row is deleted, and
    `delete_folder` does not clean the external developed directory. Using
    the row id as an on-disk key therefore risked a freshly-added folder
    silently inheriting stale developed files left on disk by a deleted
    folder whose id it reused. Hashing the path sidesteps that entirely:
    distinct paths always get distinct keys, and a re-scan of the same
    path resolves to the same key (so its existing developed outputs are
    correctly picked up again).

    Because the key is derived from the *current* path, any operation
    that rewrites a folder's path (e.g. `/api/jobs/move-folder`) must
    also rebase the corresponding developed subdirectory on disk — see
    `relocate_developed_dir` for the rebase helper used by move.
    """
    if not folder_path:
        return ""
    return hashlib.sha1(folder_path.encode("utf-8")).hexdigest()[:16]


def relocate_developed_dir(developed_dir, old_folder_path, new_folder_path):
    """Rebase a folder's developed-output subdir after its path changes.

    The configured `darktable_output_dir` layout is flat, so each source
    folder is nested under `developed_folder_key(folder_path)`. That key
    is path-derived for safety against SQLite row-id reuse, but it means
    a folder move (which rewrites `folders.path`) orphans the old
    subdirectory. Without this rebase, export would silently fall back
    to re-decoding the RAW for every previously-developed photo in the
    moved folder.

    Returns True if a directory was renamed, False otherwise (no
    developed_dir configured, nothing to move, or the target already
    exists — in the last case the caller can decide what to do). Never
    raises; failures are logged and treated as a no-op so a filesystem
    hiccup here doesn't also fail the folder move.
    """
    if not developed_dir or not old_folder_path or not new_folder_path:
        return False
    if old_folder_path == new_folder_path:
        return False
    old_key = developed_folder_key(old_folder_path)
    new_key = developed_folder_key(new_folder_path)
    if not old_key or not new_key or old_key == new_key:
        return False
    old_subdir = os.path.join(developed_dir, old_key)
    new_subdir = os.path.join(developed_dir, new_key)
    if not os.path.isdir(old_subdir):
        return False
    if os.path.exists(new_subdir):
        # Target already exists — this is the merge case (e.g.
        # `/api/folders/<id>/relocate` routing through
        # `folder_merges.merge_into_existing`). Move individual files into the
        # target so reassigned photos still resolve to their developed
        # render instead of being stranded under the old key. On
        # filename collision the target wins, matching the DB merge's
        # drop-source-on-collision policy.
        try:
            for name in os.listdir(old_subdir):
                src_file = os.path.join(old_subdir, name)
                dst_file = os.path.join(new_subdir, name)
                if os.path.exists(dst_file):
                    if os.path.isdir(src_file) and not os.path.islink(src_file):
                        shutil.rmtree(src_file)
                    else:
                        os.remove(src_file)
                else:
                    os.rename(src_file, dst_file)
            os.rmdir(old_subdir)
            return True
        except OSError as exc:
            log.warning(
                "Failed to merge developed dir %s into %s: %s",
                old_subdir, new_subdir, exc,
            )
            return False
    try:
        os.rename(old_subdir, new_subdir)
        return True
    except OSError as exc:
        log.warning(
            "Failed to relocate developed dir %s -> %s: %s",
            old_subdir, new_subdir, exc,
        )
        return False


def _relocate_stem_files(old_subdir, new_subdir, stem, listing_cache=None,
                         preserve_source=False):
    """Rename files matching ``stem`` from ``old_subdir`` to ``new_subdir``.

    Shared helper for both developed-output layouts (configured
    ``darktable_output_dir`` and the default ``<folder>/developed/``).

    ``listing_cache`` is an optional dict mapping ``old_subdir`` to its
    cached ``os.listdir`` result (or ``None`` for a missing/unreadable
    directory). It also remembers the first destination of each relocated
    file so another catalog photo with the same stem can copy that render to
    a different destination after the source has moved. Reuses cached
    listings across per-photo calls so
    ``move_folder_by_date`` — which routes every photo in a source folder
    through ``move_photos`` — doesn't rescan the same developed
    directory once per photo (a quadratic hazard on large libraries).

    When ``preserve_source`` is true, matching renders are copied rather
    than moved because another catalog photo with the same stem still
    resolves them from the source folder.

    Returns the number of files relocated. Never raises.
    """
    if not old_subdir or not new_subdir or old_subdir == new_subdir:
        return 0
    if listing_cache is not None and old_subdir in listing_cache:
        names = listing_cache[old_subdir]
    else:
        names = None
        if os.path.isdir(old_subdir):
            try:
                names = os.listdir(old_subdir)
            except OSError as exc:
                log.warning(
                    "Failed to list developed dir %s: %s", old_subdir, exc,
                )
                names = None
        if listing_cache is not None:
            listing_cache[old_subdir] = names
    if not names:
        return 0
    relocated = 0
    for name in names:
        entry_stem = os.path.splitext(name)[0]
        # Stem match is case-sensitive to match the read side in
        # `_DevelopedDirIndex`, which uses case-sensitive stems so two
        # photos differing only in case on a case-sensitive filesystem
        # don't collide onto each other's developed render.
        if entry_stem != stem:
            continue
        src_file = os.path.join(old_subdir, name)
        prior_destination = None
        relocation_key = ("relocated-developed-file", old_subdir, name)
        if not os.path.exists(src_file):
            # A prior per-photo call may already have moved this shared-stem
            # render (e.g. a RAW+JPEG pair). If the rows fan out to different
            # date folders, the later destination needs its own copy; the
            # render is only already in place when both rows share a target.
            if listing_cache is not None:
                prior_destination = listing_cache.get(relocation_key)
            if not prior_destination or not os.path.isfile(prior_destination):
                continue
        dst_file = os.path.join(new_subdir, name)
        if os.path.exists(dst_file):
            created_destination = None
            if listing_cache is not None:
                created_destination = listing_cache.get(relocation_key)
            if not preserve_source and os.path.exists(src_file) \
                    and created_destination == dst_file:
                # An earlier same-stem row copied this exact render to the
                # shared destination while another source row still needed
                # it. The final row can now remove the source without
                # overwriting the known-good copy we created.
                try:
                    os.remove(src_file)
                    relocated += 1
                except OSError as exc:
                    log.warning(
                        "Failed to remove relocated developed file %s: %s",
                        src_file, exc,
                    )
                continue
            # Preserve the existing render at the destination — matches
            # the collision policy used by `move_photos` for the photo
            # file itself (skip rather than overwrite).
            log.warning(
                "Skipping developed relocate %s -> %s: destination exists",
                src_file, dst_file,
            )
            continue
        try:
            os.makedirs(new_subdir, exist_ok=True)
            if prior_destination:
                shutil.copy2(prior_destination, dst_file)
            elif preserve_source:
                shutil.copy2(src_file, dst_file)
                if listing_cache is not None:
                    listing_cache.setdefault(relocation_key, dst_file)
            else:
                # Date-organized moves commonly cross from local storage to a
                # mounted archive. Keep the fast atomic rename on one
                # filesystem, then explicitly copy+unlink when rename fails.
                # Handling unlink separately matters: the destination copy is
                # complete at that point, so a locked/read-only source must
                # not make the outer failure cleanup delete the only render
                # the newly-repointed catalog row can resolve.
                try:
                    os.rename(src_file, dst_file)
                except OSError:
                    shutil.copy2(src_file, dst_file)
                    try:
                        os.unlink(src_file)
                    except OSError as unlink_exc:
                        log.warning(
                            "Copied developed file %s -> %s but failed to "
                            "remove source: %s",
                            src_file, dst_file, unlink_exc,
                        )
                if listing_cache is not None:
                    listing_cache.setdefault(relocation_key, dst_file)
            relocated += 1
        except OSError as exc:
            log.warning(
                "Failed to relocate developed file %s -> %s: %s",
                src_file, dst_file, exc,
            )
            # shutil.copy2 (and shutil.move's EXDEV fallback) can create
            # ``dst_file`` and then fail partway — a full disk, a flaky
            # mounted archive, or a lost network share. The photo row was
            # already repointed at this destination before the relocate
            # call, so a truncated/corrupt render sitting at the new key
            # would be picked up by ``_iter_developed_outputs`` and served
            # to exports and full-resolution instead of the intact source
            # render (or a clean fallback to the RAW). Delete the partial
            # so lookup falls back correctly.
            if os.path.lexists(dst_file):
                try:
                    os.remove(dst_file)
                except OSError as cleanup_exc:
                    log.warning(
                        "Failed to remove partial developed file %s: %s",
                        dst_file, cleanup_exc,
                    )
    if relocated:
        try:
            if not os.listdir(old_subdir):
                os.rmdir(old_subdir)
                # Keep the cached names for the rest of this batch. A later
                # same-stem photo may need to copy a render from the first
                # destination even though the source directory is now gone.
        except OSError:
            pass
    return relocated


def relocate_developed_file(developed_dir, old_folder_path, new_folder_path,
                            stem, listing_cache=None, preserve_source=False):
    """Rebase a single photo's developed outputs after its folder changes.

    Sibling to `relocate_developed_dir` for per-photo moves (e.g. date-
    organized folder moves fan photos from one source folder into many
    date destinations, so the whole-subdir rename doesn't apply). Moves
    every developed file whose stem matches ``stem`` from the old key's
    subdir into the new key's subdir. Extensions are enumerated from disk
    rather than a fixed list so a develop job configured for an unusual
    output format still gets its render moved.

    ``listing_cache`` is an optional dict shared across per-photo calls
    to amortize the ``os.listdir`` of the old-key subdir. Passing one is
    important for ``move_folder_by_date``, which fans a source folder's
    photos through many per-destination ``move_photos`` calls; without it
    the same developed subdir would be listed once per moved photo.

    ``preserve_source`` copies instead of moving while another same-stem
    catalog photo remains in the old folder.

    Returns the number of files relocated. Never raises; a filesystem
    hiccup here logs a warning and is treated as a no-op so it doesn't
    also fail the move itself.
    """
    if not developed_dir or not old_folder_path or not new_folder_path \
            or not stem:
        return 0
    if old_folder_path == new_folder_path:
        return 0
    old_key = developed_folder_key(old_folder_path)
    new_key = developed_folder_key(new_folder_path)
    if not old_key or not new_key or old_key == new_key:
        return 0
    old_subdir = os.path.join(developed_dir, old_key)
    new_subdir = os.path.join(developed_dir, new_key)
    return _relocate_stem_files(
        old_subdir, new_subdir, stem, listing_cache, preserve_source,
    )


def relocate_default_developed_file(old_folder_path, new_folder_path, stem,
                                    listing_cache=None, preserve_source=False):
    """Rebase a photo's default-location developed render after a move.

    When ``darktable_output_dir`` is unset, the develop job writes to
    ``<folder>/developed/<stem>.<ext>``. The catalog's export/full-
    resolution lookup then probes ``<folder>/developed/`` first (see
    ``_iter_developed_outputs``), so a per-photo move that leaves the
    render under the old source folder orphans it — the app silently
    falls back to the RAW/original. This helper rebases the render to
    the destination folder's ``developed/`` subdir to match.

    A whole-folder move (``move_folder``) naturally carries the
    ``developed/`` subdir along in the recursive copy; this helper is
    specifically for per-photo moves (``move_photos``,
    ``move_folder_by_date``) where photos fan out to different
    destinations and the source subdir stays behind.

    ``listing_cache`` — see ``relocate_developed_file``.
    ``preserve_source`` copies instead of moving while another same-stem
    catalog photo remains in the old folder.

    Returns the number of files relocated. Never raises.
    """
    if not old_folder_path or not new_folder_path or not stem:
        return 0
    if old_folder_path == new_folder_path:
        return 0
    old_subdir = os.path.join(old_folder_path, "developed")
    new_subdir = os.path.join(new_folder_path, "developed")
    return _relocate_stem_files(
        old_subdir, new_subdir, stem, listing_cache, preserve_source,
    )


class _DevelopedDirIndex:
    """Lazy, per-export cache of directory listings for developed lookups.

    Each directory is scanned with os.listdir once and indexed as
    (exact stem, lowercased ext) → absolute path. Subsequent lookups
    against the same directory are O(1), which avoids turning the
    per-photo probe into quadratic work on large exports where many
    photos share a developed directory.
    """

    def __init__(self):
        self._cache = {}

    def _entries_for_base(self, base):
        entries = self._cache.get(base)
        if entries is None:
            entries = {}
            try:
                names = os.listdir(base)
            except OSError:
                names = []
            # Stem match must be case-sensitive to avoid collisions
            # between photos whose names differ only by case. Extension
            # match is case-insensitive so developed files written as
            # .JPG / .TIFF are still picked up.
            #
            # When two files in the same directory share a stem and
            # differ only by extension case (e.g. bird1.jpg vs bird1.JPG
            # on a case-sensitive filesystem), prefer the file whose
            # extension is already the canonical lowercase form — that's
            # what the develop job writes when `darktable_output_format`
            # is left at its default — and break any remaining ties by
            # iterating sorted(names) so the winner is stable across
            # runs rather than depending on os.listdir order.
            for name in sorted(names):
                ent_stem, ent_ext = os.path.splitext(name)
                raw_ext = ent_ext[1:] if ent_ext.startswith(".") else ent_ext
                ext_key = raw_ext.lower()
                key = (ent_stem, ext_key)
                existing = entries.get(key)
                if existing is None:
                    entries[key] = os.path.join(base, name)
                    continue
                existing_ext = os.path.splitext(existing)[1][1:]
                if raw_ext == ext_key and existing_ext != ext_key:
                    entries[key] = os.path.join(base, name)
            self._cache[base] = entries
        return entries

    def iter_matches(self, base, stem, preferred_exts=None):
        entries = self._entries_for_base(base)
        for ext in preferred_exts or _PREFERRED_DEVELOPED_EXTS:
            path = entries.get((stem, ext))
            if path and os.path.isfile(path):
                yield path

    def lookup(self, base, stem, preferred_exts=None):
        for path in self.iter_matches(base, stem, preferred_exts=preferred_exts):
            return path
        return None


def _iter_developed_outputs(
    filename, folder_path, developed_dir, index=None, preferred_exts=None,
):
    """Yield darktable-developed outputs for this photo in preference order.

    Lookup locations are probed in order:

      * <developed_dir>/<path_key>/<stem>.<ext> — matches how the develop
        job writes when darktable_output_dir is configured (the flat
        output dir is nested per source-folder so basename collisions
        stay one-to-one). `path_key` is derived from the folder path
        rather than its SQLite row id, so the on-disk key survives row
        deletion without risking a reused id silently inheriting stale
        outputs — see `developed_folder_key`.
      * <folder_path>/developed/<stem>.<ext> — the default develop-job
        location, naturally disambiguated because each source folder has
        its own developed/ subdir.
      * <developed_dir>/<stem>.<ext> — legacy flat layout used by older
        versions of the develop job. Probed last so that any new
        folder-scoped output wins, but kept so libraries developed before
        the per-folder nesting convention still light up their developed
        render on export.

    Extensions are matched case-insensitively so exports still pick up
    developed files written with uppercase extensions — e.g. IMG_0001.JPG
    — which can happen on case-sensitive filesystems when
    darktable_output_format is configured with uppercase, or for files
    placed manually. Stems are matched case-sensitively so that two photos
    whose filenames differ only by case (e.g. Bird1.CR3 and bird1.CR3 in
    the same folder on a case-sensitive filesystem) resolve to distinct
    developed files.

    JPG is preferred over TIFF when both exist unless the caller passes a
    TIFF-first preference for TIFF exports.

    Pass `index` (a _DevelopedDirIndex) to amortize directory scans
    across many photos in the same export.
    """
    stem = os.path.splitext(filename)[0]
    candidates = []
    if developed_dir and folder_path:
        candidates.append(os.path.join(developed_dir, developed_folder_key(folder_path)))
    if folder_path:
        candidates.append(os.path.join(folder_path, "developed"))
    if developed_dir:
        candidates.append(developed_dir)
    if index is None:
        index = _DevelopedDirIndex()
    for base in candidates:
        yield from index.iter_matches(base, stem, preferred_exts=preferred_exts)


def _find_developed_output(
    filename, folder_path, developed_dir, index=None, preferred_exts=None,
):
    """Return the first darktable-developed output for this photo, or None."""
    for path in _iter_developed_outputs(
        filename, folder_path, developed_dir, index, preferred_exts=preferred_exts,
    ):
        return path
    return None


def _working_copy_can_satisfy_export(
    photo, recipe, max_size, wc_max, vireo_dir, exif_data=None, folder_path=None
):
    """Return True when the working copy can preserve requested export pixels."""
    if not max_size or max_size <= 0:
        return False
    if max_size > wc_max:
        return False
    # For RAW primaries with an edit recipe, the working copy is unreliable
    # while the RAW source is available: libraries built before the
    # highlight-preserving RAW decode landed carry working copies derived
    # from clipped sources (camera JPEG or the JPEG-first RAW path), and
    # EDIT_MATH_VERSION purges previews/thumbnails but not working copies.
    # Reusing such a copy would silently apply the recipe to clipped bytes.
    # If the RAW source is offline/missing, though, the working copy is the
    # only local fallback for resized exports.
    if (
        recipe
        and os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
        and folder_path
        and os.path.exists(os.path.join(folder_path, photo["filename"]))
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

    When use_working_copy is True (resize is requested), prefers the working
    copy so RAW files are served from a pre-decoded JPEG (faster).  When
    use_working_copy is False (full-resolution export), always uses the
    original file to avoid silently downscaling via a capped working copy.

    photo is a sqlite3.Row (supports [] but not .get()), so we use
    bracket access with a guard for the optional working_copy_path field.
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
    developed_dir, developed_index, output_ext, exif_data,
):
    """Resolve the source candidate used before export allocates a filename."""
    for dev_candidate in _iter_developed_outputs(
        photo["filename"],
        folder_path,
        developed_dir,
        developed_index,
        preferred_exts=_developed_ext_preference(output_ext),
    ):
        if _developed_can_satisfy_size(
            dev_candidate, photo, max_size, recipe, exif_data=exif_data,
        ):
            return dev_candidate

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
        return None, None, "original folder is not reachable"
    photo_destination = os.path.normpath(os.path.join(base, subfolder) if subfolder else base)
    path = _export_requested_path(
        photo, folder_path, photo_destination, template, output_ext,
        species_list[0] if species_list else None, seq_counters,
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
    developed_dir = options.get("developed_dir") or ""
    subfolder = (
        normalize_subfolder_name(options.get("subfolder_name"))
        if options.get("export_to_subfolder") else ""
    )

    photos_map = db.photos.get_by_ids(photo_ids)
    folders = db.workspace_folders.visible_folder_paths(db.require_workspace_id())
    species_map = db.photo_species.get_species_for_photos(photo_ids)
    exif_data_map = _get_photo_exif_data(db, photo_ids)
    edit_recipes = db.edits.get_photo_recipes(photo_ids)
    edit_recipes.update(options.get("recipe_overrides") or {})
    developed_index = _DevelopedDirIndex()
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
            developed_dir=developed_dir,
            developed_index=developed_index,
            output_ext=output_ext,
            exif_data=exif_data_map.get(pid),
        )
        requested_path, destination_base, reason = _preview_requested_path(
            photo, folder_path, source_path, destination, subfolder, template,
            output_ext, species_map.get(pid, []), seq_counters,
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
