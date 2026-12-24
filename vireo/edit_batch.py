"""Field-scoped development edits shared by batch editing and presets."""

import copy
import json
import math
from typing import Any

from edit_recipe import _ADJUSTMENT_RANGES, _OPTICS_KEYS, ADJUSTMENT_SECTIONS, RecipeError, _number, normalize_recipe

# Explicit paths make a missing source value mean "reset this setting", while
# settings outside the selection always retain the destination's value.
FIELDS = []
for name, bounds in _ADJUSTMENT_RANGES.items():
    FIELDS.append({
        "path": f"adjustments.{name}",
        "label": name.replace("_", " ").capitalize(),
        "group": "Lens corrections" if name in _OPTICS_KEYS else "Adjustments",
        "min": bounds[0], "max": bounds[1],
        "step": 0.1 if name == "exposure" else 1, "default": 0,
    })
FIELDS += [
    {"path": "adjustments.lens_profile", "label": "Automatic lens profile", "group": "Lens corrections"},
    {"path": "adjustments.denoise_mode", "label": "Denoise method", "group": "Adjustments"},
    {"path": "adjustments.sharpen_radius", "label": "Sharpening radius", "group": "Adjustments",
     "min": 0.5, "max": 3, "step": 0.1, "default": 1},
    *({"path": f"adjustments.white_balance.{name}", "label": name.capitalize(), "group": "White balance",
       "min": -100, "max": 100, "step": 1, "default": 0} for name in ("temperature", "tint")),
    *({"path": f"adjustments.{name}", "label": label, "group": "Color"} for name, label in (
        ("tone_curve", "Tone curve"), ("point_curves", "Point curves"),
        ("hsl", "Color mixer"), ("point_color", "Point Color"), ("color_grading", "Color grading"),
    )),
    *({"path": name, "label": label, "group": "Geometry"} for name, label in (
        ("rotation", "Rotation"), ("flip", "Flips"), ("straighten", "Straighten"), ("crop", "Crop"),
    )),
    {"path": "local", "label": "Subject and background", "group": "Local adjustments"},
]
FIELD_MAP = {field["path"]: field for field in FIELDS}


def validate_fields(fields):
    if not isinstance(fields, list) or not fields:
        raise RecipeError("Select at least one setting")
    if any(not isinstance(path, str) or path not in FIELD_MAP for path in fields):
        raise RecipeError("Unsupported development setting")
    return list(dict.fromkeys(fields))


# Recipe values are arbitrary JSON.
def get_value(recipe, path, default=None) -> Any:
    value = recipe or {}
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            return default
        value = value[part]
    return value


def put_value(recipe, path, value):
    parts = path.split(".")
    node = recipe
    for part in parts[:-1]:
        node = node.setdefault(part, {})
    if value is None:
        node.pop(parts[-1], None)
    else:
        node[parts[-1]] = copy.deepcopy(value)


def _transferable_fields(normalized, fields):
    """Drop painted ranges as a unit so a small painted edit cannot spread.

    The recipe is already a fresh normalized copy. When every local adjustment
    needs paint, also drop the field so a paste cannot reset the target's mask.
    """
    local = (normalized or {}).get("local")
    if not local or (fields is not None and "local" not in fields):
        return fields
    ranges = local.get("ranges", [])
    if not any("brush" in item for item in ranges):
        return fields
    remaining = [item for item in ranges if "brush" not in item]
    if remaining:
        local["ranges"] = remaining
    else:
        del local["ranges"]
        if not (local["regions"] or local.get("background_denoise")):
            if fields is None or fields == ["local"]:
                raise RecipeError("Cannot copy only painted ranges. Select other settings to transfer.")
            return [path for path in fields if path != "local"]
    return fields


def validate_operation(recipe, fields=None, mode="replace"):
    return _prepare_operation(recipe, fields, mode)[0]


def _prepare_operation(recipe, fields, mode):
    if not isinstance(recipe, dict):
        raise RecipeError("recipe must be a JSON object")
    if mode not in ("replace", "merge", "relative"):
        raise RecipeError("mode must be replace, merge, or relative")
    if fields is not None:
        fields = validate_fields(fields)
    if mode != "replace" and fields is None:
        raise RecipeError("Selected settings are required")
    normalized = recipe
    if mode == "relative":
        for path in fields:
            field = FIELD_MAP[path]
            if "min" not in field:
                raise RecipeError("Relative edits require numeric adjustments")
            # A delta can span the entire slider range, including negative
            # sharpening and noise reduction. Validate before touching photos.
            span = field["max"] - field["min"]
            _number(get_value(recipe, path), path, -span, span)
    else:
        normalized = normalize_recipe(recipe)
        fields = _transferable_fields(normalized, fields)
        for path in fields or []:
            field = FIELD_MAP[path]
            value = get_value(recipe, path)
            if "min" in field and value is not None:
                _number(value, path, field["min"], field["max"])
    return fields, normalized


def _transform_retained_crop(current, result, native_size):
    """Map an existing crop through the old and new post-rotation geometry."""
    old_rotation = current.get("rotation", 0)
    new_rotation = result.get("rotation", 0)
    old_flip = current.get("flip") or {}
    new_flip = result.get("flip") or {}
    if old_rotation == new_rotation and old_flip == new_flip:
        return
    crop = current["crop"]
    aspect = native_size[0] / native_size[1] if native_size and all(native_size) else None
    old_aspect = 1 / aspect if aspect and old_rotation in (90, 270) else aspect
    new_aspect = 1 / aspect if aspect and new_rotation in (90, 270) else aspect

    def straighten(x, y, angle, ratio):
        if not angle or not ratio:
            return x, y
        cos, sin = math.cos(math.radians(angle)), math.sin(math.radians(angle))
        dx, dy = (x - .5) * ratio, y - .5
        return (dx * cos - dy * sin) / ratio + .5, dx * sin + dy * cos + .5

    corners = []
    delta = (new_rotation - old_rotation) % 360
    for x in (crop["x"], crop["x"] + crop["w"]):
        for y in (crop["y"], crop["y"] + crop["h"]):
            px, py = straighten(x, y, -current.get("straighten", 0), old_aspect)
            if old_flip.get("horizontal"):
                px = 1 - px
            if old_flip.get("vertical"):
                py = 1 - py
            if delta == 90:
                px, py = 1 - py, px
            elif delta == 180:
                px, py = 1 - px, 1 - py
            elif delta == 270:
                px, py = py, 1 - px
            if new_flip.get("horizontal"):
                px = 1 - px
            if new_flip.get("vertical"):
                py = 1 - py
            px, py = straighten(px, py, result.get("straighten", 0), new_aspect)
            corners.append((px, py))
    # Match the editor's bounding rectangle and clamp it to the image. Integer
    # millionths keep rounding from producing x + w > 1 at image boundaries.
    bounds = {}
    for axis, size, index in (("x", "w", 0), ("y", "h", 1)):
        lo = min(point[index] for point in corners)
        hi = max(point[index] for point in corners)
        extent = max(1, min(1_000_000, round((hi - lo) * 1_000_000)))
        start = max(0, min(1_000_000 - extent, round(lo * 1_000_000)))
        bounds[axis], bounds[size] = start / 1_000_000, extent / 1_000_000
    result["crop"] = bounds


def _enable_selected_sections(result, fields):
    """An explicit edit reactivates that panel and keeps its other sliders."""
    disabled = result.get("disabled")
    if not disabled:
        return
    if "local" in fields:
        disabled.pop("local", None)
    inactive = disabled.get("adjustments", {})
    selected = {path.split(".")[1] for path in fields if path.startswith("adjustments.")}
    for keys in ADJUSTMENT_SECTIONS.values():
        if selected.intersection(keys):
            for key in keys:
                if key in inactive:
                    result.setdefault("adjustments", {})[key] = inactive.pop(key)


def compose_recipe(current, source, fields=None, mode="replace", *, native_size=None) -> dict[str, Any] | None:
    """Compose without rebinding masks; the caller owns target mask access."""
    fields, normalized = _prepare_operation(source, fields, mode)
    if fields is None:
        # Inactive settings belong to the source photo, including any
        # snapshot references that would otherwise escape mask rebinding.
        if normalized and "disabled" in normalized:
            normalized.pop("disabled")
            return normalize_recipe(normalized)
        return normalized
    result = copy.deepcopy(current or {})
    _enable_selected_sections(result, fields)
    for path in fields:
        value = get_value(normalized, path)
        if path == "adjustments.sharpen_radius" and mode != "relative":
            # Radius is meaningful on a sharpened destination even when the
            # source patch contains no sharpen strength of its own.
            value = get_value(source, path)
            if value is not None:
                value = _number(value, path, 0.5, 3)
        if mode == "relative":
            field = FIELD_MAP[path]
            value += get_value(result, path, field["default"])
            value = max(field["min"], min(field["max"], value))
        put_value(result, path, value)
    if "crop" not in fields and (current or {}).get("crop") and {"rotation", "flip"}.intersection(fields):
        _transform_retained_crop(current, result, native_size)
    return normalize_recipe(result)


def _restore_preset_radius(normalized, source, fields):
    # A partial preset can own radius without owning sharpen strength. Full
    # photo normalization drops an inactive radius, but a preset must keep it
    # for destinations which already have sharpening enabled.
    path = "adjustments.sharpen_radius"
    if path in fields:
        radius = get_value(source, path)
        if radius is not None:
            radius = _number(radius, path, 0.5, 3)
            if radius != 1:
                put_value(normalized, path, radius)
    return normalized


def encode_preset(recipe, fields):
    fields = validate_operation(recipe, fields, "merge")
    selected = compose_recipe({}, recipe, fields, "merge") or {}
    if selected.get("local"):
        # Presets carry region values, never a reference to a source image's
        # snapshot. A valid sentinel keeps the normal recipe schema reusable;
        # application always replaces it with the target's own snapshot.
        selected["local"]["mask"].pop("corrected", None)
        selected["local"]["mask"].update(ref="000000000000", source_digest="preset")
        selected = normalize_recipe(selected) or {}
    _restore_preset_radius(selected, recipe, fields)
    return json.dumps({"recipe": selected, "fields": fields}, separators=(",", ":"))


def decode_preset(raw):
    stored = json.loads(raw) if isinstance(raw, str) else raw
    if isinstance(stored, dict) and "fields" in stored:
        fields = validate_fields(stored["fields"])
        recipe = _restore_preset_radius(normalize_recipe(stored["recipe"]) or {}, stored["recipe"], fields)
        return recipe, fields
    return normalize_recipe(stored), None
