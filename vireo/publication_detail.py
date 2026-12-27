"""Check native background grain after the automatic crop and tone are known."""

import cv2
import numpy as np
from camera_denoise import apply_camera_denoise, resolve_profile
from float_image import FloatImage
from image_edits import apply_recipe_to_loaded_image, detail_render_scale
from PIL import Image
from publication_quality import FULL, projected_mask

# Keep native pixels, including a border wider than the denoiser's search
# radius. Only measure the middle of each patch, away from grid seams.
_SIDE = 96
_BORDER = 16
_GRID = 6


def _origin(size, crop):
    return round(crop["x"] * size[0]), round(crop["y"] * size[1])


def background_windows(size, recipe, mask):
    """Find nonoverlapping windows in the *retained* part of the original."""
    crop = recipe.get("crop", FULL)
    left, top = _origin(size, crop)
    # Match the renderer, which rounds the endpoints independently.
    width = round((crop["x"] + crop["w"]) * size[0]) - left
    height = round((crop["y"] + crop["h"]) * size[1]) - top
    if min(width, height) < _SIDE * 2:
        return []
    # The mask is only a guide to where to sample. Avoid upsampling it to a
    # full sensor-sized array. The final renderer handles alignment and feather.
    scale = min(1., 1024 / max(width, height))
    fg = projected_mask(mask, recipe, (round(width * scale), round(height * scale)))
    if fg is None or not .005 < fg.mean() < .95:
        return []
    windows = []
    margin = 24 + (recipe.get("local", {}).get("mask", {}).get("feather") or 0)
    nx, ny = min(_GRID, width // _SIDE), min(_GRID, height // _SIDE)
    for j in range(ny):
        for i in range(nx):
            x = int((i + .5) * width / nx) - _SIDE // 2
            y = int((j + .5) * height / ny) - _SIDE // 2
            # Leave the mask boundary and the feather transition out.
            x0, y0 = max(0, int((x - margin) * scale)), max(0, int((y - margin) * scale))
            x1, y1 = int((x + _SIDE + margin) * scale) + 1, int((y + _SIDE + margin) * scale) + 1
            if not fg[y0:y1, x0:x1].any():
                windows.append((left + x, top + y, left + x + _SIDE, top + y + _SIDE))
    return windows


def _samples(image, windows, origin=(0, 0)):
    """Read source-coordinate windows from the original or its native crop."""
    patches = []
    left, top = origin
    for x, y, right, bottom in windows:
        with image.crop((x - left, y - top, right - left, bottom - top)) as tile:
            if isinstance(tile, FloatImage):
                patches.append(np.asarray(tile).copy())
            else:
                with tile.convert("RGB") as rgb:
                    patches.append(np.asarray(rgb))
    pixels = np.concatenate(patches, axis=0)
    if isinstance(image, FloatImage):
        return FloatImage(pixels, encoding=image.encoding)
    return Image.fromarray(pixels)


def _grain(image):
    """Estimate high-frequency variation away from foliage, edges and clipping."""
    with image.convert("RGB") as rgb:
        y = cv2.cvtColor(np.asarray(rgb), cv2.COLOR_RGB2GRAY).astype(np.float32)
    smooth = cv2.GaussianBlur(y, (0, 0), 2)
    inner = slice(_BORDER, -_BORDER)
    patches = smooth.reshape(-1, _SIDE, _SIDE)[:, inner, inner]
    residual = np.abs(y - smooth).reshape(-1, _SIDE, _SIDE)[:, inner, inner]
    low, high = np.percentile(patches, (5, 95), axis=(1, 2))
    flat = (low > 8) & (high < 247) & (high - low < 18)
    return np.median(residual, axis=(1, 2)) / .67449, flat


def _noise_level(samples):
    grain, flat = _grain(samples)
    if flat.sum() < max(3, len(grain) * .15):
        return 0, flat
    return float(np.median(grain[flat])), flat


def _propose_amount(image, windows, recipe, photo):
    """Screen out quiet backgrounds before developing the entire crop."""
    # Coordinates are already cropped. A black mask applies any existing
    # background adjustments, leaving subject edits out of these samples.
    tone = {k: v for k, v in recipe.items() if k != "crop"}
    if "local" in tone:
        local = tone["local"]
        tone["local"] = {**local, "mask": {**local["mask"], "feather": 0}}
    with _samples(image, windows) as samples, Image.new("L", samples.size) as background:
        rendered = apply_recipe_to_loaded_image(
            samples, tone, local_mask=background, camera_metadata=photo, detail_scale=1.,
        )
        with rendered:
            level, _ = _noise_level(rendered)
            # Below two display levels the grain is slight. Leave mild grain
            # alone and cap the blend so real texture still contributes.
            return min(85, round(25 * level)) if level >= 2 else 0


def background_amount(image, windows, recipe, photo, *, mask=None, checkpoint=lambda: None):
    """Validate the proposed blend with the native render's filter coefficients."""
    amount = _propose_amount(image, windows, recipe, photo)
    if not amount:
        return 0
    checkpoint()
    # Tone, local detail and any first denoise pass all affect the noise
    # estimate. Develop the same crop as export before measuring it.
    origin = _origin(image.size, recipe.get("crop", FULL))
    with apply_recipe_to_loaded_image(
        image, recipe, native_size=image.size, local_mask=mask, camera_metadata=photo,
    ) as rendered, _samples(rendered, windows, origin) as samples:
        checkpoint()
        before, flat = _noise_level(samples)
        if before < 2:
            return 0
        scale = detail_render_scale(rendered.size, image.size, recipe)
        with apply_camera_denoise(
            samples, amount, profile=resolve_profile(photo), scale=scale, strength_source=rendered,
        ) as trial:
            after, _ = _grain(trial)
        return amount if np.median(after[flat]) <= .8 * before else 0
