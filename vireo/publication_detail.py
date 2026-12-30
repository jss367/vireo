"""Check native subject and background noise after the automatic crop and tone are known."""

from copy import deepcopy

import cv2
import numpy as np
from camera_denoise import apply_camera_denoise, resolve_profile
from edit_recipe import normalize_recipe
from float_image import FloatImage
from image_edits import _mask_for_source, apply_recipe_to_loaded_image, detail_render_scale
from local_masks import ASPECT_TOLERANCE
from PIL import Image
from publication_quality import FULL, projected_mask

# Keep native pixels, including a border wider than the denoiser's search
# radius. Only measure the middle of each patch, away from grid seams.
_SIDE = 96
_BORDER = 16
_GRID = 6


def _origin(size, crop):
    return round(crop["x"] * size[0]), round(crop["y"] * size[1])


def _windows(size, recipe, mask, region):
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
    # The subject may fill only a few percent of the crop. Search a denser
    # grid for interior patches but bound the number actually filtered.
    grid = _GRID if region == "background" else 24
    nx, ny = min(grid, width // _SIDE), min(grid, height // _SIDE)
    for j in range(ny):
        for i in range(nx):
            x = int((i + .5) * width / nx) - _SIDE // 2
            y = int((j + .5) * height / ny) - _SIDE // 2
            # Leave the mask boundary and the feather transition out.
            x0, y0 = max(0, int((x - margin) * scale)), max(0, int((y - margin) * scale))
            x1, y1 = int((x + _SIDE + margin) * scale) + 1, int((y + _SIDE + margin) * scale) + 1
            portion = fg[y0:y1, x0:x1]
            if region == "boundary":
                include = .15 < portion.mean() < .85
            else:
                include = portion.all() if region == "subject" else not portion.any()
            if include:
                windows.append((left + x, top + y, left + x + _SIDE, top + y + _SIDE))
    if len(windows) > _GRID**2:
        return [windows[i] for i in np.linspace(0, len(windows) - 1, _GRID**2, dtype=int)]
    return windows


def background_windows(size, recipe, mask):
    return _windows(size, recipe, mask, "background")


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


def _statistics(rgb):
    """Measure color and brightness variation only in unclipped, even-toned patches."""
    ycc = cv2.cvtColor(rgb, cv2.COLOR_RGB2YCrCb).astype(np.float32)
    inner = slice(_BORDER, -_BORDER)

    def centers(plane):
        return plane.reshape(-1, _SIDE, _SIDE)[:, inner, inner]

    smooth = cv2.GaussianBlur(ycc, (0, 0), 2)
    low, high = np.percentile(centers(smooth[..., 0]), (5, 95), axis=(1, 2))
    flat = (low > 8) & (high < 247) & (high - low < 18)
    residual = np.abs(ycc - smooth)
    levels = [np.median(centers(channel), axis=(1, 2)) / .67449 for channel in cv2.split(residual)]
    # Retain edge measurements on textured patches too, including plumage.
    gray = cv2.GaussianBlur(ycc[..., 0], (0, 0), 1.5)
    edges = centers(cv2.magnitude(cv2.Sobel(gray, -1, 1, 0), cv2.Sobel(gray, -1, 0, 1)))
    return flat, np.column_stack((levels[0], np.maximum(levels[1], levels[2]))), edges


def _choose_amount(samples, rendered, profile, current, *, subject, count):
    """Compare blends of one correction, using the same noise estimate as export."""
    with samples.convert("RGB") as source:
        pixels = np.asarray(source)
    with (apply_camera_denoise(samples, 100, profile=profile, strength_source=rendered) as filtered,
          filtered.convert("RGB") as corrected):
        delta = np.asarray(corrected).astype(np.float32) - pixels

    def measure(amount):
        rgb = np.clip(pixels + delta * (amount / 100) + .5, 0, 255).astype(np.uint8)
        return _statistics(rgb)

    flat, grain, edges = measure(current)
    # Boundary tiles provide real detail (e.g. bill against sky), never a
    # noise estimate. Interior gradients in shadow can be dominated by grain.
    flat[count:] = False
    if flat.sum() < 3:
        return current
    # A bright, low-noise background can limit the filter's response to
    # luminance grain. Still credit real improvement in visible color noise.
    before = np.median(grain[flat], axis=0)
    noisy = before >= (3 if subject else 2)
    if not noisy.any():
        return current
    # Test the same edge pixels at every strength. A featureless patch
    # has no reliable edges to protect, only noise.
    strong = edges > max(32, 8 * before[0], np.percentile(edges, 97))
    if subject and not strong.any():
        return current
    contrast = edges[strong].sum()
    # Reserve the strongest blends for pronounced residual noise (about
    # five to six display levels). Keep a little original texture on the bird.
    for amount in ((90, 68, 50) if subject else (100, 85, 65)):
        if amount > 16 * before.max() + 10:
            continue
        if amount <= current:
            break
        _, after, trial = measure(amount)
        if trial[strong].sum() < .97 * contrast:
            continue
        remaining = np.median(after[flat], axis=0)
        if (remaining[noisy] <= .8 * before[noisy]).any() and (remaining <= before + .25).all():
            return amount
    return current


def _amounts(recipe):
    adjustments = recipe.get("adjustments", {})
    base = adjustments.get("noise_reduction", 0)
    levels = {"subject": base, "background": base}
    for region in recipe.get("local", {}).get("regions", []):
        amount = base + region["adjustments"].get("noise_reduction", 0)
        levels[region["region"]] = min(100, max(0, amount))
    return levels


def _with_amounts(recipe, amounts, snapshot):
    """Use the subject blend globally and encode the background difference locally."""
    result = deepcopy(recipe)
    base = amounts["subject"]
    controls = result.setdefault("adjustments", {})
    controls.update(noise_reduction=base, denoise_mode="camera")
    local = result.setdefault("local", {})
    regions = {r["region"]: r["adjustments"] for r in local.get("regions", [])}
    for values in regions.values():
        values.pop("noise_reduction", None)
    delta = amounts["background"] - base
    if delta:
        regions.setdefault("background", {})["noise_reduction"] = delta
        if "mask" not in local:
            local["mask"] = {**snapshot(), "feather": 6}
    local["regions"] = [{"region": key, "adjustments": values} for key, values in regions.items() if values]
    if not local["regions"] and not local.get("ranges") and not local.get("mask", {}).get("corrected"):
        result.pop("local")
    return normalize_recipe(result)


def refine_detail(image, recipe, photo, mask, snapshot, checkpoint=lambda: None):
    """Refine one automatic winner. Never stack two denoisers on the subject."""
    local = recipe.get("local", {})
    if mask is None or local.get("background_denoise"):
        return recipe
    aligned = _mask_for_source(image, mask)
    width, height = image.size
    if aligned is None or abs((aligned.width / aligned.height) / (width / height) - 1) > ASPECT_TOLERANCE:
        return recipe
    background = background_windows(image.size, recipe, aligned)
    controls = recipe.get("adjustments", {})
    # Only vary a single camera-aware pass. Stacked or spatially varying
    # detail cannot be reproduced by interpolating one patch correction.
    combined = [*local.get("regions", []), *local.get("ranges", [])]
    sharpened = controls.get("sharpen") or any(item["adjustments"].get("sharpen") for item in combined)
    spatial = any(item["adjustments"].get("noise_reduction") for item in local.get("ranges", []))
    # Low or missing ISO normally gets no first pass. A substantial lift
    # can reveal noise there too. Never replace a chosen standard filter.
    camera = controls.get("denoise_mode") == "camera"
    lifted = any(
        adj.get("shadows", 0) >= 30 or adj.get("exposure", 0) >= .5
        for adj in (controls, *(item["adjustments"] for item in combined))
    )
    eligible = camera or (lifted and not controls.get("noise_reduction"))
    subject = _windows(image.size, recipe, aligned, "subject") if eligible and not (sharpened or spatial) else []
    if len(subject) >= 3:
        checkpoint()
        current = _amounts(recipe)
        plain = _with_amounts(recipe, {"subject": 0, "background": 0}, snapshot)
        origin = _origin(image.size, recipe.get("crop", FULL))
        with apply_recipe_to_loaded_image(
            image, plain, native_size=image.size, local_mask=mask, camera_metadata=photo,
        ) as rendered:
            profile = resolve_profile(photo)
            chosen = current.copy()
            border = _windows(image.size, recipe, aligned, "boundary")
            checkpoint()
            with _samples(rendered, subject + border, origin) as samples:
                chosen["subject"] = _choose_amount(
                    samples, rendered, profile, current["subject"], subject=True, count=len(subject),
                )
            if chosen["subject"] > current["subject"]:
                if len(background) >= 3:
                    checkpoint()
                    with _samples(rendered, background, origin) as samples:
                        chosen["background"] = _choose_amount(
                            samples, rendered, profile, current["background"], subject=False, count=len(background),
                        )
                return _with_amounts(recipe, chosen, snapshot)
    # Without a verified subject improvement, retain the existing protected
    # background pass. Its outward fade leaves even boundary feathers intact.
    if len(background) >= 3:
        amount = background_amount(image, background, recipe, photo, mask=mask, checkpoint=checkpoint)
        if amount:
            local = recipe.get("local") or {"mask": snapshot()}
            return normalize_recipe({**recipe, "local": {**local, "background_denoise": amount}})
    return recipe
