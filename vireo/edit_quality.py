"""Compare renderings of one exposure. These measurements never rank different photos."""

from dataclasses import dataclass, field
from math import ceil, sqrt

import cv2
import numpy as np


@dataclass(frozen=True)
class Evidence:
    middle: float
    span: float
    texture: float
    noise: float
    color: tuple[float, float, float]
    shadows: float
    highlights: float
    glare: float
    background_edges: float
    bright_background: float
    area: float
    luminance: np.ndarray = field(repr=False, compare=False)

    def washes_out(self, source: Evidence) -> bool:
        """Catch a broad loss of background detail even below the clipping threshold."""
        return self.bright_background > source.bright_background + 0.10 and (
            self.background_edges < 0.85 * source.background_edges or self.glare > source.glare + 0.10
        )


@dataclass(frozen=True)
class EditScore:
    exposure: float
    clarity: float
    background: float
    endpoints: float
    naturalness: float
    artifacts: float
    composition: float

    @property
    def total(self) -> float:
        return (
            0.25 * self.exposure
            + 0.20 * self.clarity
            + 0.15 * self.background
            + 0.15 * self.endpoints
            + 0.10 * self.naturalness
            + 0.10 * self.artifacts
            + 0.05 * self.composition
        )


def _interior(region):
    # Keep the transition from fur to sky out of the texture measurement.
    # Tiny or thin subjects can lose their entire interior to erosion.
    radius = max(1, min(8, round(sqrt(region.sum()) * 0.015)))
    core = cv2.erode(region.astype("uint8"), np.ones((3, 3), "uint8"), iterations=radius) != 0
    return core if core.sum() >= max(32, region.sum() * 0.25) else region


def _detail_window(core, eye):
    if eye:
        h, w = core.shape
        x, y = int(eye[0] * w), int(eye[1] * h)
        if 0 <= x < w and 0 <= y < h and core[y, x]:
            radius = max(5, round(sqrt(core.sum()) * 0.12))
            window = np.zeros_like(core)
            window[max(0, y - radius) : y + radius + 1, max(0, x - radius) : x + radius + 1] = True
            if (window & core).sum() >= 32:
                return window & core
    return core


def measure_edit(image, box, foreground=None, eye=None) -> Evidence:
    """Meter the interior for tone and a reliable eye neighborhood for detail.

    Without a mask, inset the detection to avoid including its corners. Only
    the area outside the entire detection counts as background.
    """
    w, h = image.size
    if foreground is None:
        x, y, width, height = (box[k] for k in "xywh")
        left, top = max(0, int(x * w)), max(0, int(y * h))
        right, bottom = min(w, ceil((x + width) * w)), min(h, ceil((y + height) * h))
        foreground = np.zeros((h, w), dtype=bool)
        foreground[top:bottom, left:right] = True
        dx, dy = (right - left) // 8, (bottom - top) // 8
        core = np.zeros_like(foreground)
        core[top + dy : bottom - dy, left + dx : right - dx] = True
    else:
        core = _interior(foreground)
    if not core.any():
        raise ValueError("No visible subject to meter")
    with image.convert("RGB") as rgb:
        pixels = np.asarray(rgb)
        y = cv2.cvtColor(pixels, cv2.COLOR_RGB2GRAY).astype(np.float32)
    subject = y[core]
    low, middle, high = np.percentile(subject, [5, 50, 95])
    window = _detail_window(core, eye)
    # Band-pass contrast separates structure from the finest grain. Use a
    # robust percentile so an isolated catchlight cannot decide the edit.
    smooth = cv2.GaussianBlur(y, (0, 0), 0.85)
    structure = np.abs(smooth - cv2.GaussianBlur(smooth, (0, 0), 2.5))
    texture = np.percentile(structure[window], 85)
    residual = np.abs(y - smooth)
    flat = core & (structure < 2)
    noise = np.median(residual[flat if flat.sum() >= 32 else core])
    # Relative channel means preserve the animal's own colors, including casts.
    mean = pixels[core].mean(axis=0)
    red, green, blue = mean / max(24.0, mean.mean())
    color = float(red), float(green), float(blue)
    bg = ~foreground
    # A large expanse of display white competes with the subject. No extra
    # credit for making the sky gray or for crossing a clipping threshold.
    glare = np.clip((y[bg] - 238) / 17, 0, 1).mean() if bg.any() else 0.0
    edges = np.minimum(structure[bg], 12).mean() if bg.any() else 0.0
    return Evidence(
        float(middle),
        float(high - low),
        float(texture),
        float(noise),
        color,
        float(np.mean(subject < 12)),
        float(np.mean(subject > 245)),
        float(glare),
        float(edges),
        float(np.mean(y[bg] > 230)) if bg.any() else 0.0,
        float(foreground.mean()),
        # Compare the same patches across renders. Average away grain and
        # tolerate the small size differences between camera and RAW decodes.
        cv2.resize(y, (128, 128), interpolation=cv2.INTER_AREA),
    )


def _unit(value):
    return min(1.0, max(0.0, value))


def score_edit(source: Evidence, render: Evidence) -> EditScore:
    """Score preservation against the original. Sharpening earns no extra detail credit."""
    # Preserve naturally dark or light subjects with intact tones. Blocked
    # shadows and blown highlights still benefit from moving toward midtones.
    dark = 45 <= source.middle < 85 and source.shadows < 0.02 and source.span >= 40
    light_plumage = source.middle > 175 and source.highlights < 0.02 and source.span < 70
    floor = source.middle if dark else 85
    ceiling = source.middle if light_plumage else 175
    distance = max(0.0, floor - render.middle, render.middle - ceiling)
    target = min(ceiling, max(floor, source.middle))
    drift = max(0.0, abs(render.middle - target) - (18 if dark else 12))
    light = _unit(1 - distance / 85 - drift / 100)
    texture = (render.texture + 1) / (source.texture + 1)
    span = (render.span + 8) / (source.span + 8)
    clarity = _unit(texture / 0.88)
    glare = _unit(render.glare * 2)
    background = 1 - 0.75 * glare - 0.25 * _unit(render.background_edges / 4)
    endpoints = _unit(1 - 3 * (render.shadows + render.highlights))
    # Preserve blank white sky, but let a RAW render reveal structure in
    # water or foliage that the camera preview rendered as featureless white.
    kernel = np.ones((3, 3), np.uint8)
    white = cv2.erode(source.luminance, kernel) > 249
    spread = cv2.morphologyEx(render.luminance, cv2.MORPH_GRADIENT, kernel)
    gray_wash = white & (render.luminance < 230) & (spread < 6)
    endpoints = _unit(endpoints - 3 * float(gray_wash.mean()))
    cast = max(abs(a - b) for a, b in zip(source.color, render.color, strict=True))
    natural = _unit(1 - 3 * cast - max(0.0, 0.85 - span, span - 1.20))
    artifacts = _unit(1 - max(0.0, texture - 1.25) - max(0.0, render.noise - source.noise - 0.5) / 4)
    return EditScore(light, clarity, background, endpoints, natural, artifacts, _unit(sqrt(render.area) / 0.5))
