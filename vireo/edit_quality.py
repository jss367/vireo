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
    white: float
    area: float
    # Transient comparison data only. Never stored in a prepared Version.
    luma: np.ndarray = field(repr=False, compare=False)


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
        luma = cv2.cvtColor(pixels, cv2.COLOR_RGB2GRAY)
        y = luma.astype(np.float32)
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
        float(np.mean(y > 230)),
        float(foreground.mean()),
        luma,
    )


def _unit(value):
    return min(1.0, max(0.0, value))


def washes_out_background(source: Evidence, render: Evidence) -> bool:
    """Reject broad highlight loss even before hard clipping sets in."""
    return (render.white > source.white + .10
            and render.glare > source.glare + .02
            and render.background_edges < .85 * source.background_edges)


def _lost_whites(source, render):
    # Protect only flat, nearly white patches at their original positions.
    # Darkening textured highlights can recover detail. New whites elsewhere
    # cannot compensate for turning a genuinely white patch gray.
    if source.luma is render.luma:
        return 0.
    y = source.luma
    flat = (y > 250) & (cv2.blur(y, (7, 7)) > 249)
    after = render.luma
    if y.shape != after.shape:
        # Embedded previews and RAW renders can round to different sizes.
        after = cv2.resize(after, (y.shape[1], y.shape[0]))
    return float(np.mean(flat & (after < 230)))


def score_edit(source: Evidence, render: Evidence) -> EditScore:
    """Score preservation against the original. Sharpening earns no extra detail credit."""
    # A broad acceptable range keeps a black animal dark and white plumage
    # light. Resist moving a well-exposed subject to rescue its surroundings.
    distance = max(0.0, 85 - render.middle, render.middle - 175)
    drift = max(0.0, abs(render.middle - min(175, max(85, source.middle))) - 12)
    light = _unit(1 - distance / 85 - drift / 100)
    texture = (render.texture + 1) / (source.texture + 1)
    span = (render.span + 8) / (source.span + 8)
    clarity = _unit(texture / 0.88)
    glare = _unit(render.glare * 2)
    background = 1 - 0.75 * glare - 0.25 * _unit(render.background_edges / 4)
    endpoints = _unit(1 - 3 * (render.shadows + render.highlights))
    # Losing flat whites to a gray wash is not highlight recovery.
    endpoints = _unit(endpoints - 3 * _lost_whites(source, render))
    cast = max(abs(a - b) for a, b in zip(source.color, render.color, strict=True))
    natural = _unit(1 - 3 * cast - max(0.0, 0.85 - span, span - 1.20))
    artifacts = _unit(1 - max(0.0, texture - 1.25) - max(0.0, render.noise - source.noise - 0.5) / 4)
    return EditScore(light, clarity, background, endpoints, natural, artifacts, _unit(sqrt(render.area) / 0.5))
