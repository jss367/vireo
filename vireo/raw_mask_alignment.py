"""Register camera-rendered masks to a linear RAW without moving photo pixels.

An embedded JPEG can include a sensor border crop and a radial lens correction.
Fit a small displacement in a common, upright frame. The two directions let the
renderer sample a camera mask and the brush paint back into that same mask.
"""
from __future__ import annotations

import logging
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from threading import Lock

import cv2
import numpy as np
from image_loader import RAW_DECODE_LINEAR, RAW_EXTENSIONS, aligned_source_state, embedded_mask_reference, load_image
from PIL import Image

_EDGE = 1280
_UNAVAILABLE = object()
_cache = OrderedDict()
_lock = Lock()
log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Registration:
    # Displacements in units of the long edge, centered on the image.
    to_camera: np.ndarray
    to_sensor: np.ndarray

    def may_reach_border(self, coverage):
        """Skip the sensor pass for strokes safely inside the camera frame."""
        box = coverage.getbbox()
        if box is None:
            return False
        # Each normalized coordinate is at most .5 in magnitude, so the
        # radial terms are at most .25. Bound each axis of the displacement.
        w, h = coverage.size
        dx, dy = np.ceil(max(w, h) * (np.array([1, .5, .5, .25, .25]) @ np.abs(self.to_camera)))
        left, top, right, bottom = box
        return min(left, w - right) < dx or min(top, h - bottom) < dy


def _basis(xy):
    x, y = xy.T
    radius2 = x * x + y * y
    return np.column_stack((np.ones(len(x)), x, y, x * radius2, y * radius2))


def _fit(src, dst):
    return np.linalg.lstsq(_basis(src), dst - src, rcond=None)[0]


def _matches(camera, sensor):
    """Track well-separated corners in both directions to reject ambiguous texture."""
    points = cv2.goodFeaturesToTrack(camera, 1500, .003, 12)
    if points is None or len(points) < 30:
        return None
    options = dict(winSize=(25, 25), maxLevel=3)
    targets, ok, _ = cv2.calcOpticalFlowPyrLK(camera, sensor, points, None, **options)
    back, valid, _ = cv2.calcOpticalFlowPyrLK(sensor, camera, targets, None, **options)
    keep = (ok & valid).ravel().astype(bool)
    keep &= np.linalg.norm((back - points)[:, 0], axis=1) < .75
    return points[keep, 0], targets[keep, 0]


def estimate_registration(camera, sensor):
    """Fit only small, supported corrections that improve on identity."""
    height, width = camera.shape
    edge = max(camera.shape)
    pairs = _matches(camera, sensor)
    if pairs is None:
        return None
    center = (np.array([width, height]) - 1) / 2
    a, b = ((p - center) / edge for p in pairs)
    valid = np.linalg.norm(a - b, axis=1) < .035
    # Reject inconsistent matches before the final subpixel fit.
    for tolerance in (3, 1.2, .75):
        if valid.sum() < 30:
            return None
        delta = _basis(a) @ _fit(a[valid], b[valid])
        valid &= np.linalg.norm(a + delta - b, axis=1) * edge < tolerance
    if valid.sum() < max(30, len(a) * .65):
        return None
    a, b = a[valid], b[valid]
    span = np.array([width, height]) / edge
    if np.any(np.ptp(a, axis=0) < .5 * span):
        return None
    forward, reverse = _fit(a, b), _fit(b, a)
    residual = np.linalg.norm(a + _basis(a) @ forward - b, axis=1)
    before = np.median(np.linalg.norm(a - b, axis=1))
    if before * edge < .2 or np.median(residual) >= .6 * before:
        return None
    grid = np.mgrid[-.5:.51:.1, -.5:.51:.1].reshape(2, -1).T * span
    for model in (forward, reverse):
        if np.max(np.linalg.norm(_basis(grid) @ model, axis=1)) > .035:
            return None
    projected = grid + _basis(grid) @ forward
    round_trip = projected + _basis(projected) @ reverse
    if np.max(np.linalg.norm(round_trip - grid, axis=1)) * edge > 1:
        return None
    return Registration(reverse, forward)


def remap_mask(mask, model, *, extend=False, exposed=None):
    """Sample mask pixels before recipe geometry, filling an optional exposure map.

    A sensor pixel outside the camera canvas starts with the nearest camera
    weight. A saved sensor border supplies its weight after a brush correction.
    """
    w, h = mask.size
    edge = max(w, h)
    x = np.arange(w, dtype=np.float32)[None, :]
    u = (x - (w - 1) / 2) / edge
    pixels = np.asarray(mask)
    border = cv2.BORDER_REPLICATE if extend else cv2.BORDER_CONSTANT
    strip = mask.info.get("sensor_border") if extend else None
    if not isinstance(strip, np.ndarray) or strip.shape != pixels.shape:
        strip = None
    out = np.empty_like(pixels)
    k = model.astype(np.float32) * edge
    rows = max(1, 512_000 // w)
    for top in range(0, h, rows):
        y = np.arange(top, min(h, top + rows), dtype=np.float32)[:, None]
        v = (y - (h - 1) / 2) / edge
        r2 = u * u + v * v
        dx, dy = (c[0] + u * c[1] + v * c[2] + r2 * (u * c[3] + v * c[4]) for c in k.T)
        sx, sy = x + dx, y + dy
        tile = cv2.remap(pixels, sx, sy, cv2.INTER_LINEAR, borderMode=border)
        if strip is not None or exposed is not None:
            outside = (sx < 0) | (sy < 0) | (sx > w - 1) | (sy > h - 1)
            if exposed is not None:
                exposed[top:top + rows] = outside
            if strip is not None:
                np.copyto(tile, strip[top:top + rows], where=outside)
        out[top:top + rows] = tile
    return Image.fromarray(out)


def _measure(path, linear):
    camera = embedded_mask_reference(path, _EDGE)
    if camera is None:
        return _UNAVAILABLE
    with camera:
        size = camera.size
        reference = np.asarray(camera)
    if linear is None or max(linear.size) < _EDGE:
        linear = load_image(path, max_size=_EDGE, raw_decode=RAW_DECODE_LINEAR)
    if getattr(linear, "encoding", None) != "linear":
        return _UNAVAILABLE
    if abs(linear.size[0] / linear.size[1] * size[1] / size[0] - 1) > .02:
        return None
    reduced = cv2.resize(linear.pixels, size, interpolation=cv2.INTER_AREA)
    gray = cv2.cvtColor(reduced, cv2.COLOR_RGB2GRAY)
    sensor = np.rint(np.sqrt(np.clip(gray, 0, 1)) * 255).astype(np.uint8)
    return estimate_registration(cv2.equalizeHist(reference), cv2.equalizeHist(sensor))


def registration_for(mask, path, linear=None):
    """Cache accepted and rejected fits per source generation. Retry failed reads."""
    if not path or mask.info.get("vireo_mask_frame") != "camera_rendered":
        return None
    if Path(path).suffix.lower() not in RAW_EXTENSIONS:
        return None
    try:
        state = aligned_source_state(path)
        with _lock:
            if state in _cache:
                _cache.move_to_end(state)
                return _cache[state]
        result = _measure(path, linear)
        if result is _UNAVAILABLE or aligned_source_state(path) != state:
            return None
    except (OSError, ValueError, cv2.error, np.linalg.LinAlgError):
        log.warning("Could not register the camera mask to the RAW frame", exc_info=True)
        return None
    with _lock:
        _cache[state] = result
        if len(_cache) > 128:
            _cache.popitem(last=False)
    return result


def sensor_mask(mask, path, linear=None):
    registration = registration_for(mask, path, linear)
    if registration is None:
        return mask
    return remap_mask(mask, registration.to_camera, extend=True)
