"""Warp registered photos onto one surface and blend them along seams.

`cv2.Stitcher` finds each photo's camera (focal length and rotation) but its
Python API composes only onto a sphere. `compose` does the composing step
with the same OpenCV building blocks the stitcher uses (block gain
compensation, graph-cut seams, multi-band blending), on the surface the
caller names:

- ``spherical``: any sweep, however wide or tall. Straight lines bow.
- ``cylindrical``: a sweep along one row. Vertical lines stay straight.
- ``plane``: a narrow view. Every straight line stays straight, and the
  picture stretches toward its ends, so it holds a limited angle.

Photos are warped and blended one at a time, each at its own size, so the
memory in use follows the size of the panorama and not the number of photos.
"""

import math
from collections.abc import Callable, Sequence
from typing import Any

import cv2
import numpy as np

# Seams and exposure gains are found on copies this size, as cv2.Stitcher does.
SEAM_PIXELS = 100_000
# Blending holds about 25 bytes for each pixel of the panorama. Vireo opens
# images with Pillow, which refuses any over twice Image.MAX_IMAGE_PIXELS
# (178,956,970 pixels) as a decompression bomb, so a larger panorama would
# save but never show a preview or thumbnail.
MAX_OUTPUT_PIXELS = 178_000_000
JPEG_MAX_EDGE = 65_535
# A flat picture stretches by 1/cos² of the angle from its center: 5.6 times
# at 65 degrees, the reach of the widest rectilinear lenses. A cylinder
# stretches the same way above and below its horizon.
MAX_FLAT_ANGLE = 65.0

Checkpoint = Callable[[], None]
# Called with how many photos are blended so far.
Blended = Callable[[int], None]


def _intrinsics(camera: Any, aspect: float) -> np.ndarray:
    """The camera matrix for a photo `aspect` times the size it was registered at."""
    matrix = camera.K().astype(np.float32)
    matrix[:2] *= aspect
    return matrix


def _rotation(camera: Any) -> np.ndarray:
    return camera.R.astype(np.float32)


def _median_focal(cameras: Sequence[Any]) -> float:
    focals = sorted(float(camera.focal) for camera in cameras)
    middle = len(focals) // 2
    return focals[middle] if len(focals) % 2 else (focals[middle - 1] + focals[middle]) / 2


def view_angles(sizes: Sequence[tuple[int, int]], cameras: Sequence[Any], work_scale: float) -> tuple[float, float]:
    """How far the photos reach from the center of the view, in degrees.

    Returns the widest angle from the panorama's central axis, which a flat
    projection has to hold, and the widest angle above or below its horizon,
    which a cylinder has to hold. Both come from the rays through each
    photo's corners and edge midpoints.
    """
    off_axis = elevation = 0.0
    for (width, height), camera in zip(sizes, cameras, strict=True):
        w, h = width * work_scale, height * work_scale
        points = np.array(
            [[x, y, 1.0] for x in (0.0, w / 2, w) for y in (0.0, h / 2, h)], dtype=np.float64
        ).T
        rays = camera.R.astype(np.float64) @ np.linalg.inv(camera.K().astype(np.float64)) @ points
        x, y, z = rays
        off_axis = max(off_axis, float(np.degrees(np.arctan2(np.hypot(x, y), z)).max()))
        elevation = max(elevation, float(np.degrees(np.arctan2(np.abs(y), np.hypot(x, z))).max()))
    return off_axis, elevation


def check_view(projection: str, sizes: Sequence[tuple[int, int]], cameras: Sequence[Any], work_scale: float) -> None:
    """Refuse a projection that cannot hold the view these photos cover."""
    off_axis, elevation = view_angles(sizes, cameras, work_scale)
    limit = round(2 * MAX_FLAT_ANGLE)
    if projection == "plane" and off_axis > MAX_FLAT_ANGLE:
        raise ValueError(
            f"These photos cover about {min(360, round(2 * off_axis))}° and a flat projection holds up to {limit}°. "
            "Choose Cylindrical or Spherical."
        )
    if projection == "cylindrical" and elevation > MAX_FLAT_ANGLE:
        raise ValueError(
            f"These photos cover about {min(180, round(2 * elevation))}° from top to bottom and a cylindrical "
            f"projection holds up to {limit}°. Choose Spherical."
        )


def _warp(warper: Any, image: np.ndarray, camera: Any, aspect: float) -> tuple[Any, np.ndarray, np.ndarray]:
    """The photo and its coverage mask on the surface, with the corner they sit at."""
    matrix, rotation = _intrinsics(camera, aspect), _rotation(camera)
    corner, warped = warper.warp(image, matrix, rotation, cv2.INTER_LINEAR, cv2.BORDER_REFLECT)
    covered = np.full(image.shape[:2], 255, np.uint8)
    _, mask = warper.warp(covered, matrix, rotation, cv2.INTER_NEAREST, cv2.BORDER_CONSTANT)
    return corner, warped, mask


def _find_seams(
    images: Sequence[np.ndarray], cameras: Sequence[Any], projection: str, scale: float, work_scale: float,
) -> tuple[Any, list[np.ndarray]]:
    """Exposure gains and the mask of pixels each photo contributes, at seam size."""
    height, width = images[0].shape[:2]
    seam_scale = min(1.0, math.sqrt(SEAM_PIXELS / (height * width)))
    aspect = seam_scale / work_scale
    warper = cv2.PyRotationWarper(projection, scale * aspect)
    corners, warped, masks = [], [], []
    for image, camera in zip(images, cameras, strict=True):
        small = cv2.resize(image, None, fx=seam_scale, fy=seam_scale, interpolation=cv2.INTER_LINEAR_EXACT)
        corner, pixels, mask = _warp(warper, small, camera, aspect)
        corners.append(corner)
        warped.append(pixels)
        masks.append(mask)
    compensator = cv2.detail.ExposureCompensator_createDefault(cv2.detail.ExposureCompensator_GAIN_BLOCKS)
    compensator.feed(corners=corners, images=warped, masks=masks)
    finder = cv2.detail_GraphCutSeamFinder("COST_COLOR")
    found = finder.find([pixels.astype(np.float32) for pixels in warped], corners, [cv2.UMat(mask) for mask in masks])
    return compensator, [mask.get() if isinstance(mask, cv2.UMat) else mask for mask in found]


def _output_box(
    warper: Any, sizes: Sequence[tuple[int, int]], cameras: Sequence[Any], aspect: float,
    projection: str, max_edge: int | None,
) -> tuple[int, int, int, int]:
    """Where the panorama sits on the surface; refuses one too large to blend or save."""
    boxes = [
        warper.warpRoi(size, _intrinsics(camera, aspect), _rotation(camera))
        for size, camera in zip(sizes, cameras, strict=True)
    ]
    box = cv2.detail.resultRoi(corners=[b[:2] for b in boxes], sizes=[b[2:] for b in boxes])
    width, height = box[2], box[3]
    if width * height > MAX_OUTPUT_PIXELS:
        raise ValueError(
            f"This panorama would be {width:,} × {height:,} pixels ({round(width * height / 1e6):,} megapixels), "
            f"and Vireo blends up to {MAX_OUTPUT_PIXELS // 1_000_000} megapixels. Choose a smaller input size"
            + ("." if projection == "spherical" else ", or a spherical projection.")
        )
    if max_edge and max(width, height) > max_edge:
        raise ValueError(
            f"This panorama would be {width:,} × {height:,} pixels, and a JPEG holds at most {max_edge:,} on a side. "
            "Choose PNG or a smaller input size."
        )
    return box


def compose(
    images: list[np.ndarray | None], cameras: Sequence[Any], work_scale: float, *,
    projection: str, max_edge: int | None, checkpoint: Checkpoint, blended: Blended,
) -> np.ndarray:
    """Blend the registered photos into one 8-bit image on `projection`.

    `cameras` and `work_scale` come from `cv2.Stitcher` after
    `estimateTransform`, one camera per photo. Each entry of `images` is
    released as soon as it is blended. Raises ValueError, before anything is
    blended, when the projection cannot hold the view or the panorama would
    be too large.
    """
    sizes = [(image.shape[1], image.shape[0]) for image in images if image is not None]
    check_view(projection, sizes, cameras, work_scale)
    scale = _median_focal(cameras)
    aspect = 1.0 / work_scale
    warper = cv2.PyRotationWarper(projection, scale * aspect)
    box = _output_box(warper, sizes, cameras, aspect, projection, max_edge)
    checkpoint()
    compensator, seams = _find_seams([image for image in images if image is not None], cameras, projection, scale, work_scale)
    checkpoint()

    blender = cv2.detail_MultiBandBlender()
    # The blend spans 5% of the panorama's side at any input size.
    blend_width = math.sqrt(box[2] * box[3]) * 0.05
    blender.setNumBands(max(0, int(math.log2(blend_width)) - 1) if blend_width >= 2 else 0)
    blender.prepare(box)
    for index, camera in enumerate(cameras):
        image = images[index]
        if image is None:
            raise ValueError("A photo was released before it was blended")
        corner, warped, mask = _warp(warper, image, camera, aspect)
        images[index] = image = None
        warped = compensator.apply(index, corner, warped, mask)
        seam = cv2.resize(cv2.dilate(seams[index], None), mask.shape[1::-1], interpolation=cv2.INTER_LINEAR_EXACT)
        blender.feed(warped.astype(np.int16), cv2.bitwise_and(seam, mask), corner)
        del warped, mask, seam
        blended(index + 1)
        checkpoint()
    result, _ = blender.blend(None, None)
    del blender
    np.clip(result, 0, 255, out=result)
    return result.astype(np.uint8)
