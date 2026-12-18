"""Merge a focus bracket into one photo that is sharp from front to back.

A focus bracket is a run of frames of one scene, each focused a little
further away than the last. The merge has three steps:

1. Align. Frames are taken in capture order and each is aligned to the one
   before it, because neighbours differ least in blur. Changing focus also
   changes the magnification slightly (focus breathing) and a hand-held
   camera drifts, so the alignment is an affine transform per frame.
2. Choose. For every pixel, the frame with the most local detail there wins.
3. Blend. The chosen regions are combined across Laplacian pyramid levels,
   so the seams between frames do not show and noise is not amplified.

Step 2 needs every frame before step 3 can start, so the aligned frames are
kept as 8-bit pixels: in memory when the whole bracket is small, otherwise in
a temporary file that is deleted when the merge ends. Sources are never
changed.
"""

import contextlib
import os
import shutil
import tempfile
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any, BinaryIO

import numpy as np
from config import config_value
from export import _claim_export_path, _get_photo_exif_data, load_export_image
from PIL import Image

# A bracket whose aligned frames need more bytes than this keeps them in a temporary file.
IN_MEMORY_BYTES = 512 << 20
# Alignment runs on a copy no larger than this; the transform is scaled up.
ALIGN_LONG_EDGE = 2048
# A step whose aligned frames correlate less than this is not the same scene.
MIN_CORRELATION = 0.5
# Focus breathing changes magnification by a few percent across a bracket.
MAX_STEP_SCALE_CHANGE = 0.15
# The saved photo is the area every frame covers; less than this is a misfit.
MIN_COMMON_AREA = 0.5
# The coarsest pyramid level is about this many pixels on its short edge.
PYRAMID_FLOOR = 24

Checkpoint = Callable[[], None]
Progress = Callable[[int, int, str], None]


def capture_order(photos: list[Any]) -> list[Any]:
    """Photos in the order the camera took them.

    A bracket's frames can share a capture second, so the filename, which
    carries the camera's own counter, breaks ties.
    """
    return sorted(photos, key=lambda p: (p["timestamp"] or "", p["filename"]))


def _alignment_view(rgb: np.ndarray) -> tuple[np.ndarray, float]:
    """Luminance at alignment size, and that size as a fraction of the frame."""
    import cv2

    gray = cv2.cvtColor(rgb, cv2.COLOR_RGB2GRAY)
    scale = min(1.0, ALIGN_LONG_EDGE / max(gray.shape))
    if scale < 1.0:
        gray = cv2.resize(gray, None, fx=scale, fy=scale, interpolation=cv2.INTER_AREA)
    return gray.astype(np.float32), scale


def _coarse_shift(previous: np.ndarray, current: np.ndarray) -> tuple[float, float]:
    """Whole-frame translation from ``previous`` to ``current``, by phase
    correlation on small copies. It finds a hand-held shift of any size,
    which the iterative fit below cannot when it starts too far away."""
    import cv2

    factor = min(1.0, 256 / max(previous.shape))
    small = [
        cv2.resize(view, None, fx=factor, fy=factor, interpolation=cv2.INTER_AREA) if factor < 1.0 else view
        for view in (previous, current)
    ]
    window = cv2.createHanningWindow(small[0].shape[::-1], cv2.CV_32F)
    (dx, dy), response = cv2.phaseCorrelate(small[0], small[1], window)
    # A weak peak is no evidence of a shift; start the fit from no shift.
    if response < 0.05:
        return 0.0, 0.0
    return dx / factor, dy / factor


def _estimate_step(previous: np.ndarray, current: np.ndarray) -> tuple[float, np.ndarray]:
    """Affine map from ``previous``'s coordinates to ``current``'s.

    Coarse to fine: each pass starts from the one before it, so the
    full-size pass only refines.
    """
    import cv2

    warp = np.eye(2, 3, dtype=np.float32)
    warp[:, 2] = _coarse_shift(previous, current)
    correlation = 0.0
    levels = max(1, min(4, int(np.log2(min(previous.shape) / 96))))
    for level in reversed(range(levels)):
        factor = 1.0 / (1 << level)
        if level:
            template = cv2.resize(previous, None, fx=factor, fy=factor, interpolation=cv2.INTER_AREA)
            image = cv2.resize(current, None, fx=factor, fy=factor, interpolation=cv2.INTER_AREA)
        else:
            template, image = previous, current
        warp[:, 2] *= factor
        criteria = (cv2.TERM_CRITERIA_EPS | cv2.TERM_CRITERIA_COUNT, 30 if level == 0 else 100, 1e-6)
        correlation, warp = cv2.findTransformECC(template, image, warp, cv2.MOTION_AFFINE, criteria, None, 5)
        warp[:, 2] /= factor
    return float(correlation), warp


def _homogeneous(affine: np.ndarray) -> np.ndarray:
    return np.vstack([affine, [0.0, 0.0, 1.0]]).astype(np.float64)


def _warp(image: np.ndarray, transform: np.ndarray, scale: float, *, mask: bool = False) -> np.ndarray:
    """Resample ``image`` into the first frame's coordinates.

    ``transform`` is in alignment-view coordinates; ``scale`` is the size of
    ``image`` relative to that view. Pixels from outside the frame are
    mirrored so the edge adds no false detail; the final crop removes them.
    """
    import cv2

    matrix = transform[:2].astype(np.float32).copy()
    matrix[:, 2] *= scale
    height, width = image.shape[:2]
    if mask:
        return cv2.warpAffine(image, matrix, (width, height), flags=cv2.INTER_NEAREST | cv2.WARP_INVERSE_MAP)
    return cv2.warpAffine(
        image, matrix, (width, height),
        flags=cv2.INTER_CUBIC | cv2.WARP_INVERSE_MAP, borderMode=cv2.BORDER_REFLECT,
    )


def _focus_measure(rgb: np.ndarray) -> np.ndarray:
    """Local detail per pixel: smoothed squared Laplacian of luminance.

    The window grows with the frame so sensor noise at full resolution does
    not decide which frame a smooth area comes from.
    """
    import cv2

    long_edge = max(rgb.shape[:2])
    luminance = cv2.cvtColor(rgb, cv2.COLOR_RGB2GRAY).astype(np.float32)
    cv2.GaussianBlur(luminance, (0, 0), 0.7 * max(1.0, long_edge / 4096), dst=luminance)
    laplacian = cv2.Laplacian(luminance, cv2.CV_32F, ksize=3)
    np.square(laplacian, out=laplacian)
    return cv2.GaussianBlur(laplacian, (0, 0), float(np.clip(long_edge / 1000, 2.0, 8.0)), dst=laplacian)


def _common_box(valid: np.ndarray) -> tuple[int, int, int, int]:
    """Largest box (top, bottom, left, right) of all-valid pixels, found by
    trimming the side with the most invalid pixels until none are left."""
    rows, cols = np.nonzero(valid)
    if not rows.size:
        return 0, 0, 0, 0
    top, bottom, left, right = int(rows.min()), int(rows.max()) + 1, int(cols.min()), int(cols.max()) + 1
    while top < bottom and left < right:
        box = valid[top:bottom, left:right]
        edges = [box[0].mean(), box[-1].mean(), box[:, 0].mean(), box[:, -1].mean()]
        worst = int(np.argmin(edges))
        if edges[worst] == 1.0:
            break
        if worst == 0:
            top += 1
        elif worst == 1:
            bottom -= 1
        elif worst == 2:
            left += 1
        else:
            right -= 1
    return top, bottom, left, right


def _add_weighted_pyramid(
    image: np.ndarray, weight: np.ndarray, bands: list[np.ndarray], levels: int,
) -> None:
    """Add ``image``'s Laplacian pyramid, weighted level by level, to ``bands``.

    ``bands[levels]`` is the coarsest (Gaussian) level. Each level is added
    and dropped before the next is built, and ``image`` is overwritten, so a
    full-size frame costs two float copies of itself rather than four.
    """
    import cv2

    for level in range(levels):
        smaller = cv2.pyrDown(image)
        cv2.subtract(image, cv2.pyrUp(smaller, dstsize=image.shape[1::-1]), dst=image)
        image *= weight[:, :, None]
        bands[level] += image
        image, weight = smaller, cv2.pyrDown(weight)
    image *= weight[:, :, None]
    bands[levels] += image


def _empty_pyramid(shape: tuple[int, int], levels: int) -> list[np.ndarray]:
    """Zeroed levels with the sizes ``cv2.pyrDown`` gives a ``shape`` image."""
    height, width = shape
    bands = []
    for _ in range(levels + 1):
        bands.append(np.zeros((height, width, 3), dtype=np.float32))
        height, width = (height + 1) // 2, (width + 1) // 2
    return bands


class _FrameSpool:
    """The aligned frames, written once and read back once in the same order."""

    def __init__(self, count: int, shape: tuple[int, int]) -> None:
        self.shape = shape
        self.frame_bytes = shape[0] * shape[1] * 3
        self.needed = count * self.frame_bytes
        self.memory: list[np.ndarray] = []
        self.file: BinaryIO | None = None
        if self.needed > IN_MEMORY_BYTES:
            free = shutil.disk_usage(tempfile.gettempdir()).free
            if free < self.needed:
                raise ValueError(
                    f"Stacking these photos needs about {self.needed / 1e9:.1f} GB of temporary disk space and "
                    f"{tempfile.gettempdir()} has {free / 1e9:.1f} GB free. "
                    "Choose a smaller size or fewer photos."
                )
            self.file = tempfile.TemporaryFile()  # noqa: SIM115 - closed by close()

    def _failed(self, exc: OSError) -> ValueError:
        return ValueError(
            f"Could not keep a temporary copy of the aligned photos in {tempfile.gettempdir()} "
            f"({exc.strerror or exc}). It needs about {self.needed / 1e9:.1f} GB. "
            "Choose a smaller size or fewer photos."
        )

    def write(self, pixels: np.ndarray) -> None:
        if self.file is None:
            self.memory.append(pixels)
            return
        try:
            self.file.write(np.ascontiguousarray(pixels).data)
        except OSError as exc:
            raise self._failed(exc) from exc

    def frames(self) -> Iterator[np.ndarray]:
        if self.file is None:
            yield from self.memory
            return
        count = self.file.tell() // self.frame_bytes
        self.file.seek(0)
        for _ in range(count):
            pixels = np.empty((*self.shape, 3), dtype=np.uint8)
            try:
                read = self.file.readinto(pixels.data)
            except OSError as exc:
                raise self._failed(exc) from exc
            if read != self.frame_bytes:
                raise ValueError("The temporary copy of the aligned photos is incomplete. Try again.")
            yield pixels

    def close(self) -> None:
        self.memory.clear()
        if self.file is not None:
            self.file.close()


@dataclass
class _Stack:
    """The aligned frames of one bracket and what the merge knows about them."""

    count: int
    shape: tuple[int, int] = (0, 0)
    spool: _FrameSpool | None = None
    best_measure: np.ndarray | None = None
    best_frame: np.ndarray | None = None
    valid: np.ndarray | None = None
    transform: np.ndarray = field(default_factory=lambda: np.eye(3))
    previous_view: np.ndarray | None = None
    view_scale: float = 1.0
    added: int = 0

    def _open(self, rgb: np.ndarray) -> None:
        self.shape = rgb.shape[:2]
        self.spool = _FrameSpool(self.count, self.shape)
        self.previous_view, self.view_scale = _alignment_view(rgb)
        self.valid = np.ones(self.previous_view.shape, dtype=np.uint8)

    def add(self, rgb: np.ndarray, name: str) -> None:
        """Align one frame to the bracket, keep it, and score its detail."""
        import cv2

        if self.spool is None:
            self._open(rgb)
            aligned = rgb
        else:
            if rgb.shape[:2] != self.shape:
                raise ValueError(
                    f"{name} is {rgb.shape[1]} × {rgb.shape[0]} pixels and the first photo is "
                    f"{self.shape[1]} × {self.shape[0]}. Stack photos with matching dimensions and crops."
                )
            view, _ = _alignment_view(rgb)
            try:
                correlation, step = _estimate_step(self.previous_view, view)
            except cv2.error as exc:
                raise ValueError(_misfit(name)) from exc
            change = abs(float(np.sqrt(abs(np.linalg.det(step[:, :2])))) - 1.0)
            if correlation < MIN_CORRELATION or change > MAX_STEP_SCALE_CHANGE:
                raise ValueError(_misfit(name))
            self.transform = _homogeneous(step) @ self.transform
            self.previous_view = view
            aligned = _warp(rgb, self.transform, 1.0 / self.view_scale)
            self.valid &= _warp(np.ones(view.shape, dtype=np.uint8), self.transform, 1.0, mask=True)
        self.spool.write(aligned)
        measure = _focus_measure(aligned)
        if self.best_measure is None:
            self.best_measure = measure
            self.best_frame = np.zeros(self.shape, dtype=np.uint16)
        else:
            sharper = measure > self.best_measure
            self.best_measure[sharper] = measure[sharper]
            self.best_frame[sharper] = self.added
        self.added += 1

    def crop_box(self) -> tuple[int, int, int, int]:
        """The area every frame covers, in frame pixels, one alignment pixel
        inside the measured edge so rounding never keeps a mirrored pixel."""
        top, bottom, left, right = _common_box(self.valid)
        if (bottom - top) * (right - left) < MIN_COMMON_AREA * self.valid.size:
            raise ValueError(
                "These photos share too little of the frame to stack. "
                "Select frames of one scene taken from the same position."
            )
        if self.valid.all():
            return 0, self.shape[0], 0, self.shape[1]
        up = 1.0 / self.view_scale
        return (
            int(np.ceil((top + 1) * up)), int(np.floor((bottom - 1) * up)),
            int(np.ceil((left + 1) * up)), int(np.floor((right - 1) * up)),
        )

    def blend(self, checkpoint: Checkpoint, progress: Callable[[int, str], None]) -> np.ndarray:
        """Combine each frame's chosen pixels across pyramid levels."""
        import cv2

        levels = max(1, int(np.log2(min(self.shape) / PYRAMID_FLOOR)))
        bands = _empty_pyramid(self.shape, levels)
        for index, pixels in enumerate(self.spool.frames()):
            checkpoint()
            progress(index, "Blending")
            chosen = (self.best_frame == index).astype(np.float32)
            if not chosen.any():
                continue
            # A one-pixel feather keeps the choice from switching frames on
            # single noisy pixels; the weights of all frames still sum to one.
            cv2.GaussianBlur(chosen, (0, 0), 1.0, dst=chosen)
            _add_weighted_pyramid(pixels.astype(np.float32), chosen, bands, levels)
        merged = bands.pop()
        while bands:
            band = bands.pop()
            merged = cv2.add(cv2.pyrUp(merged, dstsize=band.shape[1::-1]), band, dst=band)
        np.clip(merged, 0, 255, out=merged)
        np.rint(merged, out=merged)
        return merged.astype(np.uint8)

    def close(self) -> None:
        if self.spool is not None:
            self.spool.close()


def _misfit(name: str) -> str:
    return (
        f"Could not align {name} with the photo before it. "
        "Select frames of one scene taken from the same position, in the order they were shot."
    )


def stack_frames(
    frames: Iterator[tuple[str, np.ndarray]], count: int, *, checkpoint: Checkpoint, progress: Progress,
) -> np.ndarray:
    """Merge ``count`` RGB frames, given in capture order, into one image.

    Returns the merged pixels cropped to the area every frame covers.
    Progress counts each frame twice: once aligned, once blended.
    """
    stack = _Stack(count)
    total = 2 * count + 1
    try:
        for index, (name, rgb) in enumerate(frames):
            checkpoint()
            progress(index, total, "Aligning " + name)
            stack.add(rgb, name)
        checkpoint()
        top, bottom, left, right = stack.crop_box()
        merged = stack.blend(checkpoint, lambda index, phase: progress(count + index, total, phase))
        return np.ascontiguousarray(merged[top:bottom, left:right])
    finally:
        stack.close()


def _load_frames(
    db: Any, vireo_dir: str, ordered: list[Any], folders: dict[int, str], *, input_size: int, config: dict,
) -> Iterator[tuple[str, np.ndarray]]:
    """Each photo's export pixels, current edits included."""
    photo_ids = [photo["id"] for photo in ordered]
    recipes = db.edits.get_photo_recipes(photo_ids)
    exif = _get_photo_exif_data(db, photo_ids)
    for photo in ordered:
        try:
            with load_export_image(
                photo, vireo_dir, folders,
                recipe=recipes.get(photo["id"]),
                exif_data=exif.get(photo["id"]),
                max_size=input_size or None,
                wc_max=config_value(config, "working_copy_max_size"),
                developed_dir=config.get("darktable_output_dir", "") or "",
            ) as img:
                if input_size:
                    # The renderer may return a full-size developed image.
                    img.thumbnail((input_size, input_size), Image.Resampling.LANCZOS)
                pixels = np.asarray(img.convert("RGB"))
        except (OSError, ValueError) as exc:
            raise ValueError(f"{photo['filename']}: {exc}") from exc
        yield photo["filename"], pixels


def create_focus_stack(
    db: Any, vireo_dir: str, *, photo_ids: list[int], destination: str, output_format: str,
    input_size: int, config: dict, checkpoint: Checkpoint, progress: Progress,
) -> dict[str, Any]:
    """Render, align, merge and save the selected bracket beside its first frame."""
    photos = db.photos.get_by_ids(photo_ids)
    folders = {f["id"]: f["path"] for f in db.folders.tree()}
    if any(pid not in photos or photos[pid]["folder_id"] not in folders for pid in photo_ids):
        raise ValueError("A selected photo is no longer available in this workspace")
    ordered = capture_order([photos[pid] for pid in photo_ids])
    first = ordered[0]
    destination = destination or folders[first["folder_id"]]
    # Do not recreate a disconnected volume's path on the local filesystem.
    if not os.path.isdir(destination):
        raise ValueError("The destination folder is unavailable. Choose an existing folder.")

    count = len(ordered)
    total = 2 * count + 1
    frames = _load_frames(db, vireo_dir, ordered, folders, input_size=input_size, config=config)
    merged = stack_frames(frames, count, checkpoint=checkpoint, progress=progress)

    checkpoint()
    progress(total - 1, total, "Saving focus stack")
    stem = os.path.splitext(os.path.basename(first["filename"]))[0]
    # Exclusive creation handles concurrent jobs and existing outputs.
    out_path, stream = _claim_export_path(os.path.join(destination, f"{stem}_stack.{output_format}"))
    complete = False
    try:
        with stream, Image.fromarray(merged) as output:
            if output_format == "jpg":
                output.save(stream, format="JPEG", quality=95, subsampling=0)
            else:
                output.save(stream, format="PNG")
        checkpoint()
        complete = True
    finally:
        if not complete:
            # A cancelled or failed save leaves no partial file behind.
            with contextlib.suppress(OSError):
                os.unlink(out_path)
    progress(total, total, "Focus stack saved")
    height, width = merged.shape[:2]
    return {
        "path": out_path, "width": width, "height": height, "photo_count": count,
        "first_photo": first["filename"], "last_photo": ordered[-1]["filename"],
    }
