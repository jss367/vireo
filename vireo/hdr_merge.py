"""Merge an exposure bracket into one relative radiance image.

Each frame is turned into scene-linear light and divided by its exposure
(shutter time × ISO), so every frame estimates the same radiance. The merge
is a weighted mean of those estimates, where a frame's weight says how far
its pixel can be trusted:

- A rendered frame (JPEG, PNG) is trusted most in its midtones and least
  near black and white, per channel, because the camera's tone curve has
  already clipped both ends.
- A RAW frame is trusted in proportion to its exposure, since a longer
  exposure collected more light, except where the sensor was at or near its
  ceiling (``highlight_reconstruction.saturated_sensels``), where the frame
  measured only a lower bound and is left out.

Hand-held frames are aligned to the first frame before merging
(``frame_alignment``). Sources are never changed.
"""

from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
from export import _claim_export_path
from frame_alignment import alignment_view, estimate_step, homogeneous, warp_to_reference
from image_loader import RAW_EXTENSIONS, load_image
from offline_cache import resolve_original_path
from PIL import Image

# A frame whose aligned view correlates less than this with the first frame
# is not the same scene.
MIN_CORRELATION = 0.5
# A bracket is shot from one position at one focal length, so a fit that
# changes the magnification this much has locked onto something else.
MAX_SCALE_CHANGE = 0.03
# Every frame keeps at least this weight, so a pixel no frame can be trusted
# on is still defined. It grows steeply as the exposure shortens (two stops
# shorter is 65,536 times the weight), which makes the shortest exposure, the
# one that clipped least, decide such a pixel. The cap keeps it far below any
# trusted weight.
_FLOOR, _FLOOR_POWER, _FLOOR_CAP = 1e-30, 8, 1e-6

Checkpoint = Callable[[], None]
Progress = Callable[[int, int, str], None]

_LUMA = np.array([0.2126, 0.7152, 0.0722], dtype=np.float32)


@dataclass(frozen=True)
class _Frame:
    photo: dict
    path: Path
    # Shutter time × ISO / 100: the light this frame recorded per unit radiance.
    exposure: float

    @property
    def name(self) -> str:
        return self.photo["filename"]

    @property
    def is_raw(self) -> bool:
        return self.path.suffix.lower() in RAW_EXTENSIONS


def _resize(pixels: np.ndarray, input_size: int, *, interpolation: int | None = None) -> np.ndarray:
    import cv2

    if not input_size or max(pixels.shape[:2]) <= input_size:
        return pixels
    factor = input_size / max(pixels.shape[:2])
    size = (max(1, round(pixels.shape[1] * factor)), max(1, round(pixels.shape[0] * factor)))
    return cv2.resize(pixels, size, interpolation=cv2.INTER_AREA if interpolation is None else interpolation)


def _sensor_to_image(sensor_map: np.ndarray, flip: int) -> np.ndarray:
    """Rotate a sensor-orientation map the way LibRaw rotates the decoded image."""
    turns = {3: 2, 5: 1, 6: -1}.get(flip, 0)
    return np.rot90(sensor_map, turns) if turns else sensor_map


def _load_raw(frame: _Frame, input_size: int) -> tuple[np.ndarray, np.ndarray]:
    """Scene-linear pixels and a per-pixel trust map for one RAW frame."""
    import cv2
    import rawpy
    from highlight_reconstruction import saturated_sensels
    from image_loader import _postprocess_raw_linear

    try:
        with rawpy.imread(str(frame.path)) as raw:
            # Read before the decode: it rebuilds these sensels in place.
            saturated = saturated_sensels(raw)
            flip = raw.sizes.flip
            if saturated is None:
                raise ValueError(
                    f"{frame.name}: Vireo cannot tell which pixels of this RAW format are overexposed, "
                    "so it cannot merge it. Export the bracket as JPEG and merge those."
                )
            with _postprocess_raw_linear(raw) as image:
                pixels = image.pixels
    except (rawpy.LibRawError, OSError) as exc:
        raise ValueError(f"{frame.name}: could not decode this RAW file ({exc})") from exc
    saturated = _sensor_to_image(saturated, flip)
    height, width = pixels.shape[:2]
    if abs(saturated.shape[0] / saturated.shape[1] - height / width) > 0.01:
        raise ValueError(f"{frame.name}: the decoded image does not match the sensor layout, so it cannot be merged")
    # Demosaicing spreads a saturated sensel into its neighbours.
    spread = cv2.dilate(saturated.astype(np.float32), np.ones((5, 5), dtype=np.uint8))
    pixels = _resize(pixels, input_size)
    spread = cv2.resize(spread, pixels.shape[1::-1], interpolation=cv2.INTER_AREA)
    # A resized pixel that is one quarter saturated sensels is fully untrusted.
    spread = np.clip(cv2.GaussianBlur(spread, (0, 0), 1.5) * 4.0, 0.0, 1.0)
    return pixels, (1.0 - spread)[:, :, None]


def _load_rendered(frame: _Frame, input_size: int) -> tuple[np.ndarray, np.ndarray]:
    """Scene-linear pixels and a per-channel trust map for one rendered frame."""
    levels = np.arange(256, dtype=np.float32) / 255
    linear_lut = np.where(levels <= 0.04045, levels / 12.92, ((levels + 0.055) / 1.055) ** 2.4)
    # Prefer midrange samples; clipped black and white carry no measurement.
    trust_lut = np.clip(np.minimum(linear_lut, 1 - linear_lut), 0, 1).astype(np.float32)
    image = load_image(str(frame.path), max_size=input_size or None)
    if image is None:
        raise ValueError(f"Could not read original {frame.path.name}")
    with ExitStack() as stack:
        stack.enter_context(image)
        if not isinstance(image, Image.Image):
            raise ValueError(f"Could not read {frame.name} as a rendered image")
        samples = np.asarray(stack.enter_context(image.convert("RGB")))
    # Each channel has its own trust, so a clipped red channel recovers detail
    # from another frame while green and blue stay with this one.
    return linear_lut[samples].astype(np.float32), trust_lut[samples]


def _luminance_view(linear: np.ndarray) -> tuple[np.ndarray, float]:
    """Scene-linear luminance at alignment size, and that size relative to the frame."""
    return alignment_view(linear @ _LUMA)


def _comparable(luminance: np.ndarray, gain: float) -> np.ndarray:
    """A frame's luminance as it would look at another exposure, clipped at
    white and gamma-encoded, so shadows count in the comparison."""
    view = luminance * np.float32(gain)
    np.clip(view, 0.0, 1.0, out=view)
    return np.power(view, np.float32(1 / 2.2), out=view)


def _align(first: tuple[np.ndarray, float], frame: _Frame, linear: np.ndarray) -> tuple[np.ndarray, float]:
    """Affine map (3×3, alignment-view coordinates) from the first frame to
    this one, and the view's size relative to the frame.

    ``first`` is the first frame's luminance view and exposure. Both frames
    are compared at the longer of the two exposures: what that exposure blew
    out is then white in both, where at the shorter exposure one frame would
    show detail the other never recorded.
    """
    import cv2

    reference, first_exposure = first
    view, scale = _luminance_view(linear)
    longer = max(first_exposure, frame.exposure)
    failed = ValueError(
        f"Could not align {frame.name} with the first photo. Select frames of one scene taken from the same "
        "position, or turn off “Align hand-held frames” for a tripod bracket."
    )
    try:
        correlation, step = estimate_step(
            _comparable(reference, longer / first_exposure), _comparable(view, longer / frame.exposure),
        )
    except cv2.error as exc:
        raise failed from exc
    change = abs(float(np.sqrt(abs(np.linalg.det(step[:, :2])))) - 1.0)
    if correlation < MIN_CORRELATION or change > MAX_SCALE_CHANGE:
        raise failed
    return homogeneous(step), scale


def _merge_frames(
    frames: list[_Frame], input_size: int, checkpoint: Checkpoint, progress: Progress, *, align: bool = True,
) -> np.ndarray:
    """Weighted mean radiance of the bracket, in the first frame's geometry
    and relative to the longest exposure."""
    longest = max(frame.exposure for frame in frames)
    radiance = weights = reference = None
    for index, frame in enumerate(frames):
        checkpoint()
        progress(index, len(frames) + 1, "Loading " + frame.name)
        linear, trust = _load_raw(frame, input_size) if frame.is_raw else _load_rendered(frame, input_size)
        if radiance is not None and linear.shape != radiance.shape:
            raise ValueError("The bracketed images must have matching dimensions")
        covered = None
        if align and reference is None:
            reference = _luminance_view(linear)[0]
        elif align:
            checkpoint()
            progress(index, len(frames) + 1, "Aligning " + frame.name)
            transform, scale = _align((reference, frames[0].exposure), frame, linear)
            covered = warp_to_reference(
                np.ones(linear.shape[:2], dtype=np.float32), transform, 1.0 / scale, mask=True,
            )[:, :, None]
            linear = warp_to_reference(linear, transform, 1.0 / scale)
            trust = warp_to_reference(trust, transform, 1.0 / scale, mask=True).reshape(*linear.shape[:2], -1)
        # A RAW frame's trust is per pixel and scales with the light it collected.
        weight = trust * np.float32(frame.exposure / longest) if frame.is_raw else trust
        floor = min(_FLOOR_CAP, _FLOOR * (longest / frame.exposure) ** _FLOOR_POWER)
        weight = np.maximum(weight, np.float32(floor))
        if covered is not None:
            # Outside this frame's edge the warp holds mirrored pixels, not a
            # measurement: no weight at all, not even the floor. The first
            # frame is never warped, so every pixel keeps one measurement.
            weight *= covered
        linear *= weight * np.float32(longest / frame.exposure)
        if radiance is None:
            radiance, weights = linear, np.array(weight)
        else:
            radiance += linear
            weights += weight
    radiance /= weights
    return radiance


def _tone_map(pixels: np.ndarray) -> np.ndarray:
    """Reinhard luminance compression followed by the sRGB transfer curve."""
    np.maximum(pixels, 0, out=pixels)
    luminance = pixels @ _LUMA
    scale = 0.18 / np.exp(np.log(luminance + 1e-6).mean())
    pixels *= (scale / (1 + scale * luminance))[:, :, None]
    pixels = np.clip(pixels, 0, 1)
    pixels = np.where(pixels <= 0.0031308, 12.92 * pixels, 1.055 * pixels ** (1 / 2.4) - 0.055)
    return np.rint(pixels * 255).astype(np.uint8)


def _bracket(db: Any, vireo_dir: str, photo_ids: list[int], folders: dict[int, str]) -> list[_Frame]:
    """The selected frames with their exposures, refusing a set that is not a bracket."""
    photos = db.photos.get_by_ids(photo_ids)
    if set(photos) != set(photo_ids) or set(db.photo_visibility.visible_photo_ids(photo_ids)) != set(photo_ids):
        raise ValueError("Every selected photo must be available in the current workspace")
    camera = db.photo_metadata.camera_data_by_ids(photo_ids)
    rows = [{**photos[pid], **camera[pid]} for pid in photo_ids]
    for photo in rows:
        shutter = photo["shutter_speed"]
        if not isinstance(shutter, (float, int)) or not np.isfinite(shutter) or shutter <= 0:
            raise ValueError(f"Missing or invalid shutter speed for {photo['filename']}")
    if len({photo["aperture"] for photo in rows if photo["aperture"] is not None}) > 1:
        raise ValueError("Use a bracket captured at a fixed aperture")
    if len({Path(photo["filename"]).suffix.lower() in RAW_EXTENSIONS for photo in rows}) > 1:
        raise ValueError(
            "Select RAW frames or rendered frames, not both: a camera JPEG has a tone curve applied, "
            "so its brightness cannot be compared with a RAW file's."
        )
    isos = [photo["iso"] for photo in rows]
    known = [iso for iso in isos if isinstance(iso, (float, int)) and iso > 0]
    if 0 < len(known) < len(isos):
        raise ValueError("Some of these photos have no recorded ISO, so their exposures cannot be compared with the others")
    frames = []
    for photo in rows:
        gain = photo["iso"] / 100 if len(known) == len(isos) else 1.0
        original, _ = resolve_original_path(db, photo, vireo_dir, folders)
        if not original or not Path(original).is_file():
            raise ValueError(f"Original unavailable for {photo['filename']}")
        frames.append(_Frame(photo, Path(original), float(photo["shutter_speed"] * gain)))
    exposures = sorted(frame.exposure for frame in frames)
    # A third of a stop apart at least; auto-ISO alone moves less than that.
    if exposures[-1] / exposures[0] < 1.25:
        raise ValueError("Choose frames taken at different shutter speeds: these exposures differ by less than a third of a stop")
    return frames


def create_hdr(
    db: Any, vireo_dir: str, *, photo_ids: list[int], destination: str, output_format: str,
    input_size: int, checkpoint: Checkpoint, progress: Progress, align: bool = True,
) -> dict[str, Any]:
    import cv2

    folders = {f["id"]: f["path"] for f in db.folders.tree()}
    frames = _bracket(db, vireo_dir, photo_ids, folders)
    first = frames[0].photo
    destination = destination or folders.get(first["folder_id"], "")
    if not destination or not Path(destination).is_dir():
        raise ValueError("Choose an existing destination folder; the source folder may be offline.")
    pixels = _merge_frames(frames, input_size, checkpoint, progress, align=align)
    total = len(frames) + 1
    checkpoint()
    progress(len(frames), total, "Encoding HDR merge")
    # Radiance HDR stores no negative light; a RAW frame's out-of-gamut
    # colors decode slightly below zero.
    pixels = _tone_map(pixels) if output_format == "jpg" else np.maximum(pixels, 0, out=pixels)
    ok, encoded = cv2.imencode("." + output_format, pixels[:, :, ::-1])
    if not ok:
        raise ValueError("Could not encode HDR merge")
    checkpoint()
    path, stream = _claim_export_path(str(Path(destination) / f"{Path(first['filename']).stem}_hdr.{output_format}"))
    complete = False
    try:
        with stream:
            stream.write(encoded)
        checkpoint()
        complete = True
    finally:
        if not complete:
            Path(path).unlink(missing_ok=True)
    progress(total, total, "HDR merge saved")
    return {
        "path": path, "width": pixels.shape[1], "height": pixels.shape[0], "photo_count": len(frames),
        "aligned": align,
    }
