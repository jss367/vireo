"""Wildlife detection using MegaDetector via ONNX Runtime.

Provides bounding boxes around animals in photos for quality scoring.
"""

import logging
import os
import threading

import numpy as np
from app_paths import default_path
from blank_frame import BlankFrameDetections, is_blank_frame
from clipped_subjects import (
    SEED_CONFIDENCE,
    SUPPORT_IOU,
    Extent,
    Seed,
    cut_sides,
    refine_window,
    seeds_to_refine,
    usable_seed,
    whole_subjects,
)
from focus_point import BROAD_FRAME_AREA, FocusMatch
from resource_ledger import ResourceWaitCancelled
from services.hf_cache_lock import cache_access

log = logging.getLogger(__name__)

_session = None
_lock = threading.Lock()
_download_lock = threading.Lock()

# MegaDetector ONNX model path — downloaded to ~/.vireo/models/megadetector-v6/
MEGADETECTOR_ONNX_DIR = os.path.join(default_path("models"), "megadetector-v6")
MEGADETECTOR_ONNX_PATH = os.path.join(MEGADETECTOR_ONNX_DIR, "model.onnx")

# MegaDetector input size
INPUT_SIZE = 640

# Long side of the frame the first detection pass decodes. The blank-frame
# test is calibrated at this size (``blank_frame``).
FAST_PATH_MAX_SIZE = 1280

# MegaDetector class mapping (index -> label)
CLASS_NAMES = {0: "animal", 1: "person", 2: "vehicle"}

# Raw-confidence hard floor. Every detection at or above this value is stored;
# the user-visible threshold is applied as a read-time filter from the
# effective library config. Filtering at write time would defeat the global
# detection cache — two workspaces with different thresholds over the same
# photo would otherwise need separate detector runs.
RAW_CONF_FLOOR = 0.01

# A single 640px letterboxed pass can shrink a small bird to only a handful of
# useful pixels.  When that pass has no animal box the detector is confident
# about, retry on a small overlapping crop grid.  The trigger is the confidence
# at which a box is trusted to hold an animal
# (``background_match.CONFIDENT_DETECTION``), not the lower threshold at which
# a box is merely retained: a weak box on a trunk or a branch sits beside the
# small bird the full frame scored even lower, and stopping at that box leaves
# the bird unfound.  Keeping these values detector-owned (rather than workspace
# config) makes a cached detector artifact mean the same thing in every
# workspace.  Tiled crops themselves are postprocessed at
# ``RAW_CONF_FLOOR`` (not the trigger threshold) so that a workspace lowering
# its user-visible confidence threshold can still surface small-subject boxes
# that the crop grid found — matching the full-frame pass and preserving the
# read-time-filter contract of the global detection cache.  Every seam-safe
# window is always run: ``_map_tile_detection`` rejects proposals clipped by
# internal crop boundaries, so pixel coverage alone is not enough — a subject
# whose bounding box crosses two corner crops' shared internal seam is only
# recovered by the edge-center crop that contains it as an interior box.  An
# early stop after the corner subset would silently blind those seams.
TILED_FALLBACK_TRIGGER_CONFIDENCE = 0.50
# Near the outer 15% of a box the AF point can just graze a bystander.
FOCUS_EDGE_MARGIN = 0.15
TILED_CROP_FRACTION = 0.60
FOCUS_CROP_FRACTIONS = (0.60, 0.25)
FOCUS_SHADOW_CROP_FRACTION = 0.40
# A second rendition exposes shadow detail on dark animals against bright water.
_SHADOW_LIFT = np.rint(255 * np.sqrt(np.arange(256) / 255)).astype(np.uint8)
TILED_SOURCE_MAX_SIZE = 2560
TILED_EDGE_MARGIN = 0.01
TILED_NMS_IOU = 0.45
TILED_MAX_ADDITIONS_PER_CATEGORY = 20


def ensure_megadetector_weights(progress_callback=None):
    """Ensure MegaDetector V6 ONNX weights are present on disk.

    Returns the weights path if already downloaded. Otherwise downloads from
    Hugging Face and copies into MEGADETECTOR_ONNX_DIR. Raises RuntimeError
    on failure so callers can abort rather than silently run without detection.

    The shared cache guard wraps the download helper, not this fast path, so
    a pipeline whose weights are already on disk does not wait for an
    unrelated multi-gigabyte transfer to release ``DOWNLOAD_LOCK``.

    Args:
        progress_callback: optional callable(phase: str, current: int, total: int)
            invoked before the download starts and after it completes.
    """
    if os.path.isfile(MEGADETECTOR_ONNX_PATH):
        return MEGADETECTOR_ONNX_PATH
    return _hf_download_megadetector_weights(progress_callback)


@cache_access
def _hf_download_megadetector_weights(progress_callback=None):
    """Fetch and install MegaDetector weights under the shared cache guard."""
    # Re-check after taking the shared guard so another process that just
    # finished the download hands us its result instead of starting over.
    if os.path.isfile(MEGADETECTOR_ONNX_PATH):
        return MEGADETECTOR_ONNX_PATH

    # Serialize concurrent first-run downloads. Without the lock, two parallel
    # jobs would both start a ~100 MB download; without the atomic replace
    # below, a second caller could also observe a half-copied file at the
    # final path and try to load it as ONNX.
    with _download_lock:
        if os.path.isfile(MEGADETECTOR_ONNX_PATH):
            return MEGADETECTOR_ONNX_PATH

        os.makedirs(MEGADETECTOR_ONNX_DIR, exist_ok=True)

        if progress_callback:
            progress_callback(
                "Downloading MegaDetector V6 (~100 MB, first run only)...", 0, 1
            )
        log.info("MegaDetector weights missing — downloading from Hugging Face")

        try:
            from hub_download import fetch_hub_file
            from models import ONNX_REPO

            # Published by rename, so other threads only ever observe the
            # missing state or a fully written weights file.
            fetch_hub_file(
                ONNX_REPO, "model.onnx", MEGADETECTOR_ONNX_PATH,
                subfolder="megadetector-v6",
            )
        except Exception as e:  # broad: the hub client raises a wide set; re-raised with the reason
            raise RuntimeError(
                f"Failed to download MegaDetector V6 weights: {e}. "
                "Check your network connection and retry, or download manually "
                "from Settings → Identification → Manage models."
            ) from e

        if not os.path.isfile(MEGADETECTOR_ONNX_PATH):
            raise RuntimeError(
                "MegaDetector download completed but weights file is missing at "
                f"{MEGADETECTOR_ONNX_PATH}."
            )

        size_mb = round(os.path.getsize(MEGADETECTOR_ONNX_PATH) / 1024 / 1024, 1)
        log.info("MegaDetector weights downloaded (%s MB)", size_mb)
        if progress_callback:
            progress_callback(
                f"MegaDetector V6 ready ({size_mb} MB)", 1, 1
            )

        return MEGADETECTOR_ONNX_PATH


def _get_session():
    """Load MegaDetector ONNX session (cached singleton).

    Uses double-checked locking to ensure only one thread creates the
    session, even when multiple threads call this concurrently.
    """
    global _session
    if _session is not None:
        return _session

    from onnx_runtime import acquire_session_cache_lock

    with acquire_session_cache_lock(
        _lock,
        label="MegaDetector session cache",
    ):
        if _session is None:
            if not os.path.exists(MEGADETECTOR_ONNX_PATH):
                raise RuntimeError(
                    f"MegaDetector ONNX model not found at {MEGADETECTOR_ONNX_PATH}. "
                    "Download it from the Models page in Settings."
                )

            from onnx_runtime import create_session
            from resource_ledger import resolve_resource_pure_cancel_check

            # Pure cancel probe: ``create_session``'s ledger.acquire
            # runs while ``_lock`` is still held; the pause-aware probe
            # would park ``wait_if_paused`` under the cache lock and
            # block every unpaused peer waiting on MegaDetector until
            # Resume.
            #
            # Default provider order on purpose: MegaDetector is the one
            # model Vireo runs where CoreML is a large win. It is a CNN, so
            # CoreML takes essentially the whole graph instead of fragmenting
            # it — 0.016s vs 0.176s per frame on an M3 Max, ~11x. Vireo's
            # transformer models go the other way and are pinned to CPU (see
            # ``masking.py`` and the external-data branch in
            # ``onnx_runtime.create_session``); do not "unify" them.
            _session = create_session(
                MEGADETECTOR_ONNX_PATH,
                cancel_check=resolve_resource_pure_cancel_check(),
            )
            log.info("MegaDetector ONNX model loaded")

    return _session


def _preprocess(image_array):
    """Preprocess image for MegaDetector ONNX input.

    Uses letterbox resize: scale to fit INPUT_SIZE while preserving
    aspect ratio, then center-pad to a square.

    Args:
        image_array: numpy RGB array (H, W, 3) uint8

    Returns:
        (input_tensor, preprocess_info) where:
            input_tensor: numpy float32 array (1, 3, 640, 640)
            preprocess_info: tuple (scale, pad_x, pad_y, orig_w, orig_h)
    """
    h, w = image_array.shape[:2]

    # Letterbox resize: scale to fit INPUT_SIZE, pad to square
    scale = min(INPUT_SIZE / h, INPUT_SIZE / w)
    new_w = int(w * scale + 0.5)
    new_h = int(h * scale + 0.5)

    from PIL import Image

    img = Image.fromarray(image_array).resize((new_w, new_h), Image.BILINEAR)

    # Pad to INPUT_SIZE x INPUT_SIZE (center padding with gray=114)
    pad_x = (INPUT_SIZE - new_w) // 2
    pad_y = (INPUT_SIZE - new_h) // 2

    padded = np.full((INPUT_SIZE, INPUT_SIZE, 3), 114, dtype=np.uint8)
    padded[pad_y : pad_y + new_h, pad_x : pad_x + new_w] = np.array(img)

    # Normalize to 0-1, HWC -> CHW, add batch dim
    arr = padded.astype(np.float32) / 255.0
    arr = arr.transpose(2, 0, 1)[np.newaxis, ...]

    return arr, (scale, pad_x, pad_y, w, h)


def _decode_proposals(output):
    """Split a raw YOLO output tensor into ``(boxes, confidences, class_ids)``.

    Boxes are ``x1, y1, x2, y2`` in padded 640x640 coordinates. Returns
    ``None`` (after logging) when the column count matches neither layout.
    """
    # Handle different output shapes
    if output.ndim == 3:
        output = output[0]  # remove batch dim -> (N, C) or (C, N)
        # Detect transposed (C, N) format: feature count C is small
        # (typically 7 or 8 for MegaDetector: 4 box + [1 obj] + 3
        # classes) while N is large (thousands of proposals). Transpose
        # when the first dim looks like a feature count (5-20 range) and
        # is smaller than the second dim (detection count).
        n_rows, n_cols = output.shape
        if n_rows < n_cols and 5 <= n_rows <= 20:
            output = output.T  # transpose (C, N) -> (N, C)

    num_cols = output.shape[1]
    num_classes = len(CLASS_NAMES)

    if num_cols == 4 + num_classes:
        # YOLOv8/v9 layout: [cx, cy, w, h, cls0, cls1, ...]
        cx, cy, bw, bh = output[:, 0], output[:, 1], output[:, 2], output[:, 3]
        boxes_raw = np.stack(
            [cx - bw / 2, cy - bh / 2, cx + bw / 2, cy + bh / 2], axis=1
        )
        class_scores = output[:, 4:]
        class_ids = class_scores.argmax(axis=1)
        confidences = class_scores[np.arange(len(class_scores)), class_ids]
    elif num_cols == 5 + num_classes:
        # Legacy YOLOv5/v7 layout with objectness:
        # [x1, y1, x2, y2, obj_conf, cls0, cls1, ...]
        boxes_raw = output[:, :4]
        obj_conf = output[:, 4]
        class_scores = output[:, 5:]
        class_ids = class_scores.argmax(axis=1)
        confidences = obj_conf * class_scores[np.arange(len(class_scores)), class_ids]
    else:
        log.warning(
            "Unexpected ONNX output shape: %s (expected %d or %d columns "
            "for %d classes)",
            output.shape, 4 + num_classes, 5 + num_classes, num_classes,
        )
        return None

    return boxes_raw, confidences, class_ids


def _to_normalized_detections(boxes_raw, confidences, class_ids, preprocess_info):
    """Map kept boxes back to normalized 0-1 image coordinates."""
    scale, pad_x, pad_y, orig_w, orig_h = preprocess_info

    # Convert from padded 640x640 coords back to normalized 0-1
    detections = []
    for i in range(len(boxes_raw)):
        x1, y1, x2, y2 = boxes_raw[i]
        # Remove padding and undo scale
        x1 = (x1 - pad_x) / scale
        y1 = (y1 - pad_y) / scale
        x2 = (x2 - pad_x) / scale
        y2 = (y2 - pad_y) / scale
        # Clip to image bounds and normalize to 0-1
        x1 = max(0, x1) / orig_w
        y1 = max(0, y1) / orig_h
        x2 = max(0, min(orig_w, x2)) / orig_w
        y2 = max(0, min(orig_h, y2)) / orig_h

        # Drop invalid boxes where width or height would be non-positive
        if x2 <= x1 or y2 <= y1:
            continue

        category = CLASS_NAMES.get(int(class_ids[i]), "animal")
        detections.append(
            {
                "box": {
                    "x": float(x1),
                    "y": float(y1),
                    "w": float(x2 - x1),
                    "h": float(y2 - y1),
                },
                "confidence": float(confidences[i]),
                "category": category,
            }
        )

    return detections


def _postprocess(outputs, preprocess_info, confidence_threshold):
    """Post-process ONNX model outputs to detection list.

    Supports two YOLO output layouts (after squeezing the batch dim and
    transposing to (N, C) where N = number of anchor proposals):

    - C == 4 + num_classes (YOLOv8/v9 — no objectness):
        [cx, cy, w, h, cls0, cls1, ...]
        For MegaDetector V6 (YOLOv9c, 3 classes) this is C == 7.
    - C == 5 + num_classes (legacy YOLOv5/v7 with objectness):
        [x1, y1, x2, y2, obj_conf, cls0, cls1, ...]
        With 3 classes that's C == 8.

    The two layouts are distinguished by an exact column count keyed off
    ``CLASS_NAMES``. Earlier code keyed on ``num_cols >= 7``, which sent
    the YOLOv9 7-column output down the with-objectness path and silently
    corrupted both the confidence (animal × max(person, vehicle) ≈ 0)
    and the category labels (off-by-one) on every MegaDetector V6
    detection.

    Args:
        outputs: list of numpy arrays from ONNX session.run()
        preprocess_info: tuple from _preprocess (scale, pad_x, pad_y,
            orig_w, orig_h)
        confidence_threshold: minimum confidence for a detection

    Returns:
        list of detection dicts with keys: box, confidence, category
    """
    from onnx_runtime import nms

    output = outputs[0]  # primary output tensor
    decoded = _decode_proposals(output)
    if decoded is None:
        return []
    boxes_raw, confidences, class_ids = decoded

    # Filter by confidence
    mask = confidences >= confidence_threshold
    boxes_raw = boxes_raw[mask]
    confidences = confidences[mask]
    class_ids = class_ids[mask]

    if len(boxes_raw) == 0:
        return []

    # NMS
    keep = nms(boxes_raw, confidences, iou_threshold=0.45)
    boxes_raw = boxes_raw[keep]
    confidences = confidences[keep]
    class_ids = class_ids[keep]

    return _to_normalized_detections(
        boxes_raw, confidences, class_ids, preprocess_info,
    )


def _tile_starts(length, crop_length):
    """Return overlapping start positions covering both edges and center."""
    last = max(0, length - crop_length)
    return sorted({0, last // 2, last})


def _tile_windows(width, height):
    """Yield center-first fallback crop windows as ``(x1, y1, x2, y2)``."""
    crop_w = max(1, min(width, round(width * TILED_CROP_FRACTION)))
    crop_h = max(1, min(height, round(height * TILED_CROP_FRACTION)))
    xs = _tile_starts(width, crop_w)
    ys = _tile_starts(height, crop_h)
    center_x = xs[len(xs) // 2]
    center_y = ys[len(ys) // 2]
    windows = [
        (center_x, 0),
        (center_x, center_y),
        (0, 0),
        (xs[-1], 0),
        (0, ys[-1]),
        (xs[-1], ys[-1]),
        (0, center_y),
        (xs[-1], center_y),
        (center_x, ys[-1]),
    ]
    seen = set()
    for x, y in windows:
        window = (x, y, x + crop_w, y + crop_h)
        if window not in seen:
            seen.add(window)
            yield window


def _map_tile_detection(detection, window, full_width, full_height):
    """Map one tile-relative box to the full image, rejecting seam boxes.

    A proposal clipped by an *internal* crop boundary is ambiguous and often
    comes from the artificial tile edge.  Overlap gives the same real subject
    another tile where it is interior, so discard the clipped copy.  Boxes on
    the actual outer image boundary remain valid.  A subject larger than
    every crop that holds it is never interior; ``_RetryEvidence`` keeps its
    confident clipped copies for ``clipped_subjects``.
    """
    if cut_sides(detection["box"], window, full_width, full_height, TILED_EDGE_MARGIN):
        return None
    return _map_box(detection, window, full_width, full_height)


def _map_box(detection, window, full_width, full_height):
    """Map one tile-relative box to normalized full-image coordinates."""
    left, top, right, bottom = window
    tile_w = right - left
    tile_h = bottom - top
    box = detection["box"]
    x1 = float(box["x"])
    y1 = float(box["y"])
    x2 = x1 + float(box["w"])
    y2 = y1 + float(box["h"])
    mapped_x1 = (left + x1 * tile_w) / full_width
    mapped_y1 = (top + y1 * tile_h) / full_height
    mapped_x2 = (left + x2 * tile_w) / full_width
    mapped_y2 = (top + y2 * tile_h) / full_height
    return {
        "box": {
            "x": float(mapped_x1),
            "y": float(mapped_y1),
            "w": float(mapped_x2 - mapped_x1),
            "h": float(mapped_y2 - mapped_y1),
        },
        "confidence": float(detection["confidence"]),
        "category": detection.get("category", "animal"),
    }


def _box_iou(first, second):
    """Return intersection-over-union for two normalized detection boxes."""
    first_box = first["box"]
    second_box = second["box"]
    first_right = first_box["x"] + first_box["w"]
    first_bottom = first_box["y"] + first_box["h"]
    second_right = second_box["x"] + second_box["w"]
    second_bottom = second_box["y"] + second_box["h"]
    intersection_w = max(
        0.0,
        min(first_right, second_right) - max(first_box["x"], second_box["x"]),
    )
    intersection_h = max(
        0.0,
        min(first_bottom, second_bottom) - max(first_box["y"], second_box["y"]),
    )
    intersection = intersection_w * intersection_h
    union = (
        first_box["w"] * first_box["h"]
        + second_box["w"] * second_box["h"]
        - intersection
    )
    return intersection / union if union > 0 else 0.0


def _merge_detections(full_frame, tiled):
    """Merge tiled detections without dropping full-frame subjects.

    Tiled NMS removes duplicate crop proposals.  A stronger tiled box may
    replace an overlapping full-frame box for the same subject, while novel
    tiled subjects are capped independently.  The cap must never truncate
    unrelated full-frame detections because those raw boxes are reused by
    workspaces with lower read-time confidence thresholds.
    """
    from onnx_runtime import nms

    tiled_after_nms = []
    categories = sorted({d.get("category", "animal") for d in tiled})
    for category in categories:
        candidates = [
            d for d in tiled
            if d.get("category", "animal") == category
        ]
        boxes = np.asarray([
            [
                d["box"]["x"],
                d["box"]["y"],
                d["box"]["x"] + d["box"]["w"],
                d["box"]["y"] + d["box"]["h"],
            ]
            for d in candidates
        ], dtype=np.float32)
        scores = np.asarray(
            [d["confidence"] for d in candidates], dtype=np.float32,
        )
        tiled_after_nms.extend(
            candidates[index]
            for index in nms(boxes, scores, iou_threshold=TILED_NMS_IOU)
        )
    tiled_after_nms.sort(
        key=lambda d: float(d["confidence"]), reverse=True,
    )

    merged = list(full_frame)
    additions_by_category = {}
    for candidate in tiled_after_nms:
        category = candidate.get("category", "animal")
        overlaps = [
            index
            for index, existing in enumerate(merged)
            if existing.get("category", "animal")
            == candidate.get("category", "animal")
            and _box_iou(existing, candidate) >= TILED_NMS_IOU
        ]
        if overlaps:
            closest = max(
                overlaps,
                key=lambda index: _box_iou(merged[index], candidate),
            )
            if candidate["confidence"] > merged[closest]["confidence"]:
                merged[closest] = candidate
            continue
        additions = additions_by_category.get(category, 0)
        if additions < TILED_MAX_ADDITIONS_PER_CATEGORY:
            merged.append(candidate)
            additions_by_category[category] = additions + 1

    merged.sort(key=lambda d: float(d["confidence"]), reverse=True)
    return merged


def _infer_array(session, input_name, image_array, confidence_threshold):
    """Run one preprocessed image array under the shared inference lease."""
    input_tensor, preprocess_info = _preprocess(image_array)
    from pipeline_locks import acquire_inference_resources

    with acquire_inference_resources(session):
        outputs = session.run(None, {input_name: input_tensor})
    return _postprocess(outputs, preprocess_info, confidence_threshold)


def preview_animals(image, min_confidence):
    """One local pass on an upright preview. Never downloads or caches detections.

    The publication path only needs the more expensive retry on a miss.
    """
    if not os.path.isfile(MEGADETECTOR_ONNX_PATH):
        return []
    session = _get_session()
    boxes = _infer_array(session, session.get_inputs()[0].name, np.asarray(image.convert("RGB")), min_confidence)
    return [box for box in boxes if box["category"] == "animal"]


class _RetryEvidence:
    """What the retry windows of one photo saw, for ``clipped_subjects``.

    ``seeds`` are confident proposals an internal crop edge cut; ``extents``
    are uncut proposals at any confidence, each tagged with its window so
    agreement between windows can be counted.
    """

    def __init__(self):
        self.seeds = []
        self.extents = []
        self._windows = 0
        self.bounds = {}

    def add_full_frame(self, detections):
        """Record the whole-frame pass, whose boxes no crop edge can cut."""
        self._windows += 1
        self.extents.extend(Extent(d, self._windows) for d in detections)

    def add_window(self, proposals, window, width, height, *, accept=None, seeds=True):
        """Sort one crop's proposals and return its uncut, accepted boxes."""
        self._windows += 1
        self.bounds[self._windows] = window
        interior = []
        for proposal in proposals:
            mapped = _map_box(proposal, window, width, height)
            if accept is not None and not accept(mapped["box"]):
                continue
            cut = cut_sides(proposal["box"], window, width, height, TILED_EDGE_MARGIN)
            if not cut:
                interior.append(mapped)
                self.extents.append(Extent(mapped, self._windows))
            elif seeds and proposal["confidence"] >= SEED_CONFIDENCE and usable_seed(cut):
                self.seeds.append(Seed(mapped, cut))
        return interior


def _tiled_fallback(session, input_name, image_array, evidence=None):
    """Run overlapping high-effective-resolution crops for a weak full pass."""
    evidence = evidence if evidence is not None else _RetryEvidence()
    height, width = image_array.shape[:2]
    tiled = []
    for window in _tile_windows(width, height):
        left, top, right, bottom = window
        crop = image_array[top:bottom, left:right]
        detections = _infer_array(
            session, input_name, crop, RAW_CONF_FLOOR,
        )
        tiled.extend(evidence.add_window(detections, window, width, height))
    return tiled


def _focus_crop(session, input_name, image, point, fraction, evidence=None, *, lift_shadows=False):
    """Map proposals near the AF area back to the full image."""
    evidence = evidence if evidence is not None else _RetryEvidence()
    height, width = image.shape[:2]
    side = max(1, round(min(height, width) * fraction))
    left = min(width - side, max(0, round(point.x * width - side / 2)))
    top = min(height - side, max(0, round(point.y * height - side / 2)))
    window = (left, top, left + side, top + side)
    crop = image[top:top + side, left:left + side]
    if lift_shadows:
        crop = _SHADOW_LIFT[crop]
    proposals = _infer_array(session, input_name, crop, RAW_CONF_FLOOR)
    return evidence.add_window(proposals, window, width, height, accept=point.match)


def _clipped_subjects(session, input_name, image, evidence):
    """Whole-animal boxes for subjects every retry crop cut (``clipped_subjects``).

    Each distinct seed gets one more window, grown past its cut sides, whose
    uncut proposals join the extents; that view often holds the only box the
    detector draws around the whole animal.
    """
    height, width = image.shape[:2]
    for seed in seeds_to_refine(evidence.seeds):
        window = refine_window(seed, width, height)
        if window == (0, 0, width, height):
            continue
        left, top, right, bottom = window
        proposals = _infer_array(
            session, input_name, image[top:bottom, left:right], RAW_CONF_FLOOR,
        )
        evidence.add_window(proposals, window, width, height, seeds=False)
    return whole_subjects(evidence.seeds, evidence.extents)


def _broad_box(detection):
    box = detection["box"]
    return box["w"] * box["h"] >= BROAD_FRAME_AREA


def _focused_box(detection, focus):
    """A region barely catching the focus point can surround a smaller animal."""
    box = detection["box"]
    radius = 0.5 - FOCUS_EDGE_MARGIN
    return (not _broad_box(detection)
            and abs(focus.x - box["x"] - box["w"] / 2) <= radius * box["w"]
            and abs(focus.y - box["y"] - box["h"] / 2) <= radius * box["h"])


def _retry_detections(session, input_name, tiled_array, *, tiles, focus, fine=False, scene_retry=False):
    """Recheck one rendition and keep the independent views behind merged boxes."""
    detections = _infer_array(
        session, input_name, tiled_array, RAW_CONF_FLOOR,
    )
    evidence = _RetryEvidence()
    evidence.add_full_frame(detections)
    tiled = _tiled_fallback(session, input_name, tiled_array, evidence) if tiles else []
    # In an extra search inside a confident scene proposal, a weak patch
    # of reeds can outrank the entire frame just by being smaller. Require
    # an AF overlap or a strong view for these new animal proposals.
    # Keep all original boxes and the usual weak-frame grid at the raw floor.
    if scene_retry and focus is not None:
        tiled = [d for d in tiled if d["category"] != "animal"
                 or d["confidence"] >= TILED_FALLBACK_TRIGGER_CONFIDENCE
                 or focus.match(d["box"]) >= FocusMatch.AREA]
    if focus is not None:
        for fraction in FOCUS_CROP_FRACTIONS:
            tiled.extend(_focus_crop(session, input_name, tiled_array, focus, fraction, evidence))
        if not any(d["category"] == "animal" and d["confidence"] >= TILED_FALLBACK_TRIGGER_CONFIDENCE
                   and not _broad_box(d) and focus.match(d["box"]) >= FocusMatch.AREA for d in detections + tiled):
            tiled.extend(_focus_crop(session, input_name, tiled_array, focus, FOCUS_SHADOW_CROP_FRACTION,
                                     evidence, lift_shadows=True))
    tiled.extend(_clipped_subjects(session, input_name, tiled_array, evidence))
    if fine and not any(d["category"] == "animal" and not _broad_box(d)
                        and d["confidence"] >= TILED_FALLBACK_TRIGGER_CONFIDENCE for d in detections + tiled):
        tiled.extend(_corroborated_tiles(session, input_name, tiled_array))
    if tiled:
        detections = _merge_detections(detections, tiled)
    return detections, evidence


def _animal_tile(session, name, image, threshold, x, y, size):
    h, w = image.shape[:2]
    window = x, y, x + size, y + size
    for proposal in _infer_array(session, name, image[y:y+size, x:x+size], threshold):
        if proposal["category"] == "animal":
            mapped = _map_tile_detection(proposal, window, w, h)
            if mapped:
                yield mapped


def _fine_views(session, name, image, threshold, checkpoint):
    """At most 5 x 5 input-sized squares on the 2560px rendition."""
    h, w = image.shape[:2]
    if min(w, h) < INPUT_SIZE or max(w, h) <= 2 * INPUT_SIZE:
        return

    def starts(length):
        # At least 20% overlap for subjects straddling a seam.
        last = length - INPUT_SIZE
        steps = int(np.ceil(last / (.8 * INPUT_SIZE)))
        return np.linspace(0, last, steps + 1, dtype=int).tolist()

    for x in starts(w):
        for y in starts(h):
            checkpoint()
            yield list(_animal_tile(session, name, image, threshold, x, y, INPUT_SIZE))


def _corroborated_tiles(session, name, image):
    """Only add small animals seen confidently in two distinct, uncut views.

    A single square can turn a cone or branch into a confident detection.
    Keep the stronger observation of a pair and let normal tiled NMS merge it.
    """
    threshold = TILED_FALLBACK_TRIGGER_CONFIDENCE
    previous = []
    confirmed = False
    for view in _fine_views(session, name, image, threshold, lambda: None):
        for proposal in view:
            matches = [d for d in previous if _box_iou(proposal, d) >= SUPPORT_IOU]
            if matches:
                confirmed = True
                yield max([proposal, *matches], key=lambda d: d["confidence"])
        previous.extend(view)
    # A bird outside the overlap lies in only one tile. Give the best
    # single hit one independent, centered check before giving up.
    if previous and not confirmed:
        best = max(previous, key=lambda d: d["confidence"])
        if _confirmed_detail(session, name, image, threshold, best):
            yield best


def _confirmed_detail(session, name, image, threshold, best):
    h, w = image.shape[:2]
    box = best["box"]
    side = INPUT_SIZE // 2
    x = min(w - side, max(0, round((box["x"] + box["w"] / 2) * w - side / 2)))
    y = min(h - side, max(0, round((box["y"] + box["h"] / 2) * h - side / 2)))
    tight = _animal_tile(session, name, image, threshold, x, y, side)
    return any(_box_iou(best, other) >= SUPPORT_IOU for other in tight)


def _distant_preview_animal(session, name, image, minimum, checkpoint):
    """Confirm the strongest distant proposal with a tighter, centered view."""
    threshold = max(minimum, TILED_FALLBACK_TRIGGER_CONFIDENCE)
    views = _fine_views(session, name, image, threshold, checkpoint)
    proposals = (d for view in views for d in view)
    best = max(proposals, key=lambda d: d["confidence"], default=None)
    if best:
        checkpoint()
        if _confirmed_detail(session, name, image, threshold, best):
            return [{**best, "views": 2, "distant": True}]
    return []


def reliable_preview_animal(detection):
    """A strong view or matching animal regions from two distinct views."""
    return detection["confidence"] >= TILED_FALLBACK_TRIGGER_CONFIDENCE or detection["views"] >= 2


def retry_preview_animals(image, min_confidence, *, focus=None, checkpoint=lambda: None):
    """Retry an inconclusive publication preview without writing detector results.

    Count distinct views that agree on each animal before deduplication. A
    proposal cut by a tile edge cannot corroborate the whole animal.
    """
    from retained_regions import clears_floor

    if not os.path.isfile(MEGADETECTOR_ONNX_PATH) or is_blank_frame(image):
        return []
    session = _get_session()
    name = session.get_inputs()[0].name
    pixels = np.asarray(image.convert("RGB"))
    detections, evidence = _retry_detections(session, name, pixels, tiles=True, focus=focus)

    def eligible(d):
        return d["category"] == "animal" and clears_floor(d, min_confidence)

    views = [e for e in evidence.extents if eligible(e.detection)]
    animals = []
    for detection in filter(eligible, detections):
        # A focus crop can coincide with a tile. Repeating the exact same
        # view adds no evidence. None represents the uncropped frame.
        support = {evidence.bounds.get(e.window) for e in views if _box_iou(detection, e.detection) >= SUPPORT_IOU}
        animals.append({**detection, "views": len(support)})
    # A lone weak hit on a branch must not hide a distant bird.
    if not any(map(reliable_preview_animal, animals)):
        distant = _distant_preview_animal(session, name, pixels, min_confidence, checkpoint)
        animals.extend(distant)
    return sorted(animals, key=lambda d: -d["confidence"])


def _load_frame(image_path, max_size):
    """The frame detection reads, or None when it cannot be loaded.

    ``image_loader`` decodes RAW formats (NEF, CR2, ARW, etc.) as well.
    """
    from image_loader import RAW_DECODE_ALIGNED, load_image

    return load_image(str(image_path), max_size=max_size, raw_decode=RAW_DECODE_ALIGNED)


def frame_is_blank(image_path):
    """Whether the frame ``detect_animals`` would read is a blank frame.

    For a detector run that carries no check: the same decode and the same
    test, without the model. ``None`` when the image cannot be
    loaded, which leaves the photo unchecked.
    """
    try:
        img = _load_frame(image_path, FAST_PATH_MAX_SIZE)
    except (OSError, ValueError):
        log.warning("Could not load image for the blank-frame check: %s", image_path, exc_info=True)
        return None
    if img is None:
        return None
    return is_blank_frame(img)


def detect_animals(image_path, *, focus=None):
    """Detect animals in an image using MegaDetector.

    Returns every detection above ``RAW_CONF_FLOOR``. The user-visible
    confidence threshold is applied as a read-time filter from the
    effective library config — don't filter at write time or we can't
    globally cache detector output across workspaces with different
    thresholds.

    Args:
        image_path: path to the image file
        focus: optional display-oriented AF area from the camera metadata

    Returns:
        list of detections, each with:
            box: {x, y, w, h} normalized 0-1 in the aligned camera-rendered frame
            confidence: float 0-1
            category: str ('animal', 'person', 'vehicle')

        ``[]`` means "ran successfully, no boxes above the raw floor"
        (a real empty scene). ``None`` means "the run itself failed"
        (image decode error, ONNX error, etc.) — callers should NOT
        cache a zero-box result for this case. A ``BlankFrameDetections``
        (an empty list) means the frame has no picture in it and the model
        was not run (``blank_frame``).
    """
    session = _get_session()

    try:
        img = _load_frame(image_path, FAST_PATH_MAX_SIZE)
        if img is None:
            log.warning("Could not load image for detection: %s", image_path)
            return None
        if is_blank_frame(img):
            log.info("Blank frame, detection not run: %s", image_path)
            return BlankFrameDetections()
        frame_id = img.info.get("vireo_subject_frame_id")
        img_array = np.array(img.convert("RGB"))

        input_name = session.get_inputs()[0].name
        detections = _infer_array(
            session, input_name, img_array, RAW_CONF_FLOOR,
        )
        animals = [d for d in detections if d.get("category", "animal") == "animal"]
        best = max(animals, key=lambda d: d["confidence"], default=None)
        weak_frame = best is None or best["confidence"] < TILED_FALLBACK_TRIGGER_CONFIDENCE
        scene_retry = not weak_frame and _broad_box(best)
        search_tiles = weak_frame or scene_retry
        threshold = max(TILED_FALLBACK_TRIGGER_CONFIDENCE, best["confidence"] if best else 0)
        # Any read-time confidence floor that retains a bystander should have
        # a chance to retain the focused animal too.
        focus_retry = focus is not None and not any(
            d["confidence"] >= threshold and _focused_box(d, focus) for d in animals
        )
        if search_tiles or focus_retry:
            # Reload only weak photos at a larger source size. Cropping the
            # already-downsampled 1280px fast-path image merely enlarges the
            # same pixels and does not recover fine bird detail.
            tiled_img = _load_frame(image_path, TILED_SOURCE_MAX_SIZE)
            if tiled_img is not None:
                frame_id = tiled_img.info.get("vireo_subject_frame_id")
            tiled_array = (
                np.array(tiled_img.convert("RGB"))
                if tiled_img is not None else img_array
            )
            # RAW loaders may use an embedded preview for the 1280px pass but
            # demosaic the sensor for the larger request. Those renditions can
            # have different crops or aspect ratios, so their normalized boxes
            # are not safely mergeable. Re-run the full frame from the exact
            # array used for tiling and discard the preview-rendition boxes.
            detections, _ = _retry_detections(
                session, input_name, tiled_array, tiles=search_tiles, focus=focus if focus_retry else None,
                fine=search_tiles, scene_retry=scene_retry,
            )
        for detection in detections:
            detection["frame_id"] = frame_id
        return detections
    except ResourceWaitCancelled:
        raise
    except Exception:  # broad: per-image boundary; decoding and ONNX inference raise undocumented errors
        log.warning("Detection failed for %s", image_path, exc_info=True)
        return None


def detect_near_neighbors(image_path, predicted):
    """Return at most one fresh detection, or None for an unreadable frame."""
    from focus_point import FocusArea
    from neighbor_search import agrees

    try:
        img = _load_frame(image_path, TILED_SOURCE_MAX_SIZE)
        if img is None:
            return None
        with img:
            if is_blank_frame(img):
                return []
            frame_id = img.info.get("vireo_subject_frame_id")
            image = np.array(img.convert("RGB"))
        height, width = image.shape[:2]
        span = max(predicted.width * width, predicted.height * height)
        session = _get_session()
        for scale, shadows in ((3, False), (2.4, True)):
            fraction = min(.85, max(.18, scale * span / min(width, height)))
            proposals = _focus_crop(session, session.get_inputs()[0].name, image, predicted, fraction,
                                    lift_shadows=shadows)
            matches = []
            for detection in proposals:
                if detection["category"] != "animal" or detection["confidence"] < TILED_FALLBACK_TRIGGER_CONFIDENCE:
                    continue
                b = detection["box"]
                actual = FocusArea(b["x"] + b["w"] / 2, b["y"] + b["h"] / 2, b["w"], b["h"])
                if agrees(predicted, actual):
                    matches.append({**detection, "frame_id": frame_id})
            if matches:
                return matches if len(matches) == 1 else []
        return []
    except ResourceWaitCancelled:
        raise
    except (OSError, ValueError, RuntimeError):
        log.warning("Could not search a neighboring frame: %s", image_path, exc_info=True)
        return None


def get_primary_detection(detections):
    """Get the highest-confidence animal detection from a list.

    Returns:
        detection dict or None
    """
    animals = [d for d in detections if d["category"] == "animal"]
    if not animals:
        return None
    return max(animals, key=lambda d: d["confidence"])
