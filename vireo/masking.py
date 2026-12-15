"""SAM2-based subject masking pipeline for wildlife photos.

Given a MegaDetector bounding box, refines it to a pixel-level mask using SAM2
ONNX models, then provides utilities for subject cropping and background blurring.

Masks are saved as single-channel PNGs in ~/.vireo/masks/{photo_id}.png.
"""

import hashlib
import json
import logging
import os
import threading

import numpy as np
import onnx_runtime
from app_paths import default_path
from detection_id import AutomaticFrameError, PromptFrameError, UnverifiedReviewerBox, require_original_box
from PIL import Image, ImageFilter
from resource_ledger import ResourceWaitCancelled
from services.hf_cache_lock import cache_access

log = logging.getLogger(__name__)

# SAM2 variant names (used for model directory lookup)
SAM2_VARIANTS = {
    "sam2-tiny": "sam2-tiny",
    "sam2-small": "sam2-small",
    "sam2-base-plus": "sam2-base-plus",
    "sam2-large": "sam2-large",
}

# Rough size estimate surfaced in the download progress message, per variant.
_SAM2_SIZE_HINT = {
    "sam2-tiny": "~40 MB",
    "sam2-small": "~150 MB",
    "sam2-base-plus": "~320 MB",
    "sam2-large": "~900 MB",
}

# SAM2 image encoder native input size
SAM2_INPUT_SIZE = 1024

# ImageNet normalization (used by SAM2 image encoder)
_IMAGENET_MEAN = [0.485, 0.456, 0.406]
_IMAGENET_STD = [0.229, 0.224, 0.225]

_encoder_session = None
_decoder_session = None
_sam2_variant_loaded = None

_sam2_download_lock = threading.Lock()
_sam2_session_lock = threading.Lock()


def _sam2_model_dir(variant):
    return os.path.join(
        default_path("models"), variant
    )


def sam_generation(variant):
    """Identify the pair of local weight files that back SAM sessions."""
    files = []
    for name in ("image_encoder.onnx", "mask_decoder.onnx"):
        path = os.path.join(_sam2_model_dir(variant), name)
        try:
            st = os.stat(path)
        except FileNotFoundError:
            return None
        files.append((path, st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns))
    return hashlib.sha256(json.dumps(files).encode()).hexdigest()


def sam2_status(variant):
    """Report whether SAM2 weights for ``variant`` are already on disk.

    Returns a dict with ``variant``, ``ready`` (bool), and ``size_hint`` (str).
    Unknown variants come back as not-ready with an empty size hint so callers
    can render a generic "not downloaded" state without raising.
    """
    model_dir = _sam2_model_dir(variant)
    encoder_path = os.path.join(model_dir, "image_encoder.onnx")
    decoder_path = os.path.join(model_dir, "mask_decoder.onnx")
    return {
        "variant": variant,
        "ready": os.path.isfile(encoder_path) and os.path.isfile(decoder_path),
        "size_hint": _SAM2_SIZE_HINT.get(variant, ""),
    }


def ensure_sam2_weights(variant="sam2-small", progress_callback=None):
    """Ensure SAM2 ONNX encoder + decoder weights for ``variant`` are on disk.

    Returns the variant's model directory when both files are already present.
    Otherwise downloads whichever file is missing from Hugging Face and copies
    them into ``~/.vireo/models/{variant}/``. Raises RuntimeError on failure
    so callers can abort rather than silently run without masks.

    The shared cache guard wraps the download helper, not this fast path,
    so a pipeline whose weights are already on disk does not wait for an
    unrelated multi-gigabyte transfer to release ``DOWNLOAD_LOCK``.

    Args:
        variant: one of sam2-tiny, sam2-small, sam2-base-plus, sam2-large
        progress_callback: optional callable(phase: str, current: int,
            total: int) invoked once before the download starts and once per
            downloaded file.
    """
    if variant not in SAM2_VARIANTS:
        raise ValueError(
            f"Unknown SAM2 variant: {variant}. "
            f"Choose from: {list(SAM2_VARIANTS.keys())}"
        )

    model_dir = _sam2_model_dir(variant)
    encoder_path = os.path.join(model_dir, "image_encoder.onnx")
    decoder_path = os.path.join(model_dir, "mask_decoder.onnx")

    if os.path.isfile(encoder_path) and os.path.isfile(decoder_path):
        return model_dir
    return _hf_download_sam2_weights(variant, progress_callback)


@cache_access
def _hf_download_sam2_weights(variant, progress_callback=None):
    """Fetch and install SAM2 weights for ``variant`` under the shared guard."""
    model_dir = _sam2_model_dir(variant)
    encoder_path = os.path.join(model_dir, "image_encoder.onnx")
    decoder_path = os.path.join(model_dir, "mask_decoder.onnx")
    # Re-check after taking the shared guard so another process that just
    # finished the download hands us its result instead of starting over.
    if os.path.isfile(encoder_path) and os.path.isfile(decoder_path):
        return model_dir

    # Serialize concurrent first-run downloads so two parallel jobs don't
    # both start a ~hundreds-of-MB download, and so a second caller never
    # observes a half-copied file at the final path and tries to load it
    # as ONNX.
    with _sam2_download_lock:
        if os.path.isfile(encoder_path) and os.path.isfile(decoder_path):
            return model_dir

        os.makedirs(model_dir, exist_ok=True)

        size_hint = _SAM2_SIZE_HINT.get(variant, "")
        files = [("image_encoder.onnx", encoder_path),
                 ("mask_decoder.onnx", decoder_path)]
        missing = [(name, path) for name, path in files if not os.path.isfile(path)]
        total_files = len(missing)

        if progress_callback:
            progress_callback(
                f"Downloading {variant} ({size_hint}, first run only)...",
                0, total_files,
            )
        log.info(
            "SAM2 weights missing for %s — downloading %d file(s) from Hugging Face",
            variant, total_files,
        )

        try:
            from hub_download import fetch_hub_file
            from models import ONNX_REPO

            for idx, (filename, final_path) in enumerate(missing):
                # Published by rename, so other threads only ever observe
                # the missing state or a fully written weights file.
                fetch_hub_file(ONNX_REPO, filename, final_path, subfolder=variant)

                if progress_callback:
                    progress_callback(
                        f"Downloaded {filename} ({idx + 1}/{total_files})",
                        idx + 1, total_files,
                    )
        except Exception as e:
            raise RuntimeError(
                f"Failed to download SAM2 weights ({variant}): {e}. "
                "Check your network connection and retry, or download "
                "manually from the pipeline models page."
            ) from e

        if not (os.path.isfile(encoder_path) and os.path.isfile(decoder_path)):
            raise RuntimeError(
                f"SAM2 download completed but weights are missing at "
                f"{model_dir}."
            )

        log.info("SAM2 weights downloaded (%s)", variant)
        return model_dir


def _get_sam2_sessions(variant="sam2-small"):
    """Load SAM2 ONNX sessions (cached singleton with variant tracking).

    Args:
        variant: one of sam2-tiny, sam2-small, sam2-base-plus, sam2-large

    Returns:
        (image_encoder_session, mask_decoder_session, weight_generation) tuple
    """
    global _encoder_session, _decoder_session, _sam2_variant_loaded

    # Serialize variant swaps and first-load races. Two concurrent jobs (e.g.
    # one classify, one mask) calling this with different variants would
    # otherwise race on the global session assignment, leaving the trio in an
    # inconsistent state where _sam2_variant_loaded says one thing but the
    # sessions belong to another variant.
    with onnx_runtime.acquire_session_cache_lock(
        _sam2_session_lock,
        label="SAM2 session cache",
    ):
        generation = sam_generation(variant)
        if (
            _encoder_session is not None
            and _decoder_session is not None
            and _sam2_variant_loaded == (variant, generation)
        ):
            return _encoder_session, _decoder_session, generation

        if variant not in SAM2_VARIANTS:
            raise ValueError(
                f"Unknown SAM2 variant: {variant}. "
                f"Choose from: {list(SAM2_VARIANTS.keys())}"
            )

        model_dir = _sam2_model_dir(variant)
        encoder_path = os.path.join(model_dir, "image_encoder.onnx")
        decoder_path = os.path.join(model_dir, "mask_decoder.onnx")

        if not os.path.isfile(encoder_path):
            raise FileNotFoundError(
                f"SAM2 image encoder not found at {encoder_path}. "
                f"Download it first via the models page."
            )
        if not os.path.isfile(decoder_path):
            raise FileNotFoundError(
                f"SAM2 mask decoder not found at {decoder_path}. "
                f"Download it first via the models page."
            )

        log.info("Loading SAM2 ONNX (%s)...", variant)
        # Pure cancel probe: ``create_session``'s ledger.acquire runs
        # while ``_sam2_session_lock`` is still held; the pause-aware
        # probe would park ``wait_if_paused`` under the cache lock and
        # block every unpaused peer waiting on SAM2 until Resume.
        from resource_ledger import resolve_resource_pure_cancel_check
        pure_probe = resolve_resource_pure_cancel_check()
        # Drop CoreML on purpose. SAM2's Hiera encoder is a transformer, and
        # CoreML claims only ~340 of its ~1570 nodes, splitting the graph into
        # ~110 partitions; the resulting round trips cost more than the
        # accelerated ops save. Image-encoder medians on an M3 Max at 1024px,
        # CPU vs CoreML: small 0.94s vs 1.85s, base-plus 1.61s vs 3.29s, large
        # 3.44s vs 16.75s. It gets worse as the encoder grows, so do not
        # re-enable CoreML here for the bigger variants. First load is also
        # 4-5x slower on CoreML. MegaDetector is the counterexample and
        # deliberately keeps the default provider order: it is a CNN, CoreML
        # takes the whole graph, and it runs ~11x faster there (0.016s vs
        # 0.176s).
        #
        # CUDA is kept when the installed onnxruntime exposes it (Linux with
        # ``onnxruntime-gpu``). The measurements above only compare CPU to
        # CoreML on an M3 Max; CUDA runs SAM2's Hiera encoder well and pinning
        # to CPU would silently regress GPU users.
        providers_no_coreml = [
            p for p in onnx_runtime.get_providers()
            if p != "CoreMLExecutionProvider"
        ]
        enc_sess = onnx_runtime.create_session(
            encoder_path, providers=providers_no_coreml, cancel_check=pure_probe,
        )
        dec_sess = onnx_runtime.create_session(
            decoder_path, providers=providers_no_coreml, cancel_check=pure_probe,
        )

        if generation is None or sam_generation(variant) != generation:
            raise RuntimeError("SAM2 weights changed while loading sessions. Retry segmentation.")
        _encoder_session = enc_sess
        _decoder_session = dec_sess
        _sam2_variant_loaded = (variant, generation)
        log.info("SAM2 ONNX loaded (%s)", variant)
        return enc_sess, dec_sess, generation


def _sam2_box_prompt(bx, by, bw, bh, orig_w, orig_h):
    """Encode a pixel-space box as SAM2 box-prompt arrays."""
    # Step 2: Encode box prompt as numpy arrays
    # The image encoder resizes to SAM2_INPUT_SIZE x SAM2_INPUT_SIZE,
    # so the decoder expects prompt coordinates in that same space.
    # Scale the original-pixel box into encoder input coordinates.
    scale_x = SAM2_INPUT_SIZE / orig_w
    scale_y = SAM2_INPUT_SIZE / orig_h
    enc_x1 = bx * scale_x
    enc_y1 = by * scale_y
    enc_x2 = (bx + bw) * scale_x
    enc_y2 = (by + bh) * scale_y

    # For box prompts: point_coords has shape (1, 2, 2) with top-left
    # and bottom-right corners; point_labels has shape (1, 2) with
    # values [2, 3] (SAM2 box prompt markers)
    point_coords = np.array(
        [[[enc_x1, enc_y1], [enc_x2, enc_y2]]], dtype=np.float32
    )  # (1, 2, 2)
    point_labels = np.array([[2, 3]], dtype=np.float32)  # (1, 2)
    return point_coords, point_labels


def _sam2_decoder_inputs(
    decoder_session, enc_outputs, point_coords, point_labels, orig_h, orig_w,
):
    """Build the mask decoder feed from encoder outputs and the box prompt."""
    image_embeddings = enc_outputs[0]  # (1, C, H', W')
    # Encoder also outputs high-res FPN features for the mask decoder
    high_res_feat_0 = enc_outputs[1] if len(enc_outputs) > 1 else None
    high_res_feat_1 = enc_outputs[2] if len(enc_outputs) > 2 else None

    # No previous mask input
    mask_input = np.zeros((1, 1, 256, 256), dtype=np.float32)
    has_mask_input = np.array([0], dtype=np.float32)
    orig_im_size = np.array([orig_h, orig_w], dtype=np.int64)

    # Build decoder input dict from session input names
    decoder_inputs = {}
    dec_input_names = [inp.name for inp in decoder_session.get_inputs()]

    # Map expected input names to our arrays
    input_map = {
        "image_embeddings": image_embeddings,
        "high_res_feat_0": high_res_feat_0,
        "high_res_feat_1": high_res_feat_1,
        "point_coords": point_coords,
        "point_labels": point_labels,
        "mask_input": mask_input,
        "has_mask_input": has_mask_input,
        "orig_im_size": orig_im_size,
    }
    for name in dec_input_names:
        if name in input_map:
            decoder_inputs[name] = input_map[name]
    return decoder_inputs


def _best_sam2_mask(masks, scores, orig_h, orig_w):
    """Pick the highest-scoring decoder mask at the original image size."""
    # Step 4: Pick highest-scoring mask
    best_idx = int(np.argmax(scores.flatten()))

    # Extract the best mask and resize to original dimensions if needed
    best_mask = masks[0, best_idx]  # (H_out, W_out)

    if best_mask.shape != (orig_h, orig_w):
        # Resize mask to original image dimensions
        mask_img = Image.fromarray(
            (best_mask > 0).astype(np.uint8) * 255, mode="L"
        )
        mask_img = mask_img.resize(
            (orig_w, orig_h), Image.BILINEAR
        )
        best_mask = np.array(mask_img) > 127

    return best_mask.astype(bool)


def generate_mask(image, detection_box, variant="sam2-small"):
    """Generate a pixel-level mask from a MegaDetector bounding box using SAM2.

    Args:
        image: PIL Image (working resolution proxy)
        detection_box: dict with {x, y, w, h} in normalized 0-1 coordinates
        variant: SAM2 model variant

    Returns:
        numpy boolean array (H, W) — True where subject is, or None on failure
    """
    encoder_session, decoder_session, generation = _get_sam2_sessions(variant)
    image.info["vireo_sam_generation"] = generation
    img_array = np.array(image.convert("RGB"))
    orig_h, orig_w = img_array.shape[:2]

    # Convert normalized box to pixel coordinates [x1, y1, x2, y2]
    bx = detection_box["x"] * orig_w
    by = detection_box["y"] * orig_h
    bw = detection_box["w"] * orig_w
    bh = detection_box["h"] * orig_h

    try:
        # Step 1: Preprocess image and run encoder
        input_tensor = onnx_runtime.preprocess_image(
            image,
            size=(SAM2_INPUT_SIZE, SAM2_INPUT_SIZE),
            mean=_IMAGENET_MEAN,
            std=_IMAGENET_STD,
        )

        # Provider-aware inference coordination is scoped tightly to the
        # encoder forward pass. Preprocessing above and decoder setup below
        # run without holding CPU or accelerator inference resources.
        from pipeline_locks import acquire_inference_resources
        enc_input_name = encoder_session.get_inputs()[0].name
        with acquire_inference_resources(encoder_session):
            enc_outputs = encoder_session.run(None, {enc_input_name: input_tensor})
        point_coords, point_labels = _sam2_box_prompt(
            bx, by, bw, bh, orig_w, orig_h,
        )

        # Step 3: Run mask decoder
        decoder_inputs = _sam2_decoder_inputs(
            decoder_session, enc_outputs, point_coords, point_labels,
            orig_h, orig_w,
        )
        with acquire_inference_resources(decoder_session):
            dec_outputs = decoder_session.run(None, decoder_inputs)
        # Outputs: masks (1, N, H, W) and scores (1, N)
        masks = dec_outputs[0]  # (1, N, H, W)
        scores = dec_outputs[1]  # (1, N)

        return _best_sam2_mask(masks, scores, orig_h, orig_w)
    except ResourceWaitCancelled:
        # Cooperative cancellation while waiting for the CPU inference
        # lease is not a mask failure — swallowing it would let the
        # extract-masks loop keep loading and preprocessing every
        # remaining image before the next cancellation checkpoint,
        # substantially delaying JobRunner.shutdown().
        raise
    except Exception:  # broad: SAM2 inference raises undocumented errors; the caller falls back to no mask
        log.warning("SAM2 mask generation failed", exc_info=True)
        return None


def save_mask(mask, masks_dir, photo_id, variant, *, frame_id=None):
    """Save a boolean mask as a single-channel PNG.

    Filename: ``{photo_id}.{variant}.png`` so multiple SAM variants per
    photo coexist on disk (sam2-small, sam2-large, etc).

    Args:
        mask: numpy boolean array (H, W)
        masks_dir: directory for mask files (e.g. ~/.vireo/masks/)
        photo_id: photo ID for the filename
        variant: SAM variant name (e.g. ``"sam2-small"``)

    Returns:
        path to the saved mask file
    """
    os.makedirs(masks_dir, exist_ok=True)
    path = os.path.join(masks_dir, f"{photo_id}.{variant}.png")
    write_mask_png(mask, path, frame_id=frame_id)
    return path


def write_mask_png(mask, destination, *, frame_id=None):
    """Encode the segmented frame provenance with the mask pixels."""
    from PIL.PngImagePlugin import PngInfo

    metadata = PngInfo()
    if frame_id is not None:
        metadata.add_text("vireo_subject_frame_id", frame_id)
    metadata.add_text("vireo_mask_frame", "camera_rendered")
    metadata.add_text("vireo_prompt_frame", "camera_rendered")
    Image.fromarray(mask.astype(np.uint8) * 255).save(destination, format="PNG", pnginfo=metadata)


def require_aligned_detector_prompt(image, detector_runtime, *, detector_model=None):
    """Refuse unproven old boxes when RAW preview and sensor frames differ.

    The current detector runtime uses the same camera-rendered frame as SAM.
    A box saved without a frame identity is accepted only where every decode
    of the original gives one frame (``decoded_frame``). Elsewhere it can
    describe either the preview or the tiled sensor pass, with no crop
    transform; preserve it and require an explicit detector rerun instead of
    guessing a mapping.
    """
    require_original_box(detector_runtime)
    from computation_cache import megadetector_runtime_fingerprint
    from decoded_frame import DecodedFrame
    from detection_id import ALIGNED_REVIEWER_RUNTIME, prompt_frame_id
    from frame_identity import frame_matches

    frame_id = prompt_frame_id(detector_runtime)
    if frame_id is not None:
        if frame_matches(frame_id, getattr(image, "info", {})):
            return
        message = "Original reviewer/detector frame changed or is unavailable; re-detect or confirm the reviewer box on the original."
        if detector_model == "megadetector-v6" and getattr(image, "info", {}).get("vireo_subject_frame_id"):
            raise AutomaticFrameError(message, image)
        raise PromptFrameError(message)
    if detector_model == "full-image":
        return  # Whole-frame regions are invariant to the normalized coordinate frame.
    if detector_model == "megadetector-v6":
        if DecodedFrame.of(image).every_decode_agrees:
            return
        raise AutomaticFrameError("Detector coordinates lack original-frame proof; enable Re-classify to rerun detection on the original", image)
    if detector_runtime in ("reviewer-v1", ALIGNED_REVIEWER_RUNTIME):
        raise UnverifiedReviewerBox("Open Subjects → Edit box to confirm or redraw the reviewer box on the original.")
    if not getattr(image, "info", {}).get("vireo_rejected_preview_edge"):
        return
    current = megadetector_runtime_fingerprint()
    if current is None or detector_runtime != current:
        raise AutomaticFrameError("Detector coordinates use an unverified RAW frame; enable Re-classify to rerun detection before subject analysis", image)


def require_original_reviewer_frame(image_path, runtime, *, detector_model=None, verify_mask_frame=False):
    """Validate the prompt and return the decoded frame for cached-mask checks."""
    from decoded_frame import DecodedFrame
    from detection_id import prompt_frame_id
    from image_loader import RAW_EXTENSIONS

    needs_proof = (
        (verify_mask_frame and os.path.splitext(image_path)[1].lower() in RAW_EXTENSIONS)
        or prompt_frame_id(runtime) is not None or detector_model == "megadetector-v6"
        or (isinstance(runtime, str) and runtime.startswith("reviewer"))
    )
    if not needs_proof:
        return
    from image_loader import RAW_DECODE_ALIGNED, load_image

    image = load_image(image_path, max_size=1024, raw_decode=RAW_DECODE_ALIGNED)
    if image is None:
        raise PromptFrameError("Original prompt frame unavailable; reconnect the original before analysis")
    with image:
        require_aligned_detector_prompt(image, runtime, detector_model=detector_model)
        return DecodedFrame.of(image)


def cached_mask_frame_matches(path, frame):
    """A validated prompt may still have an older mask at the same box."""
    if frame is None or frame.frame_id is None:
        return True
    try:
        with Image.open(path) as mask:
            return frame.holds_mask(mask.info.get("vireo_subject_frame_id"), mask.size)
    except (OSError, ValueError, Image.DecompressionBombError):
        return False


def load_mask(masks_dir, photo_id, variant):
    """Load a mask from disk.

    Args:
        masks_dir: directory containing mask files
        photo_id: photo ID
        variant: SAM variant name (e.g. ``"sam2-small"``)

    Returns:
        numpy boolean array (H, W), or None if not found
    """
    path = os.path.join(masks_dir, f"{photo_id}.{variant}.png")
    if not os.path.exists(path):
        return None
    with Image.open(path) as mask_img:
        return np.array(mask_img.convert("L")) > 127


def crop_subject(image, mask, margin=0.15):
    """Crop the subject from an image using its mask with a margin.

    Args:
        image: PIL Image
        mask: numpy boolean array (H, W)
        margin: fraction of bounding box size to add as padding (0.15 = 15%)

    Returns:
        PIL Image of the cropped subject, or None if mask is empty
    """
    ys, xs = np.where(mask)
    if len(ys) == 0:
        return None

    y_min, y_max = int(ys.min()), int(ys.max())
    x_min, x_max = int(xs.min()), int(xs.max())

    box_h = y_max - y_min
    box_w = x_max - x_min
    pad_h = int(box_h * margin)
    pad_w = int(box_w * margin)

    h, w = mask.shape
    crop_y1 = max(0, y_min - pad_h)
    crop_y2 = min(h, y_max + pad_h)
    crop_x1 = max(0, x_min - pad_w)
    crop_x2 = min(w, x_max + pad_w)

    return image.crop((crop_x1, crop_y1, crop_x2, crop_y2))


def blur_background(image, mask, radius=51):
    """Neutralize background by heavy Gaussian blur outside the subject mask.

    Preserves the subject pixels exactly. Background gets blurred to remove
    detail while preserving rough color context. This avoids the artificial
    edges that black-fill or mean-color-fill would create.

    Args:
        image: PIL Image
        mask: numpy boolean array (H, W)
        radius: Gaussian blur radius (default 51px per design doc)

    Returns:
        PIL Image with background blurred
    """
    blurred = image.filter(ImageFilter.GaussianBlur(radius=radius))
    # Composite: subject from original, background from blurred
    mask_img = Image.fromarray((mask.astype(np.uint8) * 255), mode="L")
    return Image.composite(image, blurred, mask_img)


def crop_completeness(mask):
    """Compute what fraction of the mask perimeter does NOT touch the frame edge.

    A bird fully within the frame scores 1.0. A bird with half its perimeter
    clipped by the frame edge scores ~0.5.

    Args:
        mask: numpy boolean array (H, W)

    Returns:
        float in [0, 1]
    """
    h, w = mask.shape
    if not mask.any():
        return 0.0

    # Find perimeter pixels: mask pixels that have at least one non-mask neighbor
    # Use a simple approach: dilate - original = perimeter
    from scipy.ndimage import binary_dilation

    dilated = binary_dilation(mask, iterations=1)
    perimeter = dilated & ~mask

    # Also include mask pixels on the edge of the frame
    edge_mask = np.zeros_like(mask)
    edge_mask[0, :] = mask[0, :]
    edge_mask[-1, :] = mask[-1, :]
    edge_mask[:, 0] = mask[:, 0]
    edge_mask[:, -1] = mask[:, -1]
    perimeter = perimeter | edge_mask

    total_perimeter = perimeter.sum()
    if total_perimeter == 0:
        return 1.0

    # Count perimeter pixels that touch the frame edge
    edge_perimeter = 0
    edge_perimeter += perimeter[0, :].sum()
    edge_perimeter += perimeter[-1, :].sum()
    edge_perimeter += perimeter[1:-1, 0].sum()
    edge_perimeter += perimeter[1:-1, -1].sum()

    return float(1.0 - edge_perimeter / total_perimeter)


def render_proxy(image_path, longest_edge=1536):
    """Load an image at working resolution for the pipeline.

    Args:
        image_path: path to the source image
        longest_edge: maximum dimension (default 1536 per design doc)

    Returns:
        PIL Image or None on failure
    """
    from image_loader import RAW_DECODE_ALIGNED, load_image

    return load_image(image_path, max_size=longest_edge, raw_decode=RAW_DECODE_ALIGNED)
