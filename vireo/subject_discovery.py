"""Bounded, proposal-only search on one upright camera frame."""

import math
import threading
from collections import OrderedDict

import cv2
import numpy as np
from background_match import BACKGROUND_MARGIN
from clipped_subjects import iou

# These are comparison prompts, independent of the workspace species list.
ANIMALS = ("bird", "mammal", "reptile", "amphibian", "insect", "spider", "fish")
MAX_CROPS = 8
_cache = OrderedDict()
_cache_lock = threading.Lock()


class DiscoveryUnavailable(ValueError):
    """The user can still review nearby matches without these models."""


def _prompts(focus):
    # Keep the center even when autofocus locked onto a nearby branch.
    centers = [(0.5, 0.5)]
    if focus and math.dist(centers[0], (focus.x, focus.y)) > .08:
        centers.append((focus.x, focus.y))
    return [(x + dx, y + dy) for x, y in centers
            for dx in (0, -.05, .05) for dy in (0, -.075, .075)
            if 0 < x + dx < 1 and 0 < y + dy < 1]


def _mask_box(mask):
    region = (mask > 0).astype(np.uint8)
    if not .0005 <= region.mean() <= .35:
        return None
    h, w = region.shape
    x, y, width, height = cv2.boundingRect(region)
    if min(width, height) < 4:
        return None
    # Leave space for tips of wings and tails outside the proposed mask.
    left, top = max(0., (x - width * .08) / w), max(0., (y - height * .08) / h)
    right, bottom = min(1., (x + 1.08 * width) / w), min(1., (y + 1.08 * height) / h)
    return dict(x=left, y=top, w=right-left, h=bottom-top)


def _point_boxes(image, prompts, variant, checkpoint, report):
    from masking import (
        _IMAGENET_MEAN,
        _IMAGENET_STD,
        SAM2_INPUT_SIZE,
        _get_sam2_sessions,
        _sam2_decoder_inputs,
    )
    from onnx_runtime import preprocess_image
    from pipeline_locks import acquire_inference_resources

    report("Preparing SAM 2", 0, 1)
    encoder, decoder, _ = _get_sam2_sessions(variant)
    tensor = preprocess_image(image, size=(SAM2_INPUT_SIZE, SAM2_INPUT_SIZE),
                              mean=_IMAGENET_MEAN, std=_IMAGENET_STD)
    checkpoint()
    with acquire_inference_resources(encoder):
        features = encoder.run(None, {encoder.get_inputs()[0].name: tensor})
    candidates = []
    for index, (x, y) in enumerate(prompts):
        checkpoint()
        report("Looking for animal outlines", index, len(prompts))
        points = np.array([[[x, y], [0, 0]]], np.float32) * SAM2_INPUT_SIZE
        labels = np.array([[1, -1]], np.float32)
        inputs = _sam2_decoder_inputs(decoder, features, points, labels, image.height, image.width)
        with acquire_inference_resources(decoder):
            masks, scores = decoder.run(None, inputs)[:2]
        for mask, score in zip(masks[0], scores[0], strict=True):
            box = _mask_box(mask)
            if box and math.isfinite(score):
                candidates.append((float(score), box))
    return candidates


def _distinct(candidates):
    regions = []
    for _, box in sorted(candidates, key=lambda pair: -pair[0]):
        if all(iou(box, other) < .55 for other in regions):
            regions.append(box)
        if len(regions) >= MAX_CROPS:
            break
    return regions


def _crop(image, box):
    # BioCLIP center-crops to a square. Include the bill and tail when the
    # proposed animal is much taller than it is wide.
    x, y, w, h = (box[k] for k in "xywh")
    side = min(max(round(w * image.width), round(h * image.height)), *image.size)
    left = max(0, min(image.width - side, round((x + w / 2) * image.width - side / 2)))
    top = max(0, min(image.height - side, round((y + h / 2) * image.height - side / 2)))
    return image.crop((left, top, left + side, top + side))


def _rank(image, boxes, model, labels, checkpoint, cancelled, report):
    from classifier import Classifier
    from classifier_cache import acquire_cached_classifier

    if not boxes:
        return []
    path, name = model["weights_path"], model["model_str"]

    def load():
        return Classifier(labels=labels, model_str=name, pretrained_str=path, cancel_check=cancelled,
                          embedding_progress_callback=lambda n, total: report("Preparing labels", n, total))

    report("Preparing BioCLIP", 0, 1)
    ranked = []
    with acquire_cached_classifier(model_type="bioclip", model_str=name, weights_path=path,
                                   labels=labels, factory=load, cancel_check=cancelled) as classifier:
        for index, box in enumerate(boxes):
            checkpoint()
            report("Checking regions against background", index, len(boxes))
            with _crop(image, box) as crop:
                predictions = classifier.classify(crop, threshold=0)
            if predictions:
                best = predictions[0]
                gap = best["raw_score"] - best["background_score"]
                # A relative preference orders suggestions. It is not a probability.
                if math.isfinite(gap) and gap > BACKGROUND_MARGIN + .03:
                    ranked.append((gap + best["raw_score"], box))
    return [box for _, box in sorted(ranked, key=lambda pair: -pair[0])]


def discover(image, identity, focus, variant, checkpoint, cancelled, labels, report):
    """Cache only completed searches, including empty results, never source pixels."""
    from classifier import _embedding_is_cached
    from classifier_cache import classifier_cache_key
    from masking import sam_generation
    from models import get_active_model

    model = get_active_model()
    if not model or model.get("model_type") != "bioclip":
        raise DiscoveryUnavailable("Choose an installed BioCLIP model in Settings to search this photo.")
    generation = sam_generation(variant)
    if not generation:
        raise DiscoveryUnavailable("Install the selected SAM 2 model in Settings to search this photo.")
    prompts = _prompts(focus)
    # Avoid starting a large text-embedding job for a single search.
    if not labels or not _embedding_is_cached(labels, model["model_str"], model["weights_path"]):
        labels = list(ANIMALS)
    key = (identity, generation, tuple(prompts), classifier_cache_key(
        model_type="bioclip", model_str=model["model_str"], weights_path=model["weights_path"], labels=labels))
    with _cache_lock:
        if key in _cache:
            _cache.move_to_end(key)
            return _cache[key]
    boxes = _distinct(_point_boxes(image, prompts, variant, checkpoint, report))
    ranked = _rank(image, boxes, model, labels, checkpoint, cancelled, report)
    checkpoint()
    with _cache_lock:
        _cache[key] = ranked
        if len(_cache) > 128:
            _cache.popitem(last=False)
    return ranked
