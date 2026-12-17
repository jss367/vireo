"""Bounded sampling of clips. Evidence stays separate from confirmed XMP tags."""

import json
import math
import tempfile
from pathlib import Path

import imagehash
import numpy as np
from PIL import Image
from quality import compute_exposure_stats, compute_subject_tenengrad
from selection import diversity_distance
from video_media import VideoError, video_frame

MAX_SAMPLES = 120
MAX_PICKS = 5


def sample_times(duration):
    if not duration or duration <= 0:
        raise VideoError("Clip duration is unavailable. Rescan with FFprobe installed.")
    count = min(MAX_SAMPLES, math.ceil(duration))
    return [i * duration / count for i in range(count)]


def _classifier(model):
    from classifier_cache import acquire_cached_classifier
    from models import tree_of_life_ready

    kind = model.get("model_type", "bioclip")
    name = model["model_str"]
    weights = model["weights_path"]

    def load():
        if kind == "timm":
            from timm_classifier import TimmClassifier

            return TimmClassifier(name)
        from classifier import Classifier

        if not tree_of_life_ready(name, weights):
            raise VideoError("Select an installed iNat21 or Tree of Life model in Settings.")
        return Classifier(labels=None, model_str=name, pretrained_str=weights)

    return acquire_cached_classifier(model_type=kind, model_str=name, weights_path=weights,
                                     labels=None, factory=load, files=model.get("files"),
                                     optional_files=model.get("optional_files"))


def _measure(image, detection, classifier):
    box = detection["box"]
    left, top = max(0, int(box["x"] * image.width)), max(0, int(box["y"] * image.height))
    right = min(image.width, math.ceil((box["x"] + box["w"]) * image.width))
    bottom = min(image.height, math.ceil((box["y"] + box["h"]) * image.height))
    if right - left < 8 or bottom - top < 8:
        return None
    crop = image.crop((left, top, right, bottom))
    mask = np.ones((crop.height, crop.width), dtype=bool)
    sharpness = compute_subject_tenengrad(crop, mask)
    exposure = compute_exposure_stats(crop, mask)
    clear = 1 - exposure["subject_clip_high"] - exposure["subject_clip_low"]
    predictions = classifier.classify(crop, threshold=0.01)
    best = predictions[0] if predictions else {}
    return {
        "box": box, "confidence": detection["confidence"],
        "species": best.get("species"), "score": best.get("score"),
        "scientific": best.get("taxonomy", {}).get("scientific_name"),
        "sharpness": sharpness, "quality": math.log1p(sharpness) * clear * detection["confidence"],
        "phash_crop": str(imagehash.phash(crop)),
    }


def select_moments(moments):
    # Near-identical crops from a stationary subject should occupy only one slot.
    chosen = []
    for moment in sorted(moments, key=lambda m: m["quality"], reverse=True):
        if any(diversity_distance(moment, other, {"div_w_embedding": 0, "div_w_phash": 1}) < 0.1
               for other in chosen):
            continue
        chosen.append(moment)
        if len(chosen) == MAX_PICKS:
            break
    return [m["seconds"] for m in chosen]


def analyze_clip(row, threshold, progress):
    from detector import detect_animals
    from models import get_active_model

    times = sample_times(json.loads(row["metadata"]).get("duration"))
    model = get_active_model()
    if not model:
        raise VideoError("Download a species model in Settings first.")
    moments = []
    with tempfile.TemporaryDirectory() as scratch, _classifier(model) as classifier:
        frame = Path(scratch, "sample.png")
        for i, seconds in enumerate(times):
            progress(i, len(times), seconds)
            frame.write_bytes(video_frame(Path(row["path"]), seconds, size=1280))
            detections = detect_animals(str(frame))
            if detections is None:
                raise VideoError(f"Detector failed at {seconds:.2f} seconds.")
            animals = [d for d in detections if d["category"] == "animal" and d["confidence"] >= threshold]
            if not animals:
                continue
            with Image.open(frame) as decoded:
                image = decoded.convert("RGB")
            subjects = []
            for detection in sorted(animals, key=lambda d: -d["confidence"])[:5]:
                evidence = _measure(image, detection, classifier)
                if evidence:
                    subjects.append(evidence)
            if subjects:
                best = max(subjects, key=lambda s: s["quality"])
                moments.append({"seconds": seconds, "subjects": subjects, "quality": best["quality"],
                                "phash_crop": best["phash_crop"]})
    return {"model": model["id"], "threshold": threshold, "samples": len(times),
            "moments": moments, "picks": select_moments(moments)}
