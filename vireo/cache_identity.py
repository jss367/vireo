"""Canonical JSON digests and source input identities for portable model runs."""

import hashlib
import json
import math

_HEX64 = frozenset("0123456789abcdef")


class CacheFormatError(ValueError):
    """Raised when an artifact or bundle is invalid or unsupported."""


def is_sha256(value):
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in _HEX64 for char in value)
    )


def normalize_json(value):
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise CacheFormatError("NaN and infinity are not valid cache data")
        return 0.0 if value == 0 else value
    if isinstance(value, list):
        return [normalize_json(item) for item in value]
    if isinstance(value, dict):
        if not all(isinstance(key, str) for key in value):
            raise CacheFormatError("cache object keys must be strings")
        return {key: normalize_json(item) for key, item in value.items()}
    raise CacheFormatError(f"unsupported cache value: {type(value).__name__}")


def canonical_bytes(value):
    """Return the exact canonical JSON bytes used for all cache digests."""
    normalized = normalize_json(value)
    return json.dumps(
        normalized,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def fingerprint(value):
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def source_input(photo_sha256, recipe, *, focus=None):
    """Build the versioned source identity used by the experimental v1 cache.

    The model runtime identity owns decode/preprocess behavior.  The input
    identity owns the exact source bytes and named source-selection recipe.
    """
    if not is_sha256(photo_sha256):
        raise CacheFormatError("photo_sha256 must be a lowercase SHA-256")
    block = {
        "recipe": recipe,
        "sources": [{"role": "original", "sha256": photo_sha256}],
    }
    if focus is not None:
        block["focus_area"] = list(focus)
    return block, fingerprint(block)


def detector_input(photo_sha256, focus):
    recipe = "vireo-detector-source-v1" if focus is None else "vireo-detector-focus-v2"
    return source_input(photo_sha256, recipe, focus=focus)


def catalog_detector_input(photo_sha256, detector_model, focus_area):
    focus = json.loads(focus_area) if focus_area and detector_model == "megadetector-v6" else None
    return detector_input(photo_sha256, focus)


def detector_run_is_current(input_fingerprint, photo_sha256, detector_model, focus_area, *, reviewed=False):
    """Whether a stamped detector run still describes this photo.

    It does when the stamp is the photo's current detector input. A reviewed
    run stamped on the same source bytes without the camera focus area also
    does: detection keeps a reviewed run until Re-classify, so no later run
    would bring the focus area in, and the boxes were made on this file.
    """
    if input_fingerprint == catalog_detector_input(photo_sha256, detector_model, focus_area)[1]:
        return True
    return bool(reviewed) and input_fingerprint == detector_input(photo_sha256, None)[1]


def corrected_detector_input(input_fingerprint, photo_sha256, corrections, detector_model, focus_area):
    """The current stamp for a run made before a metadata-only correction, or None.

    ``corrections`` are ``(before_hash, after_hash)`` pairs from corrections
    whose image data Vireo verified. Following them back from the photo's
    current hash gives every earlier hash of the same picture, and a run
    stamped on one of those still describes it. A pair recorded for a
    companion file never joins that chain. The new stamp keeps the run's own
    recipe, with or without the camera focus area.
    """
    if not is_sha256(photo_sha256):
        return None
    focus = json.loads(focus_area) if focus_area and detector_model == "megadetector-v6" else None
    chain = [photo_sha256]
    for known in chain:
        chain.extend({before for before, after in corrections
                      if after == known and before not in chain and is_sha256(before)})
    for earlier in chain[1:]:
        for recipe_focus in (focus, None):
            if input_fingerprint == detector_input(earlier, recipe_focus)[1]:
                return detector_input(photo_sha256, recipe_focus)[1]
    return None
