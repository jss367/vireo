"""Fit aggregate catalog statistics during Process and explain combined guesses in Review."""

from __future__ import annotations

import json
import logging
import sqlite3
from collections import defaultdict
from functools import lru_cache
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING

import match_confidence
import species_consensus as consensus
from repositories.location_picks import picks_in_force

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from db import Database
    from services.service_types import JsonDict
    from services.species_locations import NearbySpecies
    from species_identity import SpeciesResolver

    Tops = dict[int, dict[str, JsonDict]]

log = logging.getLogger(__name__)


def refresh(db: Database, detector_floor: float) -> dict:
    """A failed calibration must not discard a completed classifier pass."""
    start = monotonic()
    try:
        examples = db.model_runs.reviewed_examples(detector_floor)
        profiles = consensus.calibrate(dict(row) for row in examples)
        with db.transaction(immediate=True, retry_busy=True):
            db.meta.set(consensus.PROFILE_KEY, json.dumps(profiles))
    except (sqlite3.Error, OSError, TypeError, ValueError, LookupError, ArithmeticError):
        log.exception("Could not refresh species calibration")
        return {"status": "failed"}
    return {"status": "completed", "profiles": len(profiles), "seconds": round(monotonic() - start, 3)}


@lru_cache(maxsize=2)
def _classes(path: Path, stamp: int) -> frozenset[str]:
    names = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
        return frozenset()
    return frozenset(map(consensus.scientific, names))


def inat_classes(directory: Path) -> frozenset[str]:
    """Missing class metadata means unknown coverage, never an absent species."""
    path = directory / "class_names.json"
    try:
        return _classes(path, path.stat().st_mtime_ns)
    except (OSError, ValueError):
        return frozenset()


def weak(row: JsonDict, config: JsonDict) -> bool:
    kind = row.get("score_kind")
    raw = consensus.raw_match(row)
    match = match_confidence.assess(row["model"], kind, raw, None, config)
    background = match_confidence.assess_background(
        kind, raw, row.get("background_score"), detector_confidence=row.get("detector_confidence"),
    )
    return row["confidence"] < 0.25 or match["state"] == "unlisted" or background["state"] == "background"


def make_guess(
    row: JsonDict, profiles: JsonDict, classes: frozenset[str], geography: str,
) -> consensus.Guess:
    name = consensus.scientific(row.get("scientific_name"))
    outside = bool(classes and row["model"] != consensus.INAT and len(name.split()) == 2 and name not in classes)
    return consensus.Guess(row["key"], row["species"], row["model"], consensus.reliability(row, profiles),
                           geography, row["weak"], outside)


def _eligible(
    rows: Iterable[JsonDict], contexts: dict[int, JsonDict], resolver: SpeciesResolver, config: JsonDict,
) -> list[JsonDict]:
    """Do not recommend a rejected prediction, a deferred subject, or a whole frame."""
    result = []
    for row in rows:
        context = contexts.get(row["id"], {})
        if (not row["species"] or row["confidence"] is None or not 0 <= row["confidence"] <= 1
                or context.get("subject_category") != "animal" or row["detector_model"] == "full-image"
                or context.get("decision") in {"invalid_subject", "not_enough_evidence"}
                or row["status"] == "rejected" or row["labels_fingerprint"] == "legacy"):
            continue
        identity = resolver.prediction(row)
        item = {**row, **context, "key": identity.key, "scientific_name": identity.scientific_name}
        item["weak"] = weak(item, config)
        result.append(item)
    return result


def suggestions(
    db: Database, tops: Tops, contexts: dict[int, JsonDict], resolver: SpeciesResolver, nearby: NearbySpecies,
    config: JsonDict, top_candidates: Callable[[list[JsonDict]], Tops],
) -> dict[int, JsonDict]:
    """Use the same neighbors regardless of Review page size or active filters."""
    from models import get_models

    targets = {did: list(models.values()) for did, models in tops.items() if len(models) > 1}
    if not targets:
        return {}
    profiles = consensus.read_profiles(db.meta.get(consensus.PROFILE_KEY))
    use_location = picks_in_force(config)
    directory = None
    if any(consensus.INAT in models for models in tops.values()):
        directory = next((m.get("weights_path") for m in get_models()
                          if m["id"] == "timm-inat21-eva02-l" and m.get("downloaded")), None)
    classes = inat_classes(Path(directory)) if directory else frozenset()
    ids = {rows[0]["photo_id"] for rows in targets.values()}
    neighbors = db.predictions.adjacent_frames(ids)
    outside = {pid for pair in neighbors.values() for pid in pair if pid and pid not in ids}
    extra = top_candidates([dict(r) for r in db.predictions.get_rows(photo_ids=outside)]) if outside else {}
    extra_rows = [r for models in extra.values() for r in models.values()]
    contexts.update(db.predictions.evidence_context([r["id"] for r in extra_rows]))
    by_photo = defaultdict(list)
    subjects = defaultdict(set)
    regions = {}
    for did, models in {**tops, **extra}.items():
        subjects[next(iter(models.values()))["photo_id"]].add(did)
        rows = _eligible(models.values(), contexts, resolver, config)
        if len(rows) == len(models) and len(rows) > 1:
            regions[did] = rows
            by_photo[rows[0]["photo_id"]].extend(rows)
    result = {}
    for did in targets.keys() & regions.keys():
        rows = regions[did]
        center = rows[0]
        left, right = neighbors.get(center["photo_id"], (None, None))
        adjacent = None
        if all(len(subjects[pid]) == 1 for pid in (left, center["photo_id"], right)):
            adjacent = consensus.adjacent_support(center, by_photo.get(left), by_photo.get(right))
        vocabulary = classes if any(r["model"] == consensus.INAT for r in rows) else frozenset()
        guesses = []
        for row in rows:
            original = tops[did][row["model"]]
            result_nearby = nearby.result(original) if use_location else None
            guesses.append(make_guess(row, profiles, vocabulary, (result_nearby or {}).get("state", "unknown")))
        result[did] = consensus.combine(guesses, adjacent)
    return result
