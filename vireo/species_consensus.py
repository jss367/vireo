"""Estimate support for species suggestions without changing source predictions.

Fit per classifier and vocabulary. Compare catalog match frequencies, never
logits to cosines or one model's softmax to another's. No external services.
"""

from __future__ import annotations

import json
import math
from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from statistics import median
from typing import Any

from taxonomy import load_scientific_synonyms

PROFILE_KEY = "species_consensus_v1"
MIN_SEQUENCES = 30
MIN_BIN = 6
BANDS = (0.25, 0.50, 0.75, 0.90)
INAT = "iNat21 (EVA-02 Large)"


def scientific(name):
    """Fold old binomials and subspecies. A hybrid is not its first parent."""
    key = (name or "").strip().casefold()
    if "×" in key:
        return key
    current = load_scientific_synonyms().get(key, key)
    return " ".join(current.casefold().split()[:2])


def capture_time(stamp):
    try:
        value = datetime.fromisoformat(stamp)
    except (TypeError, ValueError):
        return None
    return value if value.tzinfo else value.replace(tzinfo=UTC)


def raw_match(row):
    # Burst consensus can substitute a different winner. Its raw match
    # must belong to the proposed species, on the recorded scale.
    value = row.get("match_score")
    if value is None:
        value = row.get("max_match_score")
    if (row.get("score_kind") in ("logit", "cosine") and value is not None
            and math.isfinite(value) and row.get("top_species") == row["species"]):
        return float(value)
    return None


def _key(row):
    return json.dumps([row["model"], row["labels_fingerprint"]])


def _bin(score):
    return str(bisect_right(BANDS, score))


def _fit_group(samples):
    """Subdivide by raw strength only with enough evidence on that scale."""
    kinds = {kind for _, value, kind, _ in samples if value is not None}
    raw = [value for _, value, _, _ in samples if value is not None] if len(kinds) == 1 else []
    split = median(raw) if len(raw) >= MIN_SEQUENCES else None
    bins = defaultdict(lambda: [0, 0])
    for score, value, _, correct in samples:
        key = _bin(score)
        keys = [key]
        if split is not None and value is not None:
            keys.append(key + ("+" if value >= split else "-"))
        for band in keys:
            bins[band][0] += int(correct)
            bins[band][1] += 1
    return {"samples": len(samples), "raw_split": split,
            "raw_kind": next(iter(kinds)) if split is not None else None, "bins": dict(bins)}


def calibrate(rows):
    """Rows ordered by folder, camera and time. Thin consecutive frames.

    Only scientific species tags are targets. An absent class still counts
    as a miss, including when its nearest label gets a large softmax share.
    """
    groups = defaultdict(list)
    last = {}
    for row in rows:
        stamp = capture_time(row["timestamp"])
        if stamp is None or not row["truth"] or not row["scientific_name"]:
            continue
        key = _key(row)
        camera = (row["folder_id"], row["camera_model"], key)
        prior = last.get(camera)
        last[camera] = stamp
        if prior is not None and abs((stamp - prior).total_seconds()) <= 30:
            continue
        correct = scientific(row["scientific_name"]) == scientific(row["truth"])
        groups[key].append((row["confidence"], raw_match(row), row.get("score_kind"), correct))
    return {key: _fit_group(values) for key, values in groups.items() if len(values) >= MIN_SEQUENCES}


def read_profiles(data):
    """A damaged or obsolete cache must not block Review."""
    try:
        profiles = json.loads(data or "{}")
        for profile in profiles.values():
            split = profile["raw_split"]
            if split is not None and not math.isfinite(split):
                return {}
            for good, n in profile["bins"].values():
                if not (isinstance(good, int) and isinstance(n, int) and 0 <= good <= n):
                    return {}
        return profiles
    except (ValueError, TypeError, AttributeError, KeyError):
        return {}


def reliability(row, profiles):
    """Return a smoothed catalog frequency and sample size, or no estimate."""
    profile = profiles.get(_key(row))
    if not profile:
        return None
    base = _bin(row["confidence"])
    split = profile["raw_split"]
    raw = raw_match(row) if row.get("score_kind") == profile.get("raw_kind") else None
    band = base if split is None or raw is None else base + ("+" if raw >= split else "-")
    if profile["bins"].get(band, [0, 0])[1] < MIN_BIN:
        band = base
    good, n = profile["bins"].get(band, [0, 0])
    if n < MIN_BIN:
        return None
    return {"matches": good, "samples": n, "rate": (good + 1) / (n + 2), "used_raw": band != base}


@dataclass(frozen=True)
class Guess:
    key: str
    name: str
    model: str
    calibration: dict[str, Any] | None = None
    geography: str = "unknown"
    weak: bool = False
    outside_inat: bool = False


def _support(guess, adjacent, use_rates):
    """Bounded context can resolve a close call, never veto a species."""
    # An unmeasured model is not a 50% classifier. If the other
    # classifier lacks history too, only independent support can decide.
    rate = guess.calibration["rate"] if use_rates and guess.calibration else 0.5
    if guess.weak:
        return 0.0
    if guess.geography == "recorded_nearby":
        rate += 0.08
    elif guess.geography == "not_recorded_nearby":
        rate -= 0.12
    if adjacent == guess.key:
        rate += 0.15
    if guess.outside_inat:
        rate += 0.06
    return rate


def combine(guesses: list[Guess], adjacent: str | None = None) -> dict[str, Any]:
    """Rank evidence for inspection. Abstain on a tie, weak fit or sparse history."""
    votes = defaultdict(list)
    for guess in guesses:
        votes[guess.key].append(guess)
    ranked = []
    agreed = len(votes) == 1
    comparable = all(g.calibration or g.weak for g in guesses)
    for key, members in votes.items():
        scores = [_support(g, adjacent, comparable or agreed) for g in members]
        viable = sum(score > 0 for score in scores)
        support = max(scores) + (0.16 if viable >= 2 else 0)
        ranked.append((support, key, members))
    ranked.sort(key=lambda item: item[0], reverse=True)
    best, key, winners = ranked[0]
    margin = best - (ranked[1][0] if len(ranked) > 1 else 0)
    certain = best >= 0.65 and margin >= 0.10 and any(not g.weak for g in winners)
    reasons = ["Models agree." if agreed else "Models disagree."]
    if not agreed and not comparable:
        reasons.append("Incomplete calibration. Only corroborating evidence can break this tie.")
    for g in guesses:
        if g.weak:
            reasons.append(f"{g.model} has weak subject or match evidence.")
        if g.calibration:
            c = g.calibration
            band = "relative and raw" if c["used_raw"] else "relative"
            reasons.append(f'{g.model} matched {c["matches"]} of {c["samples"]} catalog tags '
                           f'in a similar {band} score range.')
        else:
            reasons.append(f"{g.model} has too few comparable catalog examples.")
        if g.outside_inat:
            reasons.append(f"{g.name} is outside iNat21’s class list.")
        if g.geography == "recorded_nearby":
            reasons.append(f"{g.name} was recorded nearby.")
        if g.geography == "not_recorded_nearby":
            reasons.append(f"{g.name} is missing from the nearby list, but remains possible.")
    if adjacent:
        name = next((g.name for g in guesses if g.key == adjacent), None)
        if name:
            reasons.append(f"Both adjacent frames support {name}.")
    species = winners[0].name if certain else None
    lead = f"Inspect {species} first." if species else "Uncertain. Inspect the subject before choosing a species."
    return {"state": "suggestion" if certain else "uncertain", "species": species,
            "key": key if certain else None, "explanation": " ".join([lead, *dict.fromkeys(reasons)]),
            "calibration": {g.model: g.calibration for g in guesses}, "review_required": True}


def adjacent_support(center, left, right):
    """Two-sided support from nearby single subjects with overlapping boxes."""
    stamp = capture_time(center["timestamp"])
    if not stamp or not left or not right:
        return None
    keys = set()
    for side, rows in ((-1, left), (1, right)):
        other = rows[0]
        when = capture_time(other["timestamp"])
        if not when or not 0 < side * (when - stamp).total_seconds() <= 2:
            return None
        if len({r["detection_id"] for r in rows}) != 1 or len({r["model"] for r in rows}) < 2:
            return None
        if any(r.get("weak") or r["confidence"] < 0.50 for r in rows):
            return None
        if not _overlapping(center, other):
            return None
        keys.update(r["key"] for r in rows)
    return next(iter(keys)) if len(keys) == 1 else None


def _overlapping(a, b):
    boxes = []
    for row in (a, b):
        x, y, w, h = (row.get("box_" + part) for part in "xywh")
        if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in (x, y, w, h)):
            return False
        if min(w, h) <= 0 or min(x, y) < 0 or x + w > 1.001 or y + h > 1.001:
            return False
        boxes.append((x, y, w, h))
    (x, y, w, h), (u, v, s, t) = boxes
    area = max(0, min(x + w, u + s) - max(x, u)) * max(0, min(y + h, v + t) - max(y, v))
    return area / (w * h + s * t - area) >= 0.5
