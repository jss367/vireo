"""Offline comparison at equal review budgets, with entire encounters held out."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
from services.import_keepers import WEIGHTS, features, rank

if TYPE_CHECKING:
    from services.service_types import JsonDict


def _training(group: JsonDict) -> tuple[np.ndarray, np.ndarray]:
    """Average pairwise preference differences so long bursts do not dominate."""
    values = features(group["frames"])
    preferred = set(group["preferred"])
    differences = [[values[a][k] - values[b][k] for k in WEIGHTS]
                   for a in preferred if a in values for b in values if b not in preferred]
    x = np.array(differences, dtype=float).reshape(-1, len(WEIGHTS))
    n = max(1, len(x))
    return x.T @ x / n, x.sum(axis=0) / n


def _orders(frames: list[JsonDict], fit: dict[str, float]) -> dict[str, list[int]]:
    # Unmeasured frames stay in capture order at the end, even for a no-pick burst.
    all_ids = list(dict.fromkeys(f["id"] for f in frames))

    def order(weights: dict[str, float], diversity: float = 0.) -> list[int]:
        rows = rank(frames, weights=weights, diversity=diversity)
        return list(dict.fromkeys([row["photo_id"] for row in rows] + all_ids))

    orders = {"detail": order({"detail": 1.}), "weighted": order(WEIGHTS),
              "alternatives": order(WEIGHTS, .18), "trained": order(fit)}
    if all("rank" in f for f in frames):
        orders["saved_rank"] = [f["id"] for f in sorted(frames, key=lambda f: f["rank"] or float("inf"))]
    for name in WEIGHTS:
        if name != "detail":
            orders["detail_plus_" + name] = order({"detail": WEIGHTS["detail"], name: WEIGHTS[name]})
    return orders


def evaluate(groups: list[JsonDict], budgets: tuple[int, ...] = (1, 3, 6, 20)) -> JsonDict:
    """IDs in preferred must include all desired frames, including ties and unusual poses."""
    seen: set[int] = set()
    for group in groups:
        ids = {f["id"] for f in group["frames"]}
        if (not ids or seen.intersection(ids) or len(ids) != len(group["frames"]) or not group["encounter"]
                or not ids.issuperset(group["preferred"]) or len(set(group["preferred"])) != len(group["preferred"])):
            raise ValueError("Supply unique frames, an encounter and in-group preferences")
        seen.update(ids)
    samples = [(g["encounter"], *_training(g)) for g in groups]
    metrics: JsonDict = {}
    for group in groups:
        preferred = set(group["preferred"])
        # Ridge regression, target margin 1. Only other encounters supply training labels.
        matrix, target = np.eye(len(WEIGHTS)) * .1, np.zeros(len(WEIGHTS))
        for encounter, x, y in samples:
            if encounter != group["encounter"]:
                matrix += x
                target += y
        fit = dict(zip(WEIGHTS, np.linalg.solve(matrix, target).tolist(), strict=True))
        for method, order in _orders(group["frames"], fit).items():
            for budget in budgets:
                if type(budget) is not int or budget < 1:
                    raise ValueError("Budgets must be positive integers")
                row = metrics.setdefault(method, {}).setdefault(str(budget), {
                    "inspected": 0, "recovered": 0, "groups_with_hit": 0, "behaviors": 0})
                hits = preferred.intersection(order[:budget])
                row["inspected"] += min(budget, len(order))
                row["recovered"] += len(hits)
                row["groups_with_hit"] += bool(hits)
                row["behaviors"] += len({f["behavior"] for f in group["frames"]
                                        if f["id"] in hits and f.get("behavior")})
    return {"encounters": len({g["encounter"] for g in groups}), "groups": len(groups),
            "frames": len(seen), "preferred": sum(len(g["preferred"]) for g in groups),
            "preferred_groups": sum(bool(g["preferred"]) for g in groups),
            "singletons": sum(len(g["frames"]) == 1 for g in groups),
            "preferred_singletons": sum(len(g["frames"]) == 1 and bool(g["preferred"]) for g in groups),
            "labeled_behaviors": sum(len({f["behavior"] for f in g["frames"]
                                          if f["id"] in g["preferred"] and f.get("behavior")}) for g in groups),
            "false_picks": None, "false_rejects": None, "methods": metrics}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("groups", type=Path)
    print(json.dumps(evaluate(json.loads(parser.parse_args().groups.read_text())), indent=2))
