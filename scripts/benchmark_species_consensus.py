"""Read-only comparison on whole held-out Vireo encounters, using stored predictions."""

import argparse
import json
import sqlite3
import statistics
import sys
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "vireo"))

import nearby_species
import species_consensus as consensus
from location_cells import cell_for
from repositories.calibration import reviewed_examples
from repositories.location_checklists import LocationChecklistRepository
from repositories.locations import LocationRepository
from services.species_consensus import inat_classes, make_guess, weak
from species_identity import SpeciesIdentity

BIO = "BioCLIP-2.5"
PAIR = {BIO, consensus.INAT}


def timings(conn):
    """Compare completed uncached passes on the very same collections."""
    durations = []
    for result, tree in conn.execute(
        "SELECT result, tree FROM job_history WHERE type='pipeline' AND status='completed' "
        "AND result IS NOT NULL AND tree IS NOT NULL"
    ):
        stage = json.loads(result).get("stages", {}).get("classify") or {}
        total = stage.get("total", 0)
        if not total or stage.get("already_classified") != 0 or stage.get("failed", 0):
            continue
        steps = {s["id"]: s.get("duration") for s in json.loads(tree)
                 if s.get("status") == "completed" and s.get("id", "").startswith("classify:")}
        bio = steps.get("classify:bioclip-2.5-vith14")
        inat = steps.get("classify:timm-inat21-eva02-l")
        if bio and inat and len(steps) == 2:
            durations.append((bio / total, inat / total))
    if not durations:
        return {"jobs": 0}
    return {"jobs": len(durations),
            "median_added_seconds_per_photo": statistics.median(b for b, _ in durations),
            "median_added_fraction_of_inat_time": statistics.median(b / i for b, i in durations)}


def holdout(cache, paired, rows):
    """Keep encounter membership independent of targets, including overlapping workspaces."""
    members = {}
    excluded = set()
    for file in sorted(cache.glob("pipeline_results_ws*.json")):
        if not file.stem.split("_ws")[-1].isdigit():
            continue
        for i, encounter in enumerate(json.loads(file.read_text(encoding="utf-8"))["encounters"]):
            ids = encounter["photo_ids"]
            if not paired.isdisjoint(ids):
                excluded.update(ids)
                for pid in ids:
                    if pid in paired:
                        members.setdefault(pid, (file.name, i))
    dates = {r["timestamp"][:10] for r in rows if r["photo_id"] in excluded and r["timestamp"]}
    train = [r for r in rows if r["photo_id"] not in excluded and r["timestamp"]
             and r["timestamp"][:10] not in dates]
    return members, train


def geography(conn, members):
    points = LocationRepository(conn, None).effective_coordinates(members)
    lists = LocationChecklistRepository(conn)
    checklists = {}

    def result(row):
        point = points.get(row["photo_id"])
        cell = cell_for(*point) if point else None
        group = nearby_species.taxon_group(row["taxonomy_class"], row["taxonomy_kingdom"])
        if not cell or not group:
            return "unknown"
        if (cell, group) not in checklists:
            entries = lists.species(cell.key, group)
            checklists[cell, group] = nearby_species.Checklist(entries) if entries is not None else None
        checklist = checklists[cell, group]
        identity = SpeciesIdentity(row["key"], row["species"], row["scientific_name"], row["source_taxon_id"])
        return checklist.find(identity).state if checklist else "unknown"

    return result


def neighbors(conn):
    # Independent of tag availability: never skip an intervening untagged frame.
    return {pid: (prev, nxt) for pid, prev, nxt in conn.execute(
        """SELECT id, lag(id) OVER seq, lead(id) OVER seq FROM photos
           WHERE timestamp IS NOT NULL WINDOW seq AS
           (PARTITION BY folder_id, camera_model ORDER BY timestamp, id)""")}


def metrics(results):
    decided = [ok for ok in results if ok is not None]
    return {"answered": len(decided), "matched": sum(decided),
            "coverage": len(decided) / len(results) if results else None,
            "agreement_with_tags": sum(decided) / len(decided) if decided else None}


def encounter_metrics(results):
    """Weight each answered encounter equally, regardless of the length of a burst."""
    scores = [sum(values) / len(values) for values in results.values() if values]
    return {"answered_encounters": len(scores), "mean_agreement": statistics.mean(scores) if scores else None}


def evaluate(conn, members, by_photo, profiles, classes):
    location = geography(conn, members)
    results = defaultdict(list)
    outside = defaultdict(list)
    by_encounter = defaultdict(lambda: defaultdict(list))
    tol = 0
    adjacent = neighbors(conn)
    support = 0
    known = 0
    for pid, encounter in members.items():
        rows = by_photo[pid]
        truth = consensus.scientific(rows[0]["truth"])
        guesses = [make_guess(r, profiles, classes, location(r)) for r in rows]
        known += any(g.geography != "unknown" for g in guesses)
        left, right = adjacent.get(pid, (None, None))
        key = None
        if members.get(left) == members.get(right) == encounter:
            key = consensus.adjacent_support(rows[0], by_photo[left], by_photo[right])
        support += key is not None
        choice = consensus.combine(guesses, key)["key"]
        baseline = max(rows, key=lambda r: (r["confidence"], r["id"]))["key"]
        tol += any(r["model"] == BIO and r["labels_fingerprint"] == "tol" for r in rows)
        predictions = {g.model: g.key for g in guesses}
        predictions.update(higher_score=baseline, combined=choice)
        for model, predicted in predictions.items():
            ok = predicted == truth if predicted else None
            results[model].append(ok)
            if classes and truth not in classes:
                outside[model].append(ok)
            if choice:
                by_encounter[model][encounter].append(ok)
                if model != "combined":
                    results[model + " on answered subset"].append(ok)
    return {"metrics": {k: metrics(v) for k, v in results.items()},
            "equal_encounter_weight_on_answered": {k: encounter_metrics(v) for k, v in by_encounter.items()},
            "outside_inat": {k: metrics(v) for k, v in outside.items()} if classes else None,
            "bioclip_tree_of_life_photos": tol,
            "with_geography": known, "with_adjacent_support": support}


def benchmark(conn, cache, models):
    rows = [dict(row) for row in reviewed_examples(conn, 0.2)
            if row["model"] in PAIR and consensus.capture_time(row["timestamp"]) is not None]
    by_photo = defaultdict(list)
    for row in rows:
        row["key"] = consensus.scientific(row["scientific_name"])
        row["weak"] = weak(row, {})
        by_photo[row["photo_id"]].append(row)
    paired = {pid for pid, choices in by_photo.items() if {r["model"] for r in choices} == PAIR}
    members, train = holdout(cache, paired, rows)
    if not members or not train:
        raise ValueError("Need saved paired encounters and tagged training photos on other days")
    classes = inat_classes(models / "timm-inat21-eva02-l")
    start = time.monotonic()
    profiles = consensus.calibrate(train)
    fit_seconds = time.monotonic() - start
    return {"held_out_encounters": len(set(members.values())), "held_out_photos": len(members),
            "training_photos": len({r["photo_id"] for r in train}), "calibrated_lists": len(profiles),
            "fit_seconds": fit_seconds, "classification_time": timings(conn),
            **evaluate(conn, members, by_photo, profiles, classes)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--cache", type=Path, help="Directory containing pipeline_results_ws*.json")
    parser.add_argument("--models", type=Path)
    args = parser.parse_args()
    root = args.db.parent
    with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN")
        print(json.dumps(benchmark(conn, args.cache or root, args.models or root / "models"), indent=2))


if __name__ == "__main__":
    main()
