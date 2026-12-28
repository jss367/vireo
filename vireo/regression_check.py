"""Compare a private subject regression suite with the saved catalog or an explicit replay."""

import argparse
import json
import math
import sqlite3
import sys
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path

from vireo.app_paths import default_path
from vireo.clipped_subjects import iou
from vireo.repositories import regression_data as data
from vireo.retained_regions import clears_floor
from vireo.review_client import private_json


@contextmanager
def snapshot(path: Path) -> Iterator[sqlite3.Connection]:
    """Own one read-only transaction so every catalog read sees the same state."""
    uri = path.expanduser().resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        yield db


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def static_ids(row):
    rules = row["rules"]
    if isinstance(rules, str):
        rules = json.loads(rules)
    require(
        row.get("visual_json") is None
        and row.get("original_import_count") is None
        and row.get("import_recorded_at") is None
        and isinstance(rules, list)
        and len(rules) == 1
        and isinstance(rules[0], dict)
        and rules[0].get("field") == "photo_ids",
        f"Expected a dedicated static collection for {row['name']}",
    )
    ids = rules[0]["value"]
    require(
        isinstance(ids, list) and all(type(i) is int and i > 0 for i in ids) and len(set(ids)) == len(ids),
        "Invalid collection membership",
    )
    return set(ids)


def _valid_box(box):
    if not isinstance(box, list) or len(box) != 4:
        return False
    if not all(type(n) in (int, float) and math.isfinite(n) for n in box):
        return False
    x, y, w, h = box
    return x >= 0 and y >= 0 and w > 0 and h > 0 and x + w <= 1.000001 and y + h <= 1.000001


def validate_target(case):
    pid = case["photo_id"]
    require(type(pid) is int and pid > 0 and case.get("file_hash"), "Missing photo ID or file hash")
    require(any(k in case for k in ("bird", "background", "manual")), f"Missing test for photo {pid}")
    if "manual" in case:
        require(isinstance(case["manual"], str) and case["manual"].strip(), f"Missing manual test for {pid}")
    if "bird" in case:
        require(_valid_box(case["bird"]), f"Invalid bird box for {pid}")
    if "background" in case:
        bg = case["background"]
        require(
            isinstance(bg, dict) and _valid_box(bg.get("box")) and bg.get("scene"),
            f"Invalid background target for {pid}",
        )


def validate_suite(spec, baseline):
    require(spec["version"] == 1, "Unsupported regression suite format")
    threshold = spec["min_iou"]
    require(type(threshold) in (int, float) and 0 < threshold <= 1, "Invalid overlap threshold")
    for case in spec["cases"]:
        validate_target(case)
    ids = {str(c["photo_id"]) for c in spec["cases"]}
    require(len(ids) == len(spec["cases"]) and ids == set(baseline["catalog"]), "Manifest and baseline disagree")


def _match(target, retained):
    expected = dict(zip("xywh", target, strict=True))
    for region in retained:
        yield iou(expected, dict(zip("xywh", region["box"], strict=True))), region["id"]


def measure(case, detections, floor, primary, threshold):
    """Match geometry even when reprocessing changes the detection IDs."""
    retained, dismissed = [], []
    for d in detections:
        region = dict(
            id=d["id"],
            box=[d["box_" + k] for k in "xywh"],
            confidence=d["detector_confidence"],
            model=d["detector_model"],
        )
        if d["subject_verdict"] == "not_animal":
            dismissed.append(region)
        elif (
            d["subject_verdict"] is None
            and d["category"] == "animal"
            and d["detector_model"] != "full-image"
            and min(d["box_w"], d["box_h"]) < 0.95
            and clears_floor(d, floor)
        ):
            retained.append(region)
    result = dict(floor=floor, primary=primary, retained=retained)
    if "bird" in case:
        overlaps = list(_match(case["bird"], retained))
        score, did = max(overlaps, default=(0, None))
        result.update(
            bird=score >= threshold,
            best_iou=round(score, 4),
            closest=did if score else None,
            primary_on_bird=any(v >= threshold and i == primary for v, i in overlaps),
        )
    if "background" in case:
        box = case["background"]["box"]
        bad = [i for v, i in _match(box, retained) if v >= threshold]
        result.update(
            background_clear=not bad,
            false_boxes=bad,
            dismissals=[i for v, i in _match(box, dismissed) if v >= threshold],
        )
    return result


def score_photo(db, spec, case):
    pid = case["photo_id"]
    photo = data.photo(db, spec["workspace_id"], pid)
    require(photo["file_hash"] == case["file_hash"], f"Catalog file hash changed for {case['filename']} ({pid})")
    result = measure(case, data.detections(db, pid), photo["floor"], photo["detection_id"], spec["min_iou"])
    result["metadata_changes"] = [k for k in ("filename", "flag", "rating") if photo[k] != case[k]]
    if data.keywords(db, pid) != case["keywords"]:
        result["metadata_changes"].append("species labels")
    return result


def read_catalog(db, spec):
    collection = dict(data.collection(db, spec["workspace_id"], spec["collection_id"]))
    require(
        collection["name"] == spec["name"] and static_ids(collection) == {c["photo_id"] for c in spec["cases"]},
        "Collection changed. Compare it with cases.json before scoring.",
    )
    return {str(c["photo_id"]): score_photo(db, spec, c) for c in spec["cases"]}


def _checks(snapshot):
    for pid, result in snapshot["catalog"].items():
        for key in ("bird", "primary_on_bird", "background_clear"):
            if key in result:
                yield (pid, key), result[key]
    if "replay" in snapshot:
        for group in ("shoreline", "isolated"):
            for pid, result in snapshot["replay"][group].items():
                for key in ("filtered", "sandpiper"):
                    yield (pid, group + " " + key), result[key]
        for pid, result in snapshot["replay"]["flight"].items():
            yield (pid, "flight recovery"), result["recovered"]


def compare(saved, current):
    then, now = dict(_checks(saved)), dict(_checks(current))
    require(
        set(then) == set(now) and set(saved["catalog"]) == set(current["catalog"]),
        "Results do not cover the same checks as the baseline",
    )
    require(all(type(v) is bool for v in then.values()), "Expected boolean results in the baseline")
    losses = [k for k in then if then[k] and not now[k]]
    gains = [k for k in then if not then[k] and now[k]]
    return losses, gains


def check(folder, database, *, checkout=None):
    """Read only. Execute detector code only when given a trusted checkout explicitly."""
    folder = Path(folder)
    require(not (folder / ".pending-promotion.json").exists(), "Resume the pending promotion before checking")
    spec, baseline = read(folder / "cases.json"), read(folder / "baseline.json")
    validate_suite(spec, baseline)
    with snapshot(Path(database)) as db:
        catalog = read_catalog(db, spec)
    result = dict(
        recorded=datetime.now().astimezone().isoformat(),
        catalog=catalog,
        manual=[c["photo_id"] for c in spec["cases"] if c.get("manual")],
    )
    if checkout is not None:
        from vireo.regression_replay import replay

        result["checkout"] = str(Path(checkout).expanduser().resolve())
        result["replay"] = replay(folder, spec, baseline["replay"], Path(result["checkout"]))
    else:
        baseline.pop("replay", None)
    result["regressions"], result["improvements"] = compare(baseline, result)
    return result


def _summarize(result, names):
    rows = list(result["catalog"].values())
    print(f"Verified {len(rows)} members and catalog hashes.")
    for title, key in (
        ("Bird localized", "bird"),
        ("Bird selected as primary", "primary_on_bird"),
        ("Background clear in catalog", "background_clear"),
    ):
        print(f"{title}  {sum(bool(r.get(key)) for r in rows)}/{sum(key in r for r in rows)}")
    print("Manual dismissals present in", sum(bool(r.get("dismissals")) for r in rows), "background cases.")
    if result["manual"]:
        print("Requires manual review", ", ".join(names[str(pid)] for pid in result["manual"]))
    if "replay" in result:
        for group in ("shoreline", "isolated"):
            replayed = result["replay"][group].values()
            print(
                group.capitalize(),
                sum(r["filtered"] for r in replayed),
                "of",
                len(replayed),
                "background guesses filtered,",
                sum(r["sandpiper"] for r in replayed),
                "bird predictions retained",
            )
        flight = result["replay"]["flight"]
        print("Flight recovery", sum(r["recovered"] for r in flight.values()), "of", len(flight))
    else:
        print("Catalog only. Use --vireo CHECKOUT for the independent replays.")
    for label, group in (("Regression", "regressions"), ("Improvement", "improvements")):
        for pid, what in result[group]:
            print(label, names[pid], what)
    for pid, row in result["catalog"].items():
        if row["metadata_changes"]:
            print("Metadata changed", names[pid], ", ".join(row["metadata_changes"]))
    print(len(result["regressions"]), "new regressions,", len(result["improvements"]), "improvements.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--suite", type=Path, required=True, help="Private folder containing cases.json and baseline.json"
    )
    parser.add_argument("--db", type=Path, default=Path(default_path("database")))
    parser.add_argument("--vireo", type=Path, help="Trusted Vireo checkout for optional detector replays")
    parser.add_argument("--no-write", action="store_true", help="Skip saving the latest result")
    args = parser.parse_args(argv)
    try:
        folder = args.suite.expanduser()
        result = check(folder, args.db, checkout=args.vireo)
        _summarize(result, {str(c["photo_id"]): c["filename"] for c in read(folder / "cases.json")["cases"]})
        if not args.no_write:
            path = folder / ("latest-replay.json" if args.vireo else "latest-catalog.json")
            private_json(path, result)
            print("Results saved in", path)
        return int(bool(result["regressions"]))
    except (OSError, ValueError, TypeError, KeyError, sqlite3.Error, RuntimeError, ImportError) as exc:
        print("Check incomplete.", exc, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
