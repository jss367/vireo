"""Optional replays of frozen classifier outputs and neighboring flight detections."""

import json
import sqlite3
import sys
from contextlib import closing, contextmanager
from importlib import import_module
from pathlib import Path

from vireo.clipped_subjects import iou
from vireo.repositories import regression_data as data
from vireo.review_client import check as require


@contextmanager
def _models(checkout):
    """Only an explicit source checkout supplies the detector being evaluated."""
    source = checkout / "vireo"
    if not (source / "neighbor_search.py").is_file():
        raise ValueError("Choose a Vireo checkout with neighboring-frame detection")
    names = (
        "repositories.repeated_background",
        "repositories.subject_order",
        "species_memberships",
        "neighbor_search",
        "detector",
    )
    original_path = sys.path.copy()
    sys.path[:0] = [str(source), str(checkout)]
    try:
        modules = [import_module(name) for name in names]
        for module in modules:
            if not Path(module.__file__).resolve().is_relative_to(source):
                raise RuntimeError("Run the replay in a fresh Python process for the selected checkout")
        yield modules
    finally:
        sys.path[:] = original_path


def _background(tables, spec, models, *, context):
    repeated, order, species, _, _ = models
    cases = {c["photo_id"]: c for c in spec["cases"]}
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        targets = data.load_frozen(db, tables, context=context)
        subjects = {pid: [] for pid in targets}
        for row in data.ranked_predictions(db, order.subject_rank_sql("d")):
            if row["photo_id"] in subjects:
                subjects[row["photo_id"]].append(dict(row))
        before = {
            pid: {s["detection_id"] for s in species.bucket_opening_subjects(group)} for pid, group in subjects.items()
        }
        repeated.mark_conflicts(db, spec["workspace_id"], 0.2, subjects)
        results = {}
        for pid, group in subjects.items():
            case = cases[pid]
            did = targets[pid]
            matches = [s for s in group if s["detection_id"] == did]
            require(
                did == case["background"]["original_detection"] and len(matches) == 1,
                f"Missing or ambiguous frozen prediction for {pid}",
            )
            target = matches[0]
            eligible = species.bucket_opening_subjects(group)
            # The version-one file format calls the retained bird check "sandpiper".
            results[str(pid)] = dict(
                original_guess=target["species"],
                rank=target["subject_rank"],
                initially_eligible=did in before[pid],
                filtered=target not in eligible,
                conflicts=target.get("conflicting_labels", []),
                sandpiper=any(s["species"] in case["label"] and s["detection_id"] != did for s in eligible),
            )
        return results


def _flight(frozen, spec, expected, models):
    _, _, _, search, detector = models
    cases = {str(c["photo_id"]): c for c in spec["cases"]}
    photos = frozen["photos"]
    dets = {int(k): v for k, v in frozen["dets"].items()}
    require(set(expected) <= {str(p["id"]) for p in photos} <= cases.keys(), "Flight fixture membership changed")
    results = {pid: dict(recovered=False, best_iou=0, boxes=[]) for pid in expected}
    for photo, window in search.search_windows(photos, dets, 0.2, 2):
        pid = str(photo["id"])
        require(pid in expected, "Unexpected recovery attempt on a control frame")
        require(photo["filename"] == cases[pid]["filename"], "Flight fixture filename changed")
        path = Path(photo["path"]) / photo["filename"]
        if not path.is_file():
            raise FileNotFoundError(path)
        proposals = detector.detect_near_neighbors(str(path), window)
        if proposals is None:
            raise RuntimeError(f"Unable to read {photo['filename']}")
        regions = [r["box"] for r in proposals if r["category"] == "animal"]
        target = dict(zip("xywh", cases[pid]["bird"], strict=True))
        score = max((iou(target, region) for region in regions), default=0)
        results[pid] = dict(
            recovered=len(regions) == 1 and score >= spec["min_iou"],
            best_iou=round(score, 4),
            boxes=[[float(r[k]) for k in "xywh"] for r in regions],
        )
    return results


def replay(folder, spec, baseline, checkout):
    with _models(checkout) as models:
        tables = json.loads((folder / "shoreline.json").read_text(encoding="utf-8"))
        flight = json.loads((folder / "flight.json").read_text(encoding="utf-8"))
        return dict(
            shoreline=_background(tables, spec, models, context=True),
            isolated=_background(tables, spec, models, context=False),
            flight=_flight(flight, spec, baseline["flight"], models),
        )
