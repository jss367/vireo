"""Compare advisory subject suggestions against independent labels without catalog access."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import TYPE_CHECKING

from subject_checks import inspect_subjects

if TYPE_CHECKING:
    from services.service_types import JsonDict


def evaluate(bursts: list[list[JsonDict]], labels: list[JsonDict]) -> JsonDict:
    """Exclude unlabeled photos from accuracy. Score abstentions and changes separately."""
    checks: dict[int, JsonDict] = {}
    boxes = {}
    for burst in bursts:
        for f in burst:
            ids = {r["id"] for r in f["regions"]}
            if f["id"] in boxes or len(ids) != len(f["regions"]):
                raise ValueError("Duplicate photo or region")
            boxes[f["id"]] = ids
        for check in inspect_subjects(burst):
            checks[check["photo_id"]] = check
    seen: set[int] = set()
    baseline = proposed = recovered = regressions = top_three = 0
    changed = []
    for row in labels:
        pid = row["photo_id"]
        allowed = set(row["acceptable_ids"])
        if pid not in checks or pid in seen or not allowed or not allowed <= boxes[pid]:
            raise ValueError("Use one reference per photo with available, acceptable detections")
        seen.add(pid)
        check = checks[pid]
        old = check["measured_id"]
        options = [r["detection_id"] for r in check["alternatives"]]
        new = options[0] if options else old
        baseline += old in allowed
        proposed += new in allowed
        recovered += old not in allowed and new in allowed
        regressions += old in allowed and new not in allowed
        top_three += bool(allowed.intersection(options[:3]))
        if new != old:
            changed.append({"photo_id": pid, "before": old, "candidate": new, "acceptable": new in allowed})
    return {"frames": len(checks), "labeled": len(seen), "unlabeled": len(checks) - len(seen),
            "with_alternatives": sum(bool(c["alternatives"]) for c in checks.values()),
            "baseline_correct": baseline, "if_first_used": proposed, "recovered": recovered,
            "regressions": regressions, "reference_in_first_three_alternatives": top_three,
            "changes_on_labeled": changed}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bursts", type=Path)
    parser.add_argument("labels", type=Path)
    args = parser.parse_args()
    print(json.dumps(evaluate(json.loads(args.bursts.read_text(encoding="utf-8")),
                              json.loads(args.labels.read_text(encoding="utf-8"))), indent=2))
