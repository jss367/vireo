"""Report blinded subject comparisons by outing, keeping enriched cases separate."""
from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING

from subject_replay import evaluate

if TYPE_CHECKING:
    from services.service_types import JsonDict


def _summary(encounters: list[list[JsonDict]], references: list[JsonDict]) -> JsonDict:
    exclusions = Counter(r["excluded"] for r in references if "excluded" in r)
    labels = [r for r in references if "excluded" not in r]
    scores = evaluate(encounters, labels)
    changes = scores["changes_on_labeled"]
    return {
        "reviewed": len(references), "excluded": dict(exclusions),
        "labeled": scores["labeled"], "suggested": len(changes),
        "baseline_correct": scores["baseline_correct"], "if_first_used": scores["if_first_used"],
        "recoveries": scores["recovered"], "regressions": scores["regressions"],
        "unchanged_correctness": len(changes) - scores["recovered"] - scores["regressions"],
        "changes": changes,
    }


def report(outings: list[JsonDict], references: list[JsonDict]) -> JsonDict:
    """Run on complete sequences. A reference may never be counted in two cohorts."""
    groups = {}
    owners = {}
    for outing in outings:
        name = outing["outing"]
        if not name or name in groups:
            raise ValueError("Provide a distinct name for each outing")
        groups[name] = outing["encounters"]
        for encounter in groups[name]:
            for frame in encounter:
                if frame["id"] in owners:
                    raise ValueError("Photos cannot overlap between encounters or outings")
                owners[frame["id"]] = name
    seen = set()
    for ref in references:
        pid = ref["photo_id"]
        if pid in seen or pid not in owners or owners[pid] != ref["outing"]:
            raise ValueError("Each photo must be reviewed once in its own outing")
        seen.add(pid)
        if ref["cohort"] not in ("sample", "extra"):
            raise ValueError("Choose sample or extra")
        if "excluded" in ref and (ref["excluded"] not in ("uncertain", "no_usable_box") or "acceptable_ids" in ref):
            raise ValueError("Record either acceptable detections or a reason for exclusion")
    result = {}
    for name, encounters in groups.items():
        result[name] = {
            cohort: _summary(encounters, [r for r in references if r["outing"] == name and r["cohort"] == cohort])
            for cohort in ("sample", "extra")
        }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("outings", type=Path)
    parser.add_argument("references", type=Path)
    args = parser.parse_args()
    print(json.dumps(report(json.loads(args.outings.read_text(encoding="utf-8")),
                            json.loads(args.references.read_text(encoding="utf-8"))), indent=2))
