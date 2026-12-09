"""Fast-sequence continuity experiment: classifier flips within one burst.

The candidates set production's ``flip_continuity_*`` grouping settings, which
stop a confident species change from cutting frames that are at most
``max_gap`` seconds apart with overlapping detection boxes.

Labels never enter inference. Reference answers come from the retained
bundles, minus any photo listed in ``--exclude-labels`` (labels that were
themselves inferred from neighboring frames). Answers stored as bare common
names are mapped to taxon keys through the label-list identities given with
``--label-identities``, because a catalog without a taxa table cannot resolve
them. Partitions are the retained scopes' own; test sessions are evaluated only
with ``--evaluate-test``, after the selection is frozen.
"""

from __future__ import annotations

import argparse
import copy
import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from .algorithms import run_algorithm
from .common import code_identity, configure_repo, digest, write_json
from .label_scoring import eligible, measure, metrics
from .library import read_bundle


def candidates():
    # The baseline turns the rule off explicitly: production defaults (and any
    # manifest grouping_config written after the rule landed) enable it, so
    # leaving it unset would make the baseline match a candidate.
    specs = [{"id": "baseline", "flip": {"flip_continuity_max_gap": 0}}]
    for gap in (0.5, 1.0):
        for iou in (0.5, 0.7):
            specs.append({"id": f"flip-{gap}-{iou}",
                          "flip": {"flip_continuity_max_gap": gap, "flip_continuity_min_iou": iou}})
    return specs


def label_identities(paths):
    """Common name -> evaluation taxon key, from label-list identity files."""
    from .library import normalize

    keys = {}
    for path in paths:
        for name, identity in json.loads(Path(path).read_text()).get("label_identities", {}).items():
            if identity.get("taxon_id") and identity.get("rank") == "species":
                for alias in (name, identity.get("common_name"), identity.get("scientific_name")):
                    if alias:
                        keys["name:" + normalize(alias)] = f"inat:{identity['taxon_id']}"
    return keys


def remap(answers, keys):
    return {pid: {**a, "taxa": sorted({keys.get(t, t) for t in a["taxa"]})} for pid, a in answers.items()}


def predict(spec, photos, manifest):
    return run_algorithm("production", copy.deepcopy(photos), spec["flip"], manifest["grouping_config"])


def evaluate(scopes, partition, specs, excluded, keys):
    totals = {s["id"]: Counter() for s in specs}
    diagnostic = {s["id"]: Counter() for s in specs}
    changed = {s["id"]: [] for s in specs}
    for _, manifest, scope in scopes:
        for entry in manifest["sessions"]:
            if entry["partition"] != partition:
                continue
            bundle = read_bundle(scope, entry)
            answers = remap({pid: a for pid, a in bundle["answers"].items() if int(pid) not in excluded}, keys)
            baseline_groups = None
            for spec in specs:
                groups = predict(spec, bundle["photos"], manifest)
                totals[spec["id"]].update(measure(bundle["photos"], answers, groups))
                diagnostic[spec["id"]].update(measure(bundle["photos"], remap(bundle["answers"], keys), groups))
                memberships = [list(g.photo_ids) for g in groups]
                if spec["id"] == "baseline":
                    baseline_groups = memberships
                elif memberships != baseline_groups:
                    changed[spec["id"]].append({"session": entry["id"], "before": len(baseline_groups),
                                                "after": len(memberships)})
    # The diagnostic keeps the excluded labels. It shows how sequences that a
    # reviewer called continuous are split, but those labels are not
    # independent of continuity, so it never drives selection.
    return {sid: {"metrics": metrics(c), "diagnostic_all_labels": metrics(diagnostic[sid]),
                  "changed_sessions": changed[sid]} for sid, c in totals.items()}


def combined(a, b):
    return metrics(Counter(a["metrics"]["counts"]) + Counter(b["metrics"]["counts"]))


def run(scope_paths, output, *, excluded_path, identity_paths, evaluate_test=False):
    repo = configure_repo()
    scopes = [(p, json.loads((p / "manifest.json").read_text()), p) for p in map(Path, scope_paths)]
    excluded_doc = json.loads(Path(excluded_path).read_text())
    excluded = set(excluded_doc["photo_ids"])
    keys = label_identities(identity_paths)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    specs = candidates()
    write_json(output / "search-design.json", {
        "created_at": datetime.now(UTC).isoformat(),
        "code": code_identity(repo),
        "candidates": specs,
        "scopes": [{"path": str(p), "manifest_digest": digest(m)} for p, m, _ in scopes],
        "excluded_labels": {"path": str(Path(excluded_path).resolve()), "count": len(excluded),
                            "reason": excluded_doc.get("reason")},
        "label_identities": [{"path": str(Path(p).resolve()), "digest": digest(Path(p).read_text())}
                             for p in identity_paths],
        "selection": "Among candidates eligible on training and development (label_scoring.eligible against the "
                     "baseline), choose the lowest objective on training plus development counts; ties go to the "
                     "earlier candidate in the list. A candidate is chosen only if it beats the baseline there.",
        "test_policy": "Freeze the selection before loading test sessions; never tune on test results.",
    })
    train = evaluate(scopes, "train", specs, excluded, keys)
    development = evaluate(scopes, "development", specs, excluded, keys)
    write_json(output / "train-results.json", train)
    write_json(output / "development-results.json", development)
    pooled = {s["id"]: combined(train[s["id"]], development[s["id"]]) for s in specs}
    valid = [s for s in specs[1:]
             if eligible(train[s["id"]]["metrics"], train["baseline"]["metrics"])
             and eligible(development[s["id"]]["metrics"], development["baseline"]["metrics"])]
    valid.sort(key=lambda s: pooled[s["id"]]["objective"])
    winner = valid[0] if valid and pooled[valid[0]["id"]]["objective"] < pooled["baseline"]["objective"] else specs[0]
    frozen = {"frozen_at": datetime.now(UTC).isoformat(), "candidate": winner,
              "eligible": [s["id"] for s in valid], "pooled_objectives": {k: v["objective"] for k, v in pooled.items()},
              "test_outcomes_seen": False}
    write_json(output / "frozen-selection.json", frozen)
    summary = {"selection": frozen, "test_evaluated": evaluate_test}
    if evaluate_test:
        chosen = [specs[0]] + ([winner] if winner["id"] != "baseline" else [])
        test = evaluate(scopes, "test", chosen, excluded, keys)
        write_json(output / "test-results.json", test)
        summary["test_baseline"] = test["baseline"]["metrics"]
        summary["test_selected"] = test[winner["id"]]["metrics"]
        summary["test_passes_constraints"] = eligible(summary["test_selected"], summary["test_baseline"])
    write_json(output / "summary.json", summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", type=Path, action="append", required=True, help="Retained run with manifest.json")
    parser.add_argument("--exclude-labels", type=Path, required=True,
                        help="JSON {photo_ids, reason}: reference labels to drop before scoring")
    parser.add_argument("--label-identities", type=Path, action="append", default=[],
                        help="Label-list JSON with label_identities, to map common-name answers to taxa")
    parser.add_argument("--output", type=Path, required=True, help="New private output directory")
    parser.add_argument("--evaluate-test", action="store_true",
                        help="Evaluate the frozen candidate once on the test sessions")
    args = parser.parse_args()
    result = run(args.scope, args.output, excluded_path=args.exclude_labels, identity_paths=args.label_identities,
                 evaluate_test=args.evaluate_test)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
