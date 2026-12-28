"""Curate local regression examples with an existing vireo.review_client.Review."""

from contextlib import nullcontext
from datetime import datetime
from pathlib import Path

from filelock import FileLock

from vireo.regression_check import (
    compare,
    read,
    read_catalog,
    require,
    score_photo,
    snapshot,
    static_ids,
    validate_suite,
    validate_target,
)
from vireo.repositories import regression_data as data
from vireo.review_client import private_json

CANDIDATES = "Regression test candidates"


def _journal(run):
    path = run.folder.parent / "regression-candidates.json"
    record = read(path) if path.exists() else dict(run=run.key, cases=[])
    require(record["run"] == run.key, "Candidate journal belongs to another review")
    return path, record


def record_candidate(run, photo_id, **evidence):
    """Checkpoint one reviewed photo. Later calls may add verification to its original evidence."""
    path, record = _journal(run)
    require(type(photo_id) is int and photo_id in run.ids, "Outside the original import")
    digest = run.expected[photo_id].get("file_hash")
    require(digest, "Missing original file hash")
    entries = record["cases"]
    entry = next((e for e in entries if e["photo_id"] == photo_id), None)
    if entry is None:
        entry = dict(photo_id=photo_id, file_hash=digest, promote=False)
        entries.append(entry)
    require(entry["file_hash"] == digest and "file_hash" not in evidence, "Photo identity changed")
    if "observed" in entry and "observed" in evidence:
        require(entry["observed"] == evidence["observed"], "Preserve the original observation")
    entry.update(evidence)
    private_json(path, record)


def _collection(api, rows, name):
    matches = [r for r in rows if r["name"].strip().casefold() == name.casefold()]
    if not matches:
        return None, set()
    require(len(matches) == 1, f"Ambiguous collection name {name}")
    row = matches[0]
    require(
        row["name"] == name and row.get("can_add_photos") and not row.get("has_visual") and not row.get("count_error"),
        f"Expected a dedicated static collection for {name}",
    )
    ids = static_ids(row)
    require(ids == set(api.scope(row["id"])), f"Unresolved members in {name}")
    return row["id"], ids


def _append(api, cid, current, additions):
    if not additions:
        return cid
    ids = sorted(additions)
    api.active()
    if cid is None:
        body = {"name": CANDIDATES, "rules": [{"field": "photo_ids", "value": ids}]}
        cid = api.request("/api/collections", body)["id"]
    else:
        require(set(api.scope(cid)) == current, "Collection changed before append")
        api.request(f"/api/collections/{cid}/add-photos", {"photo_ids": ids})
    require(set(api.scope(cid)) == current | additions, "Verify collection membership before resuming")
    return cid


def _reviewed_photos(run, entries):
    ids = [e["photo_id"] for e in entries]
    if not ids:
        return {}
    require(
        all(type(i) is int and i > 0 for i in ids) and len(set(ids)) == len(ids),
        "Consolidate each photo's evidence into one record",
    )
    require(set(ids) <= set(run.ids) & set(run.api.scope(run.collection)), "Outside the original import")
    photos, missing, _ = run.api.photos(ids)
    require(not missing, "Candidate photos are unavailable")
    for e in entries:
        pid = e["photo_id"]
        digest = photos[pid].get("file_hash")
        require(
            digest and digest == e["file_hash"] == run.expected[pid].get("file_hash"),
            f"Missing or changed photo identity for {pid}",
        )
        require(type(e.get("promote")) is bool, f"Decide candidate status for {pid}")
        required = ["group", "observed", "expected", "evidence", "source"]
        if e["promote"]:
            required.append("verified_by")
            validate_target(e)
        require(all(isinstance(e.get(k), str) and e[k].strip() for k in required), f"Missing evidence for {pid}")
    return photos


def _plan(db, run, entries, spec, existing, photos):
    prior = {digest: pid for pid, digest in data.hashes(db, existing).items()}
    seen = {c["file_hash"] for c in spec["cases"]}
    candidates, cases, duplicates = set(), [], []
    # Prefer a verified test if two IDs refer to the same file.
    for entry in sorted(entries, key=lambda e: not e["promote"]):
        pid, digest = entry["photo_id"], entry["file_hash"]
        if digest in seen:
            duplicates.append(pid)
            continue
        seen.add(digest)
        if prior.get(digest, pid) != pid:
            # A previous candidate may now have sufficient evidence to become a test.
            duplicates.append(pid)
        else:
            candidates.add(pid)
        if entry["promote"]:
            p = photos[pid]
            cases.append(
                dict(
                    entry,
                    filename=p["filename"],
                    flag=p["flag"],
                    rating=p["rating"],
                    label=[a["display_name"] for a in p["species_assignments"]],
                    keywords=data.keywords(db, pid),
                    note=entry["expected"],
                    review=run.key,
                )
            )
    return candidates, cases, sorted(duplicates)


def _prepare(run, record, current, saved, pending):
    original = pending["original"] if pending else current
    baseline = pending["baseline"] if pending else saved
    validate_suite(original, baseline)
    api = run.api
    require(original["workspace_id"] == api.workspace and original["name"] != CANDIDATES, "Wrong library or suite")
    rows = api.request("/api/collections")
    cid, existing = _collection(api, rows, CANDIDATES)
    tid, members = _collection(api, rows, original["name"])
    require(tid == original["collection_id"] and run.collection not in (cid, tid), "Unexpected collection identity")
    photos = _reviewed_photos(run, record["cases"])
    with snapshot(Path(api.catalog)) as db:
        candidates, cases, duplicates = _plan(db, run, record["cases"], original, existing, photos)
        promote = {c["photo_id"] for c in cases}
        old = {c["photo_id"] for c in original["cases"]}
        updated = dict(original, cases=original["cases"] + cases)
        require(members == old or (pending and members == old | promote), "Unexpected test membership")
        if pending:
            require(
                pending["updated"] == updated
                and current in (original, updated)
                and saved in (baseline, pending["extended"]),
                "Staged results have changed",
            )
        scores = read_catalog(db, original if members == old else updated)
        # Preview additions against the same snapshot without editing any collection.
        for case in cases:
            scores[str(case["photo_id"])] = score_photo(db, updated, case)
        extra = {pid: score for pid, score in scores.items() if pid not in baseline["catalog"]}
        extended = pending["extended"] if pending else dict(baseline, catalog={**baseline["catalog"], **extra})
    losses, gains = compare({"catalog": extended["catalog"]}, {"catalog": scores})
    report = dict(
        new_candidates=sorted(candidates - existing),
        promotions=sorted(promote),
        existing_candidates=sorted(candidates & existing),
        duplicates=duplicates,
        regressions=losses,
        improvements=gains,
        manual=[c["photo_id"] for c in cases if c.get("manual")],
        candidate_collection=cid,
        test_collection=tid,
        applied=False,
    )
    stage = dict(record=record, original=original, baseline=baseline, updated=updated, extended=extended)
    return report, stage, existing, members


def _verify(api, spec, baseline):
    api.active()
    validate_suite(spec, baseline)
    with snapshot(Path(api.catalog)) as db:
        scores = read_catalog(db, spec)
    return compare({"catalog": baseline["catalog"]}, {"catalog": scores})


def sync(run, *, folder, apply=False):
    """Preview by default. Apply only the current review, with resumable publication."""
    folder = Path(folder).expanduser()
    lock = FileLock(folder / ".regression.lock", timeout=0) if apply else nullcontext()
    with lock:
        journal, record = _journal(run)
        api = run.api
        api.active()
        pending_path = folder / ".pending-promotion.json"
        spec_path, base_path = folder / "cases.json", folder / "baseline.json"
        current, saved = read(spec_path), read(base_path)
        pending = read(pending_path) if pending_path.exists() else None
        if pending:
            require(pending["record"] == record, "Finish the pending review with its original evidence first")
        report, stage, existing, members = _prepare(run, record, current, saved, pending)
        api.active()
        if not apply:
            return report

        stamp = datetime.now().astimezone().isoformat(timespec="microseconds").replace(":", "-")
        receipt = folder / "reviews" / run.key / stamp
        if not journal.exists():
            private_json(journal, record)
        require(read(journal) == record, "Review evidence changed during save")
        private_json(receipt / "candidates.json", record)
        promote = set(report["promotions"])
        if promote and not pending:
            private_json(receipt / "previous-cases.json", current)
            private_json(receipt / "previous-baseline.json", saved)
            private_json(pending_path, stage)
        report["candidate_collection"] = _append(
            api, report["candidate_collection"], existing, set(report["new_candidates"])
        )
        if promote:
            _append(api, report["test_collection"], members, promote - members)
            _verify(api, stage["updated"], stage["extended"])
            require(read(spec_path) == current and read(base_path) == saved, "Suite changed during save")
            private_json(spec_path, stage["updated"])
            private_json(base_path, stage["extended"])
        spec, baseline = read(spec_path), read(base_path)
        require(spec == stage["updated"] and baseline == stage["extended"], "Verify suite files")
        losses, gains = _verify(api, spec, baseline)
        report.update(applied=True, regressions=losses, improvements=gains)
        private_json(receipt / "result.json", report)
        if promote:
            pending_path.unlink()
        return report
