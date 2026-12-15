"""Optimistic concurrency for one explicitly previewed automatic-frame repair."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field

from analysis_moves import observe
from frame_identity import source_generation


def revisions(db, ids):
    """Include the actual boxes, choices and reviews, including other workspaces."""
    grouped = {pid: [] for pid in ids}
    for row in db.model_runs.repair_inputs(grouped):
        grouped[row["photo_id"]].append(dict(row))
    for row in sorted(db.model_runs.reviewed_predictions(grouped), key=lambda r: tuple(r)):
        grouped[row["photo_id"]].append(dict(row))
    return {str(pid): hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
            for pid, rows in grouped.items()}


def partition(db, ids, body):
    """Called only after workspace authorization of every requested photo."""
    failures = body.get("repair_frames")
    if (not isinstance(failures, dict) or not ids or set(failures) != {str(pid) for pid in ids}
            or any(not isinstance(v, str) or len(v) != 64 for v in failures.values())
            or not body.get("photo_ids") or body.get("reclassify") is not True
            or body.get("skip_regroup") is not True or body.get("skip_classify")
            or not isinstance(body.get("include_reviewed", False), bool)):
        raise ValueError("Frame repair requires the failed photo IDs and generations, Re-classify and no grouping")
    reviewed = {row["photo_id"] for row in db.model_runs.reviewed_predictions(ids)}
    excluded = sorted(reviewed) if not body.get("include_reviewed") else []
    return {"reviewed_photo_ids": sorted(reviewed), "excluded_photo_ids": excluded,
            "excluded_count": len(excluded), "photo_ids": sorted(set(ids) - set(excluded))}


@dataclass
class Repair:
    expected: dict[str, str]
    frames: dict[str, str]
    skipped: dict[str, str] = field(default_factory=dict)
    detected: set[int] = field(default_factory=set)

    def detect(self, run, photo):
        """Reproduce a failed automatic prompt before permitting any replacement."""
        import os

        from analysis_moves import reading
        from detection_id import AutomaticFrameError, detection_prompt_runtime
        from masking import require_original_reviewer_frame

        pid = photo["id"]
        path = os.path.join(run.folders[photo["folder_id"]], photo["filename"])
        if not self.source_matches(pid, path):
            return
        try:
            with reading(run.db, pid, path, verify=True):
                for row in run.db.model_runs.repair_inputs([pid]):
                    if row["detector_model"] != "megadetector-v6" or row["subject_verdict"]:
                        continue
                    try:
                        require_original_reviewer_frame(path, detection_prompt_runtime(dict(row)),
                                                        detector_model=row["detector_model"])
                    except AutomaticFrameError as exc:
                        if exc.generation == self.frames[str(pid)]:
                            run.detect_photo(photo)
                            return
                self.skipped[str(pid)] = "no_confirmed_frame_failure"
        except (OSError, ValueError):
            self.skipped[str(pid)] = "original_needs_inspection"

    def source_matches(self, pid, path):
        try:
            if source_generation(observe(path)) == self.frames.get(str(pid)):
                return True
            self.skipped[str(pid)] = "original_changed"
        except OSError:
            self.skipped[str(pid)] = "source_unavailable"
        return False

    def allowed(self, db, ids):
        """Compare under the writer lock. Never adopt a concurrent edit as our own."""
        db.hold_writer_lock()
        current = revisions(db, ids)
        allowed = []
        for pid in ids:
            key = str(pid)
            if current[key] != self.expected.get(key):
                self.skipped[key] = "review_or_subject_changed"
            if key not in self.skipped:
                allowed.append(pid)
        return allowed

    def advance(self, db, ids):
        self.expected.update(revisions(db, ids))
