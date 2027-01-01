"""Bounded diagnostics persisted inside the existing job-history result.

Counts cover every observed outcome; samples are explicitly incomplete above
the cap. An absent outcome is never evidence that a stage ran successfully.
"""

from typing import Any


class StageOutcomes:
    SAMPLE_LIMIT = 20

    def __init__(self) -> None:
        self.counts: dict[str, int] = {}
        self.samples: dict[str, list[dict[str, Any]]] = {}
        self.settings: dict[str, Any] = {}
        self.stage_error: str | None = None

    def record(self, photo_id: int, reason: str, error: Exception | None = None) -> None:
        self.counts[reason] = self.counts.get(reason, 0) + 1
        samples = self.samples.setdefault(reason, [])
        if len(samples) < self.SAMPLE_LIMIT:
            sample: dict[str, Any] = {"photo_id": photo_id}
            if error is not None:
                sample["error"] = f"{type(error).__name__}: {error}"[:1000]
            samples.append(sample)

    def as_dict(self) -> dict[str, Any]:
        return {
            "counts": self.counts,
            "samples": self.samples,
            "sample_limit_per_outcome": self.SAMPLE_LIMIT,
            "samples_truncated": any(
                count > self.SAMPLE_LIMIT for count in self.counts.values()
            ),
            "settings": self.settings,
            "stage_error": self.stage_error,
        }


class PhotoIssues:
    """Group per-photo failures for live steps and history without growing every poll."""

    def __init__(self) -> None:
        self.groups: dict[str, dict[str, Any]] = {}
        self.count = 0

    def record(self, cause: str, message: str, photo_id: int, filename: str) -> None:
        group = self.groups.setdefault(cause, {
            "count": 0, "message": message[:500], "photo_ids": [], "filenames": [],
        })
        group["count"] += 1
        self.count += 1
        if len(group["photo_ids"]) < 100:
            group["photo_ids"].append(photo_id)
        if len(group["filenames"]) < 3:
            group["filenames"].append(filename)

    def snapshot(self) -> list[dict[str, Any]]:
        # The runner publishes this past the worker lock, while the next
        # photo may already be adding to the same cause.
        return [
            {**group, "photo_ids": group["photo_ids"][:], "filenames": group["filenames"][:]}
            for group in self.groups.values()
        ]
