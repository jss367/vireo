"""Prepare the species shown in an iNaturalist comparison, without submitting."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from app_paths import media_root
from highlights_payload import build_life_list_payload
from job_contract import progress_event
from publication import Publication
from resource_ledger import ResourceWaitCancelled

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict

log = logging.getLogger(__name__)


def prepare_all(
    db: Database, trip: JsonDict, rows: list[JsonDict], cache_dir: str,
    checkpoint: Callable[[], None], report: Callable[[JsonDict], None],
) -> JsonDict:
    """Resolve the filtered trip once, then commit each comparison independently."""
    total = len(rows)
    checkpoint()
    report(progress_event("Finding photos for iNaturalist", 0, total, unit="species"))
    payload = build_life_list_payload(
        db, photos_per_species=None, trip={**trip, "taxon_ids": [row["taxon_id"] for row in rows]},
    )
    entries = {entry["taxon_id"]: entry for entry in payload["species"]
               if entry["taxon_rank"] == "species" and entry["inat_id"]}
    settings = db.effective_config()
    root = media_root(cache_dir)
    phase = "Preparing photos for iNaturalist"
    ready = review = failed = 0
    errors = []

    def progress(checked: int, skipped: int, count: int, _filename: str) -> None:
        report(progress_event(phase, index, total, name, unit="species", ready=ready,
                              photos_checked=checked, photos_skipped=skipped, photo_count=count,
                              taxon_id=None, recommendation=None))

    for index, row in enumerate(rows):
        checkpoint()
        name = row["species"]
        entry = entries.get(row["taxon_id"])
        saved = None
        try:
            if (not entry or entry["species"] != name or
                    not any(photo["id"] == row["photo_id"] for photo in entry["photos"])):
                raise ValueError("The trip list changed. Refresh it and try again.")
            run = Publication(db, root, settings, cache_dir=cache_dir, checkpoint=checkpoint, progress=progress)
            cache = run.prepared
            assert cache is not None
            saved = cache.status(entry, entry["photos"])
            if not saved or saved["state"] != "ready":
                run.prepare_recommendation(entry, life=True)
                saved = cache.status(entry, entry["photos"])
            if not saved or saved["state"] not in ("ready", "review"):
                raise ValueError("Could not save the comparison. Check the photos and try again.")
            if saved["state"] == "ready":
                ready += 1
            else:
                review += 1
        except (ResourceWaitCancelled, InterruptedError):
            raise
        except (OSError, ValueError, RuntimeError) as exc:
            log.warning("Could not prepare %s for iNaturalist", name, exc_info=True)
            failed += 1
            if len(errors) < 20:
                errors.append(f"{name} — {exc}")
        report(progress_event(phase, index + 1, total, unit="species", ready=ready,
                              photos_checked=None, photos_skipped=None, photo_count=None,
                              taxon_id=row["taxon_id"], recommendation=saved))
    summary = f"iNaturalist · {ready:,} ready · Needs review ({review:,}) · {failed:,} failed"
    return {"ok": not failed, "ready": ready, "needs_review": review, "failed": failed,
            "errors": errors, "errors_total": failed, "summary": summary}
