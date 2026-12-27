"""Review optional encounter selections and edit proposals before a Library export."""
from __future__ import annotations

from typing import TYPE_CHECKING

from publication import Publication, resolve_preview, saved_preview

if TYPE_CHECKING:
    from collections.abc import Callable

    from db import Database
    from services.service_types import JsonDict


def _groups(cache_dir: str, db: Database, ids: list[int]) -> list[list[int]]:
    from pipeline import load_results_raw

    data = load_results_raw(cache_dir, db.catalog_key, quarantine=False) or {}
    remaining = set(ids)
    groups = []
    for encounter in data.get("encounters", []):
        group = [pid for pid in encounter["photo_ids"] if pid in remaining]
        if group:
            groups.append(group)
            remaining.difference_update(group)
    groups.extend([pid] for pid in ids if pid in remaining)
    return groups


def prepare(
    db: Database, media: str, cache_dir: str, ids: list[int], best: bool, checkpoint: Callable[[], None],
    progress: Callable[[int, int, int, str], None], *, species: bool = False,
) -> JsonDict:
    """Keep all frames on ties or insufficient evidence, including ungrouped photos."""
    run = Publication(db, media, db.effective_config(), checkpoint=checkpoint, progress=progress)
    run.candidate_total = len(ids)
    groups = [] if species else _groups(cache_dir, db, ids) if best else [[pid] for pid in ids]
    rows = db.photos.review_rows(ids)
    saved = db.edits.get_photo_recipes(ids)
    if len(rows) != len(ids):
        raise ValueError("The selection changed. Preview the export again.")
    chosen: set[int] = set()
    if species:
        from highlights_payload import build_life_list_payload
        from publication import WebsiteSubjects

        # The legacy Life List also carries genus, family and unlinked
        # identifications. Match the confirmed-species checklist used for albums.
        life = build_life_list_payload(db, photos_per_species=None, include_lineage=True)
        entries = [entry for entry in life["species"] if entry["taxon_rank"] == "species"]
        run.candidate_total = sum(len(entry["photos"]) for entry in entries)
        subjects = WebsiteSubjects(db, checkpoint)
        for entry in entries:
            checkpoint()
            winners = run.choose(entry, limit=1, life=True, subjects=subjects)
            if winners:
                chosen.add(winners[0]["id"])
        if not chosen or not chosen.issubset(ids):
            raise ValueError("No confirmed species could be prepared. Check the selection and species in Highlights.")
    for group in groups:
        checkpoint()
        if len(group) > 1:
            photos = [dict(rows[pid], edit_recipe=saved.get(pid)) for pid in group]
            # A frame that could not be measured was never compared, so keep them all.
            unmeasured = run.unmeasured.total()
            winners = run.choose({"photos": photos})
            if winners and run.unreliable.isdisjoint(group) and run.unmeasured.total() == unmeasured:
                chosen.add(winners[0]["id"])
            else:
                chosen.update(group)
        else:
            pid = group[0]
            chosen.add(pid)
            if pid not in saved:
                try:
                    run.explicit(pid)
                except (ValueError, OSError):
                    run.review.append(f"{rows[pid]['filename']} — keeping the original")
    run.validate(chosen.intersection(run.versions))
    edits = run.overrides(chosen)
    return {"ok": True, "selected": {str(pid): run.preview(pid) if pid in edits else saved_preview(db, pid)
                                    for pid in ids if pid in chosen},
            "automatic": len(edits), "skipped": len(ids) - len(chosen), "review": run.review[:20]}


def restrict(body: JsonDict) -> None:
    """A review can only narrow its own manifest. The approved digest also covers the edit tokens."""
    if "prepared_views" not in body:
        return
    selected = body["prepared_views"]
    ids = body["photo_ids"]
    if (not isinstance(selected, dict) or not selected or not set(selected) <= {str(pid) for pid in ids}
            or "version_id" in body):
        raise ValueError("Review the selected photos again.")
    body["photo_ids"] = [pid for pid in ids if str(pid) in selected]


def overrides(db: Database, body: JsonDict, media: str) -> JsonDict:
    if "prepared_views" not in body:
        return {}
    if "library_manifest" not in body:
        raise ValueError("Preview this selection in the Library first.")
    recipes = {int(pid): resolve_preview(db, int(pid), token, media)
               for pid, token in body["prepared_views"].items() if token is not None}
    edits = {pid: recipe for pid, recipe in recipes.items() if recipe is not None}
    return {"recipe_overrides": edits, "automatic_ids": list(edits)}
