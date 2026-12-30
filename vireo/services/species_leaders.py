"""Which photo leads a species in the whole library, before and after new picks.

A species without a highlight is led by its best-scored flagged pick, ahead of
every photo nobody flagged. Flagging an ordinary frame of a new trip can
therefore put it in front of a better older photo, on Species, in the Life
List and on published websites. Read ``leaders_of`` before the picks are saved
and ``leader_changes`` after: it names the species where that happened, with
both photos, so the reviewer can compare them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from highlights_payload import ranked_confirmed_species

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from db import Database
    from services.service_types import JsonDict


def species_on(db: Database, photo_ids: Iterable[int]) -> list[str]:
    """The confirmed species on the photos, each once, by name.

    A rejected photo counts: turning it into a pick can make it the leader.
    """
    curation = db.species_curation
    return sorted({
        db.keyword_taxa.resolve_species_display(name)
        for photo_id in photo_ids
        for name in curation.get_photo_life_list_species(photo_id, include_rejected=True)
    })


def _leader(db: Database, species: str) -> JsonDict | None:
    rows = db.species_curation.get_life_list_candidates(species)
    buckets: dict[Any, dict[str, Any]] = ranked_confirmed_species(db, rows)
    if not buckets:
        return None
    # A photo tagged with two species brings the other one along; the species
    # asked for is the one holding every row's photo.
    photos = max(buckets.values(), key=lambda entry: len(entry["photos"]))["photos"]
    if not photos:
        return None
    photo = photos[0]
    return {
        "id": photo["id"], "filename": photo["filename"], "timestamp": photo.get("timestamp"),
        "flag": photo.get("flag") or "none", "is_highlighted": bool(photo.get("is_highlighted")),
    }


def leaders_of(db: Database, species: Iterable[str]) -> dict[str, JsonDict | None]:
    """The photo that leads each species in the whole library, None without one."""
    return {name: _leader(db, name) for name in species}


def leader_changes(db: Database, before: Mapping[str, JsonDict | None]) -> list[JsonDict]:
    """The species whose leading photo is no longer the one in ``before``.

    Call it after new picks were saved. A pick never passes a highlight, so a
    species a highlight led is not read again.
    """
    open_to_picks = {name: leader for name, leader in before.items() if leader and not leader["is_highlighted"]}
    after = leaders_of(db, open_to_picks)
    return [
        {"species": name, "before": leader, "now": now}
        for name, leader in open_to_picks.items()
        if (now := after[name]) is not None and now["id"] != leader["id"]
    ]
