"""Which photo leads a species in the whole library, before and after new picks.

A species without a highlight is led by its best-scored flagged pick, ahead of
every photo nobody flagged. Flagging an ordinary frame of a new trip can
therefore put it in front of a better older photo, on Species, in the Life
List and on published websites. Read ``leaders_of`` before the picks are saved
and ``leader_changes`` after: it names the species where that happened, with
both photos, so the reviewer can compare them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, NamedTuple

from highlights_payload import confirmed_species_names, ranked_confirmed_species

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from db import Database
    from services.service_types import JsonDict


class Leader(NamedTuple):
    """The photo that leads a species, None without one."""

    names: tuple[str, ...]
    photo: JsonDict | None


def species_on(db: Database, photo_ids: Iterable[int]) -> dict[Any, tuple[str, ...]]:
    """The confirmed species on the photos, as ``{identity: names}``, the name to show first.

    Read with the ranking's own query, so both agree on what a keyword
    stands for. A rejected photo counts: turning it into a pick can make it
    the leader.
    """
    return confirmed_species_names(
        db, db.species_curation.get_life_list_candidates(photo_ids=photo_ids, include_rejected=True))


def _leading_photo(db: Database, identity: Any, names: tuple[str, ...]) -> JsonDict | None:
    rows = [row for name in names for row in db.species_curation.get_life_list_candidates(name)]
    # Photos can carry other species too, and two species can share a name.
    buckets: dict[Any, dict[str, Any]] = ranked_confirmed_species(db, rows)
    photos = buckets.get(identity, {}).get("photos")
    if not photos:
        return None
    photo = photos[0]
    return {
        "id": photo["id"], "filename": photo["filename"], "timestamp": photo.get("timestamp"),
        "flag": photo.get("flag") or "none", "is_highlighted": bool(photo.get("is_highlighted")),
    }


def leaders_of(db: Database, species: Mapping[Any, tuple[str, ...]]) -> dict[Any, Leader]:
    """The photo that leads each species in the whole library."""
    return {identity: Leader(names, _leading_photo(db, identity, names)) for identity, names in species.items()}


def leader_changes(db: Database, before: Mapping[Any, Leader], photo_ids: Iterable[int]) -> list[JsonDict]:
    """The species whose leading photo is no longer the one in ``before``, by name.

    Call it after ``photo_ids`` were saved as picks. A pick never passes a
    highlight, so a species a highlight led is read again only when one of the
    photos holds a highlight itself: one saved before the photo was rejected
    counts again now.
    """
    highlighted = {row["photo_id"] for row in db.species_curation.get_life_list_selections()}
    revived = not highlighted.isdisjoint(photo_ids)
    changes: list[JsonDict] = []
    for identity, (names, leader) in sorted(before.items(), key=lambda item: item[1].names):
        if leader is None or (leader["is_highlighted"] and not revived):
            continue
        now = _leading_photo(db, identity, names)
        if now is not None and now["id"] != leader["id"]:
            changes.append({"species": names[0], "before": leader, "now": now})
    return changes
