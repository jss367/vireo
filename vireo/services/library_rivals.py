"""The library's strongest photos of a species that a "best photo" was not compared with.

A highlight leads its species everywhere: ahead of every photo that is not a
highlight, on every page and on published websites. A reviewer who compared
the frames of one trip can therefore put an ordinary photo in front of years
of better ones. ``uncompared`` names the photos such a reviewer still has to
look at, so the choose route can refuse until they have.

The list is short and does not depend on which photo is proposed, so comparing
it once settles the species: the leading photo of each of the best-ranked days,
and the photos where the animal fills the most pixels. The second group is
there because the ranking favors measured detail, which can pass over a close,
well-posed frame.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from highlights_payload import confirmed_species_choices, ranked_confirmed_species

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping

    from db import Database
    from services.service_types import JsonDict

#: Days whose leading photo is compared.
RANKED_DAYS = 5
#: Further days compared because the animal is large in the frame.
CLOSE_DAYS = 3


def _day(photo: JsonDict) -> object:
    return (photo.get("timestamp") or "")[:10] or photo["id"]


def _first_per_day(photos: Iterable[JsonDict], used: set[object], count: int) -> Iterator[JsonDict]:
    for photo in photos:
        if count <= 0:
            return
        day = _day(photo)
        if day not in used:
            used.add(day)
            count -= 1
            yield photo


def _shortlist(photos: list[JsonDict], pixels: Mapping[int, float]) -> list[tuple[JsonDict, str]]:
    shown = [p for p in photos if p.get("species_presence", "subject") == "subject"]
    used: set[object] = set()
    ranked = list(_first_per_day(shown, used, RANKED_DAYS))
    close = sorted((p for p in shown if pixels.get(p["id"])), key=lambda p: (-pixels[p["id"]], p["id"]))
    return [
        *((p, "highlight" if p.get("is_highlighted") else "pick" if p.get("flag") == "flagged" else "score")
          for p in ranked),
        *((p, "large in the frame") for p in _first_per_day(close, used, CLOSE_DAYS)),
    ]


def uncompared(db: Database, species: str, photo_id: int, over: Iterable[int]) -> list[JsonDict]:
    """The library's leading photos of ``species`` that ``photo_id`` was not chosen over.

    ``over`` names the photos the new choice beats. Photos an earlier choice
    already put behind ``photo_id`` count as compared, by the same reading of
    those choices that ranks the species. Empty when nothing is left to look
    at, including when these are the species' only photos.
    """
    canonical = db.keyword_taxa.resolve_species_display(species)
    rows = db.species_curation.get_life_list_candidates(canonical)
    buckets: dict[Any, dict[str, Any]] = ranked_confirmed_species(db, rows)
    if not buckets:
        return []
    # A keyword linked to one taxon and sourced from another can leave the
    # photo out of its species' list. It still has to face that list.
    key = max(buckets, key=lambda k: (
        any(p["id"] == photo_id for p in buckets[k]["photos"]), len(buckets[k]["photos"])))
    earlier, through = confirmed_species_choices(db, {key: buckets[key]})[key]
    # The animal's share of the frame in original pixels, 0 when unmeasured.
    pixels = {r["id"]: (r["subject_size"] or 0) * (r["width"] or 0) * (r["height"] or 0) for r in rows}
    compared = {photo_id, *over}
    return [
        {
            "id": photo["id"], "filename": photo["filename"], "timestamp": photo.get("timestamp"),
            "flag": photo.get("flag") or "none", "is_highlighted": bool(photo.get("is_highlighted")),
            "why": why,
        }
        for photo, why in _shortlist(buckets[key]["photos"], pixels)
        if photo["id"] not in compared and not earlier.beats(photo_id, photo["id"], through)
    ]
