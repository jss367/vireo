"""Species stored under more than one name, and the name iNaturalist uses.

Old imports, hand-typed tags and accepted suggestions can leave one species
under "Common kestrel" and "Eurasian kestrel", or "Vermilion" and "Vermillion
flycatcher". Each name then holds only some of the photos. ``review`` proposes
one merge per species, into the name iNaturalist shows today: Vireo's own
taxonomy lists every English name a species has without saying which one
iNaturalist prefers.

A name iNaturalist gives a subspecies ("Audubon's warbler") links to the
species too, because the taxonomy has no subspecies. So does a scientific name
with a part after the species ("Setophaga coronata auduboni"). Each says more
than the species' name does, so it is kept.
"""

from __future__ import annotations

from collections import defaultdict
from difflib import SequenceMatcher
from typing import TYPE_CHECKING

from inat import current_species_names
from repositories.keyword_taxa import apply_species_case_convention

if TYPE_CHECKING:
    from collections.abc import Iterable

    from db import Database
    from services.service_types import JsonDict

#: How alike a name must be to one iNaturalist lists to read as a misspelling of it.
MISSPELLED = 0.85


def _letters(name: str) -> str:
    """The name without case, punctuation, or the gray/grey spelling."""
    return "".join(c for c in name.casefold() if c.isalnum()).replace("grey", "gray")


def _listed(name: str, known: Iterable[str]) -> bool:
    """Whether the name is one of ``known``, or a likely misspelling of one."""
    mine = _letters(name)
    return any(mine == other or SequenceMatcher(None, mine, other).ratio() >= MISSPELLED for other in known)


def _is_finer(name: str, scientific: str, subspecies: set[str]) -> bool:
    """Whether the name is for something within the species, such as a subspecies."""
    return _letters(name) in subspecies or name.casefold().startswith(f"{scientific.casefold()} ")


def _member(row: JsonDict) -> JsonDict:
    return {"id": row["id"], "name": row["name"], "photo_count": row["photo_count"]}


def review(db: Database, *, library: bool = False) -> JsonDict:
    """The merges to offer, and the names left alone.

    ``merges`` holds one entry per species, the most photos first. ``target_id``
    is the keyword with the most photos, ``name`` what the merged keyword is
    called, in the catalog's own capitalization. ``unfamiliar`` lists the names
    that are not on record for the species: such a keyword may be linked to it
    by mistake, like a dog named Maggie linked to the magpie. ``kept`` lists the
    subspecies names.
    """
    species: dict[int, list[JsonDict]] = defaultdict(list)
    for row in db.keyword_merges.names_of_shared_species(db.catalog_key, library=library):
        species[row["taxon_id"]].append(dict(row))
    if not species:
        return {"merges": [], "kept": []}
    current, subspecies = current_species_names(rows[0]["inat_id"] for rows in species.values())
    on_record: dict[int, set[str]] = defaultdict(set)
    for taxon_id, name in db.keyword_merges.common_names(species):
        on_record[taxon_id].add(_letters(name))
    convention = db.keyword_taxa.species_case_convention()

    merges: list[JsonDict] = []
    kept: list[JsonDict] = []
    for taxon_id, rows in species.items():
        inat_id = rows[0]["inat_id"]
        name = current.get(inat_id) or rows[0]["common_name"] or rows[0]["name"]
        scientific = rows[0]["scientific_name"]
        below = {_letters(n) for n in subspecies.get(inat_id, ())} - {_letters(name)}
        finer = {row["id"] for row in rows if _is_finer(row["name"], scientific, below)}
        kept += [{**_member(row), "species": name} for row in rows if row["id"] in finer]
        same = [row for row in rows if row["id"] not in finer]
        if len(same) < 2:
            continue
        known = on_record[taxon_id] | {_letters(name), _letters(scientific)}
        merges.append({
            "scientific_name": scientific,
            "name": apply_species_case_convention(name, convention),
            "target_id": same[0]["id"], "keywords": [_member(row) for row in same],
            "unfamiliar": [row["name"] for row in same if not _listed(row["name"], known)],
        })
    merges.sort(key=lambda m: -sum(k["photo_count"] for k in m["keywords"]))
    return {"merges": merges, "kept": kept}
