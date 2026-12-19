"""Whether a predicted species is on iNaturalist's list for a photo's grid cell.

The pure part of the nearby-species check: which taxon group a class and
kingdom belong to (``place``), the names a prediction's taxon is looked up by
when its stored ranks say nothing (``lineage_names``), how a prediction is
matched to an entry of a stored list (``Checklist.find``), and the sentences
shown to the user. It reads no catalog and makes no request;
``services.species_locations`` does both.

A result is context, never a verdict. ``not_recorded_nearby`` says the
species is absent from one list fetched on one date, and its sentence says
that this does not rule the species out. Nothing here orders, hides or
accepts a prediction.

A prediction is matched by iNaturalist taxon id first, then by scientific
name. Two names are the same taxon when ``scientific_name_synonyms.json``
gives them the same current name, whichever side has the older one (two
classifiers call Brandt's Cormorant ``Phalacrocorax penicillatus`` and
``Urile penicillatus``). A subspecies is read against its species, which is
what the list holds, compared the same way. A hybrid or a genus that is not on
the list is ``unknown``: its absence from a list of species says nothing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from bundled_data import load_bundled_json
from location_cells import RADIUS_KM
from taxonomy import load_scientific_synonyms

if TYPE_CHECKING:
    from collections.abc import Mapping

    from species_identity import SpeciesIdentity

TAXON_GROUPS: dict[str, dict[str, Any]] = load_bundled_json("taxon_groups.json")

#: The singular used in "the 555 bird species iNaturalist lists".
GROUP_NOUNS = {
    "birds": "bird", "mammals": "mammal", "reptiles": "reptile", "amphibians": "amphibian",
    "insects": "insect", "plants": "plant", "fungi": "fungus",
}

RECORDED = "recorded_nearby"
NOT_RECORDED = "not_recorded_nearby"
UNKNOWN = "unknown"

_BY_CLASS = {group["class"].casefold(): key for key, group in TAXON_GROUPS.items() if "class" in group}
_BY_KINGDOM = {group["kingdom"].casefold(): key for key, group in TAXON_GROUPS.items() if "kingdom" in group}
#: Ranks whose members the list of species can hold or stand for.
_SPECIES_RANKS = frozenset({"species", "subspecies", "variety", "form", "hybrid", "infrahybrid"})
_HYBRID_MARKS = frozenset({"×", "x"})

_GROUP_LIST = ", ".join(list(TAXON_GROUPS)[:-1]) + f" and {list(TAXON_GROUPS)[-1]}"

#: Why there is no result, by ``reason``. Each sentence is true whenever the
#: reason applies; ``{groups}``, ``{date}``, ``{named}``, ``{name}`` and
#: ``{rank}`` are filled by ``explain_unknown``.
UNKNOWN_SENTENCES = {
    "no_location": (
        "Vireo has no usable location for this photo (no GPS and no location keyword with "
        "coordinates), so it cannot say whether this species has been recorded nearby."
    ),
    "checks_off": (
        "Species location checks are off in Settings, so Vireo does not ask iNaturalist about "
        "this photo's location and shows no nearby-observation result."
    ),
    "not_checked": (
        "Vireo has not yet asked iNaturalist which species are recorded near this photo's "
        "location. A Process run that includes this photo does that."
    ),
    "group_not_checked": (
        "Vireo has not yet asked iNaturalist which {groups} are recorded near this photo's "
        "location. A Process run that includes this photo does that."
    ),
    "fetch_failed": (
        "Vireo's last request to iNaturalist for the {groups} near this photo's location failed "
        "({date}), so it has no answer yet. A Process run that includes this photo tries again."
    ),
    "group_unknown": (
        "Vireo could not tell which kind of animal or plant this prediction is, so it was not "
        "compared with nearby observations."
    ),
    "group_unsupported": (
        f"Vireo compares {_GROUP_LIST} with nearby observations. "
        "This prediction is in none of those groups ({named})."
    ),
    "species_unresolved": (
        "Vireo could not match this prediction's name to a species with a scientific name, so "
        "it cannot compare it with iNaturalist's list for this location."
    ),
    "rank_not_listed": (
        "iNaturalist's list for this location holds species. This prediction ({name}) is not on "
        "it and {rank}, so Vireo cannot say whether it has been recorded nearby."
    ),
}

NOT_AN_EXCLUSION = (
    "That does not rule it out: nearby observations are not a complete range, and iNaturalist "
    "may list it under another name. Check the location, the season and vagrants."
)


def taxon_group(taxonomy_class: object, taxonomy_kingdom: object) -> str | None:
    """The ``taxon_groups.json`` key a class or kingdom belongs to, or None."""
    for value, groups in ((taxonomy_class, _BY_CLASS), (taxonomy_kingdom, _BY_KINGDOM)):
        if isinstance(value, str) and value.strip().casefold() in groups:
            return groups[value.strip().casefold()]
    return None


def unplaced_reason(taxonomy_class: object, taxonomy_kingdom: object) -> tuple[str, str]:
    """``(reason, named)`` for a prediction ``taxon_group`` places in no group.

    A named class, or a kingdom other than animals, is a kind Vireo does not
    check. Anything less says too little to tell.
    """
    if isinstance(taxonomy_class, str) and taxonomy_class.strip():
        return "group_unsupported", f"class {taxonomy_class.strip()}"
    if (isinstance(taxonomy_kingdom, str) and taxonomy_kingdom.strip()
            and taxonomy_kingdom.strip().casefold() != "animalia"):
        return "group_unsupported", f"kingdom {taxonomy_kingdom.strip()}"
    return "group_unknown", ""


@dataclass(frozen=True)
class Placement:
    """The taxon group a prediction is checked in, or why it is in none.

    ``reason`` is ``group_unsupported`` (``named`` says which class or
    kingdom) or ``group_unknown`` when ``group`` is None.
    """

    group: str | None = None
    reason: str = ""
    named: str = ""


def place(taxonomy_class: object, taxonomy_kingdom: object) -> Placement:
    """Where a class and kingdom put a prediction."""
    group = taxon_group(taxonomy_class, taxonomy_kingdom)
    if group is not None:
        return Placement(group)
    return Placement(None, *unplaced_reason(taxonomy_class, taxonomy_kingdom))


def _key(name: str) -> str:
    return " ".join(name.casefold().split())


def _with_current(scientific_name: str | None, synonyms: Mapping[str, str]) -> list[str]:
    """A scientific name, then the current name of an older one."""
    if not scientific_name or not scientific_name.strip():
        return []
    names = [" ".join(scientific_name.split())]
    current = synonyms.get(_key(scientific_name))
    if current and _key(current) != _key(scientific_name):
        names.append(current)
    return names


def _current_key(name: str, synonyms: Mapping[str, str]) -> str:
    """The key of the name the synonym map calls current, following renames of renames."""
    key = _key(name)
    for _ in range(4):
        current = synonyms.get(key)
        if not current or _key(current) == key:
            break
        key = _key(current)
    return key


def _species_name(name: str) -> str | None:
    """The species a longer name belongs to: a subspecies' species, a hybrid's first parent."""
    words = name.split()
    mark = next((at for at, word in enumerate(words) if word.casefold() in _HYBRID_MARKS), None)
    lead = words if mark is None else words[:mark]
    if len(lead) < 2 or (mark is None and len(words) < 3):
        return None
    return " ".join(lead[:2])


def lineage_names(scientific_name: str | None, synonyms: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """The names to find a prediction's taxon by, the most exact first.

    The name itself and the current name of an older one, then the species a
    subspecies belongs to or the first parent of a hybrid (``Anas
    platyrhynchos`` for ``Anas platyrhynchos × rubripes``), which is in the
    same class.
    """
    known = load_scientific_synonyms() if synonyms is None else synonyms
    names = _with_current(scientific_name, known)
    for name in list(names):
        for wider in _with_current(_species_name(name), known):
            if wider not in names:
                names.append(wider)
    return tuple(names)


def _is_hybrid(name: str, rank: str) -> bool:
    return rank in ("hybrid", "infrahybrid") or bool(_HYBRID_MARKS & set(_key(name).split()))


@dataclass(frozen=True)
class Finding:
    """What one list says about one prediction.

    ``subject`` is the name the sentence uses: the list's own name for a
    match, the prediction's (or its species') otherwise.
    """

    state: str
    reason: str | None = None
    entry: Mapping[str, Any] | None = None
    matched_by: str | None = None
    subject: str = ""
    rank: str = ""


def _entry_name(entry: Mapping[str, Any]) -> str:
    common = entry.get("common_name")
    return f"{common} ({entry['scientific_name']})" if common else str(entry["scientific_name"])


def _identity_name(identity: SpeciesIdentity) -> str:
    scientific = identity.scientific_name
    if scientific and scientific.casefold() not in identity.display_name.casefold():
        return f"{identity.display_name} ({scientific})"
    return identity.display_name


class Checklist:
    """One stored (grid cell, taxon group) answer, indexed for matching.

    A name and an entry are the same taxon when they are spelled the same or
    the synonym map gives both the same current name, whichever of the two is
    the older one. The prediction's own name and the species of a subspecies
    are both compared that way.
    """

    def __init__(self, species: list[dict[str, Any]], synonyms: Mapping[str, str] | None = None) -> None:
        self.count = len(species)
        self._synonyms = load_scientific_synonyms() if synonyms is None else synonyms
        self._by_id = {entry["taxon_id"]: entry for entry in species}
        self._by_name = {_key(entry["scientific_name"]): entry for entry in species}
        self._by_current: dict[str, dict[str, Any]] = {}
        for entry in species:
            self._by_current.setdefault(_current_key(entry["scientific_name"], self._synonyms), entry)

    def _entry(self, name: str) -> tuple[Mapping[str, Any], bool] | None:
        """The entry for a scientific name and whether it is spelled the same, or None."""
        entry = self._by_name.get(_key(name))
        if entry is not None:
            return entry, True
        entry = self._by_current.get(_current_key(name, self._synonyms))
        return None if entry is None else (entry, False)

    def find(self, identity: SpeciesIdentity) -> Finding:
        """Read a resolved prediction against the list."""
        if identity.taxon_id is not None and identity.taxon_id in self._by_id:
            entry = self._by_id[identity.taxon_id]
            return Finding(RECORDED, entry=entry, matched_by="taxon_id", subject=_entry_name(entry))
        names = _with_current(identity.scientific_name, self._synonyms)
        if not names:
            return Finding(UNKNOWN, "species_unresolved")
        if (match := self._entry(names[0])) is not None:
            entry, same_spelling = match
            return Finding(
                RECORDED, entry=entry, subject=_entry_name(entry),
                matched_by="scientific_name" if same_spelling else "synonym",
            )
        rank = (identity.rank or "").casefold()
        if any(_is_hybrid(name, rank) for name in names):
            return Finding(UNKNOWN, "rank_not_listed", subject=_identity_name(identity), rank="hybrid")
        return self._find_species_of(identity, names, rank)

    def _find_species_of(self, identity: SpeciesIdentity, names: list[str], rank: str) -> Finding:
        """A name the list does not hold: read its species, or say what it is."""
        species_names = [" ".join(name.split()[:2]) for name in names if len(name.split()) >= 3]
        for name in species_names:
            if (match := self._entry(name)) is not None:
                return Finding(RECORDED, entry=match[0], matched_by="species", subject=_entry_name(match[0]))
        if species_names:
            # The sentence names the species as the synonym map now calls it,
            # which is the name the list was searched for last.
            species = _with_current(species_names[-1], self._synonyms)[-1]
            subject = f"{species}, the species of this prediction ({_identity_name(identity)}),"
            return Finding(NOT_RECORDED, subject=subject, matched_by="species")
        if rank and rank not in _SPECIES_RANKS:
            return Finding(UNKNOWN, "rank_not_listed", subject=_identity_name(identity), rank=rank)
        if len(names[0].split()) < 2:
            return Finding(UNKNOWN, "rank_not_listed", subject=_identity_name(identity))
        return Finding(NOT_RECORDED, subject=_identity_name(identity))


def local_date(timestamp: str | None) -> str:
    """The calendar date of a stored UTC timestamp on this computer's clock."""
    if not timestamp:
        return "date unknown"
    try:
        return datetime.fromisoformat(timestamp).astimezone().date().isoformat()
    except ValueError:
        return "date unknown"


def where(latitude: float, longitude: float, radius_km: int = RADIUS_KM) -> str:
    """The place a request named: never the photo's own position."""
    return (
        f"within {radius_km} km of this photo's location rounded to a half-degree grid "
        f"({latitude:.2f}, {longitude:.2f})"
    )


def explain(finding: Finding, *, group: str, species_count: int, place: str, checked: str) -> str:
    """The sentence for a recorded or not-recorded finding.

    ``place`` is ``where(...)`` for the request that was made and ``checked``
    the local date of its answer.
    """
    if finding.state == RECORDED and finding.entry is not None:
        count = int(finding.entry["count"])
        sentence = (
            f"iNaturalist has {count:,} research-grade observation{'' if count == 1 else 's'} "
            f"of {finding.subject} {place} (checked {checked})."
        )
        if finding.matched_by == "species":
            sentence += " This prediction is a subspecies or variety; the count is for its species."
        return sentence
    noun = GROUP_NOUNS[group]
    if not species_count:
        listed = f"iNaturalist lists no {noun} species with research-grade observations {place}"
        return f"{listed} (checked {checked}), so {finding.subject} is not on that list. {NOT_AN_EXCLUSION}"
    return (
        f"{finding.subject} is not among the {species_count:,} {noun} species iNaturalist lists "
        f"with research-grade observations {place} (checked {checked}). {NOT_AN_EXCLUSION}"
    )


def explain_unknown(reason: str, *, group: str | None = None, date: str = "", named: str = "",
                    name: str = "", rank: str = "") -> str:
    """The sentence for an ``unknown`` result."""
    rank_text = (
        "is a hybrid" if rank == "hybrid" else f"is a {rank}, not a species" if rank
        else "is not a two-part species name"
    )
    return UNKNOWN_SENTENCES[reason].format(
        groups=group or "species", date=date, named=named, name=name, rank=rank_text,
    )
