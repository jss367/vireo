"""Whether a predicted species is on iNaturalist's list for a photo's grid cell.

The pure part of the nearby-species check: which taxon group a class and
kingdom belong to (``place``), the names a prediction's taxon is looked up by
when its stored ranks say nothing (``lineage_names``), how a prediction is
matched to an entry of a stored list (``Checklist.find``), and the sentences
shown to the user. It reads no catalog and makes no request;
``services.species_locations`` does both.

A result is context, never a verdict. ``not_recorded_nearby`` says the
species is absent from one list fetched on one date, and its sentence says
that this does not rule the species out. A result hides, rejects or accepts
no prediction. Review gives a pending prediction in that state one review
reason (``NOT_RECORDED_REASON``), which lists its card under Questionable
detections.

One rule lets the lists choose which of a region's guesses is shown:
``decide_pick``. It applies only where the classifier models of one region
name different species of one taxon group, the highest-scored guess is not on
the list, exactly one species they name is, none has no result, and the listed
guess has at least the score the user set. It reorders nothing else, and it
never applies to a region the user has identified. ``explain_pick`` is the
sentence every surface that shows the chosen species carries.

A ``not_recorded_nearby`` result also names the species of the same genus
that are on the list (``Checklist.relatives``). That is a statement about the
list: a listed relative is not an identification, and nothing offers one as
an action. ``explain_comparison`` writes the sentence for a region whose
models name different species when the lists hold one and not another.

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
    from collections.abc import Mapping, Sequence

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

#: The review reason of a pending prediction whose result is ``NOT_RECORDED``.
NOT_RECORDED_REASON = "Not on iNaturalist's list of species recorded near this photo's location"

#: The most same-genus species a ``NOT_RECORDED`` result names.
MAX_RELATIVES = 5

#: The last sentence of a comparison between model candidates.
NOT_A_VERDICT = "That is context, not a verdict: check the photo."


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


def _is_listed_species(entry: Mapping[str, Any]) -> bool:
    """Whether a list entry is a species: not a hybrid, and not another rank the list named."""
    rank = str(entry.get("rank") or "").casefold()
    name = str(entry["scientific_name"])
    return rank in ("", "species") and len(name.split()) >= 2 and not _is_hybrid(name, rank)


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


@dataclass(frozen=True)
class Relatives:
    """The species of one genus on a list, the most observed first.

    ``genus`` is the genus of the prediction's current name. ``species``
    holds at most ``MAX_RELATIVES`` entries and ``total`` counts them all.
    ``renamed`` is ``(older name, current name)`` when the synonym map moved
    the prediction to that genus from another, so the sentence can say why
    it names a genus the prediction's own name does not.
    """

    genus: str
    species: tuple[Mapping[str, Any], ...] = ()
    total: int = 0
    renamed: tuple[str, str] | None = None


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
        self._by_genus: dict[str, list[dict[str, Any]]] = {}
        for entry in species:
            current = _current_key(entry["scientific_name"], self._synonyms)
            self._by_current.setdefault(current, entry)
            if _is_listed_species(entry):
                self._by_genus.setdefault(current.split()[0], []).append(entry)

    def relatives(self, identity: SpeciesIdentity) -> Relatives | None:
        """The list's species in the genus of a prediction's current name.

        The genus is the first word of the name the synonym map calls
        current, and an entry is in it when its own current name starts with
        the same word. None when the prediction has no scientific name.
        """
        names = _with_current(identity.scientific_name, self._synonyms)
        if not names:
            return None
        current = _current_key(names[0], self._synonyms)
        genus = current.split()[0]
        found = sorted(
            self._by_genus.get(genus, ()),
            key=lambda entry: (-int(entry["count"]), _key(entry["scientific_name"])),
        )
        renamed = None
        if genus != _key(names[0]).split()[0]:
            renamed = names[0], current.capitalize()
        return Relatives(genus.capitalize(), tuple(found[:MAX_RELATIVES]), len(found), renamed)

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


def _observations(count: int) -> str:
    return f"{count:,} research-grade observation{'' if count == 1 else 's'}"


def explain_relatives(relatives: Relatives) -> str:
    """What the list holds of the prediction's genus. It says nothing about the photo."""
    genus = relatives.genus
    renamed = ""
    if relatives.renamed is not None:
        older, current = relatives.renamed
        renamed = f"Vireo reads {older} under its current name, {current}. "
    if not relatives.total:
        return f"{renamed}No {genus} species is on that list."
    if relatives.total == 1:
        entry = relatives.species[0]
        return (
            f"{renamed}The only {genus} species on that list is {_entry_name(entry)}, "
            f"with {_observations(int(entry['count']))}."
        )
    named = "; ".join(f"{_entry_name(entry)}, {int(entry['count']):,}" for entry in relatives.species)
    if relatives.total > len(relatives.species):
        return (
            f"{renamed}{relatives.total:,} {genus} species are on that list. The "
            f"{len(relatives.species)} with the most research-grade observations: {named}."
        )
    return f"{renamed}{genus} species on that list, with their research-grade observations: {named}."


def explain(
    finding: Finding, *, group: str, species_count: int, place: str, checked: str,
    relatives: Relatives | None = None,
) -> str:
    """The sentence for a recorded or not-recorded finding.

    ``place`` is ``where(...)`` for the request that was made and ``checked``
    the local date of its answer. ``relatives`` adds what a list with
    species on it holds of a not-recorded prediction's genus.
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
    absent = (
        f"{finding.subject} is not among the {species_count:,} {noun} species iNaturalist lists "
        f"with research-grade observations {place} (checked {checked})."
    )
    if relatives is not None:
        absent = f"{absent} {explain_relatives(relatives)}"
    return f"{absent} {NOT_AN_EXCLUSION}"


def summarize(state: str, count: int | None = None, *, for_species: bool = False) -> str:
    """A few words for one model's candidate in Review's comparison box, or '' when unknown.

    ``for_species`` says the count is for the species of a subspecies.
    """
    if state == RECORDED and count is not None:
        return f"{_observations(count)}{' of its species' if for_species else ''} nearby"
    if state == NOT_RECORDED:
        return "not on iNaturalist's nearby list"
    return ""


@dataclass(frozen=True)
class Candidate:
    """One species the models of a region name, as a comparison reads it.

    ``label`` is the species with the models that name it (``Sick's Swift
    (BioCLIP-2.5)``). ``for_species`` says the count is for the species of a
    subspecies.
    """

    label: str
    state: str
    count: int | None = None
    for_species: bool = False


def _and(names: Sequence[str]) -> str:
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def explain_comparison(candidates: Sequence[Candidate], ending: str = NOT_A_VERDICT) -> str:
    """The sentences for a region whose models name species the lists tell apart.

    The caller passes candidates of which at least one is recorded and
    another, a different species, is not. A candidate with no result is
    named as having none. ``ending`` is the last sentence: that this is
    context, or what a pick did with it (``comparison_pick_sentence``,
    ``comparison_withheld_sentence``).
    """
    sentences = ["Nearby observations tell these candidates apart."]
    for candidate in candidates:
        if candidate.state != RECORDED or candidate.count is None:
            continue
        of_species = " (the count is for its species)" if candidate.for_species else ""
        sentences.append(
            f"{candidate.label} has {_observations(candidate.count)} on iNaturalist near this "
            f"photo's location{of_species}."
        )
    absent = [candidate.label for candidate in candidates if candidate.state == NOT_RECORDED]
    if absent:
        verb = "is" if len(absent) == 1 else "are"
        sentences.append(f"{_and(absent)} {verb} not on iNaturalist's list for that location.")
    unknown = [candidate.label for candidate in candidates if candidate.state == UNKNOWN]
    if unknown:
        sentences.append(f"Vireo has no nearby-species result for {_and(unknown)}.")
    return " ".join([*sentences, ending])


@dataclass(frozen=True)
class PickCandidate:
    """One classifier model's top guess for a region, as ``decide_pick`` reads it.

    ``species`` is the guess's species identity key, so two models that name
    one species under different spellings count as one. ``state`` is its
    nearby-species result and ``group`` its taxon group (None when it is in
    none).
    """

    prediction_id: int
    species: str
    score: float
    state: str
    group: str | None = None


@dataclass(frozen=True)
class PickDecision:
    """What the lists say about a region whose models disagree.

    ``chosen`` is the guess on the list and ``displaced`` the higher-scored
    one that is not. ``withheld`` is True when the chosen guess scores below
    the floor: nothing changes, and the comparison says why.
    """

    chosen: PickCandidate
    displaced: PickCandidate
    withheld: bool = False


def decide_pick(
    candidates: Sequence[PickCandidate], min_score: float, *, settled: bool = False,
) -> PickDecision | None:
    """Whether the nearby-species lists choose between a region's model guesses.

    ``candidates`` are each classifier model's highest-scored guess the
    workspace has not rejected. ``settled`` says the user has identified the
    region (an accepted prediction, or a species keyword on the photo), which
    leaves nothing to decide. There is a decision only when all of these hold:

    - the models name at least two species;
    - the highest-scored guess is ``not_recorded_nearby``;
    - exactly one species among the guesses is ``recorded_nearby`` and every
      other guess is ``not_recorded_nearby`` (one ``unknown`` guess means the
      lists cannot tell the candidates apart);
    - the recorded guess is in the leader's taxon group, so a plant on the
      list never replaces a bird that is not.

    The decision is ``withheld`` when the recorded guess scores below
    ``min_score``: a model that barely considered a species does not
    overrule one that is nearly sure.
    """
    if settled or len({candidate.species for candidate in candidates}) < 2:
        return None
    leader = max(candidates, key=lambda candidate: (candidate.score, candidate.prediction_id))
    if leader.state != NOT_RECORDED:
        return None
    if any(candidate.state not in (RECORDED, NOT_RECORDED) for candidate in candidates):
        return None
    recorded = [candidate for candidate in candidates if candidate.state == RECORDED]
    if len({candidate.species for candidate in recorded}) != 1:
        return None
    chosen = max(recorded, key=lambda candidate: (candidate.score, candidate.prediction_id))
    if leader.group is None or chosen.group != leader.group:
        return None
    return PickDecision(chosen, leader, withheld=chosen.score < min_score)


def _percent(score: float) -> str:
    """A score as a whole percent, never rounding a lower score up to 100%."""
    # The small addend keeps 0.29 (28.999... in binary) from reading as 28%.
    percent = int(score * 100 + 1e-9)
    return f"{percent}%" if percent or not score else "under 1%"


def _guess(species: str, model: str, score: float) -> str:
    return f"{species} ({model}, {_percent(score)})"


#: The words on the chip of a card whose species a pick chose.
PICK_LABEL = "By location"

#: Where the user turns picks off, as the sentences name it.
PICK_SETTING_NAME = "Let nearby observations decide between models"


@dataclass(frozen=True)
class PickGuess:
    """One side of a pick as its sentence names it: species, model and score."""

    species: str
    model: str
    score: float


def explain_pick(chosen: PickGuess, displaced: PickGuess) -> str:
    """The sentence shown wherever a pick's species is shown.

    It says what was shown in place of what, that the other guess scored
    higher, the one fact that decided it, and where to turn it off. Two
    guesses with one score are told apart by their order alone, so the
    sentence then says the other would be shown, not that it scored higher.
    """
    standing = (
        "which scored higher" if displaced.score > chosen.score
        else "which has the same score and would otherwise be shown"
    )
    return (
        f"Shown as {_guess(chosen.species, chosen.model, chosen.score)} instead of "
        f"{_guess(displaced.species, displaced.model, displaced.score)}, {standing}, because "
        f"iNaturalist's list of species recorded near this photo's location has {chosen.species} "
        f"and not {displaced.species}. Vireo chose between two models' guesses and identified "
        f"nothing, so check the photo. "
        f"\u201c{PICK_SETTING_NAME}\u201d in Settings turns this off."
    )


def comparison_pick_sentence(chosen: str, displaced: str) -> str:
    """The last sentence of a comparison whose region has a pick in force."""
    return (
        f"Because of that, Highlights, the lightbox caption and the iNaturalist prefill name this "
        f"subject {chosen} instead of {displaced}. Check the photo."
    )


def comparison_withheld_sentence(chosen: PickGuess, displaced: str, min_score: float) -> str:
    """The last sentence of a comparison whose pick the score floor withheld."""
    return (
        f"{chosen.species}'s score from {chosen.model} ({_percent(chosen.score)}) is below the "
        f"{_percent(min_score)} that Settings requires before nearby observations decide between "
        f"models, so Vireo still shows {displaced}. Check the photo."
    )


def picks_summary(count: int) -> str:
    """How many subjects a run's nearby-species lists decided, as a clause, or ''."""
    if not count:
        return ""
    return (
        f"nearby observations decided between models for {count:,} subject{'' if count == 1 else 's'}"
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
