"""Matching a prediction to a stored nearby-species list, and the sentences shown."""

import nearby_species
import pytest
from nearby_species import NOT_RECORDED, RECORDED, UNKNOWN, Checklist
from species_identity import SpeciesIdentity

CORMORANT = {"taxon_id": 1289550, "scientific_name": "Urile penicillatus",
             "common_name": "Brandt's Cormorant", "rank": "species", "count": 2311}
REDPOLL = {"taxon_id": 145310, "scientific_name": "Acanthis flammea",
           "common_name": "Redpoll", "rank": "species", "count": 1}
HYBRID = {"taxon_id": 900001, "scientific_name": "Anas platyrhynchos × rubripes",
          "common_name": "", "rank": "hybrid", "count": 4}
SYNONYMS = {
    "phalacrocorax penicillatus": "Urile penicillatus",
    "acanthis cabaret": "Acanthis flammea cabaret",
}
PLACE = nearby_species.where(32.75, -117.25)


def _list(*species):
    return Checklist(list(species), SYNONYMS)


def _identity(scientific=None, taxon_id=None, rank=None, name="A bird"):
    return SpeciesIdentity("key", name, scientific, taxon_id, rank)


def test_groups_come_from_the_bundled_taxon_groups():
    assert set(nearby_species.GROUP_NOUNS) == set(nearby_species.TAXON_GROUPS)
    for cls, group in (("Aves", "birds"), ("Mammalia", "mammals"), ("Reptilia", "reptiles"),
                       ("Amphibia", "amphibians"), ("Insecta", "insects")):
        assert nearby_species.taxon_group(cls, "Animalia") == group
    assert nearby_species.taxon_group(None, "Plantae") == "plants"
    assert nearby_species.taxon_group("Agaricomycetes", "Fungi") == "fungi"
    assert nearby_species.taxon_group(" aves ", None) == "birds"


@pytest.mark.parametrize("kind, reason, named", [
    (("Arachnida", "Animalia"), "group_unsupported", "class Arachnida"),
    ((None, "Chromista"), "group_unsupported", "kingdom Chromista"),
    ((None, "Animalia"), "group_unknown", ""),
    ((None, None), "group_unknown", ""),
    (("", "  "), "group_unknown", ""),
])
def test_a_prediction_outside_the_groups_is_never_placed_in_one(kind, reason, named):
    assert nearby_species.taxon_group(*kind) is None
    assert nearby_species.unplaced_reason(*kind) == (reason, named)


def test_place_names_the_group_or_why_there_is_none():
    assert nearby_species.place("Aves", "Animalia") == nearby_species.Placement("birds")
    assert nearby_species.place(None, "Fungi") == nearby_species.Placement("fungi")
    assert nearby_species.place("Arachnida", "Animalia") == nearby_species.Placement(
        None, "group_unsupported", "class Arachnida",
    )
    assert nearby_species.place(None, None) == nearby_species.Placement(None, "group_unknown")


@pytest.mark.parametrize("name, names", [
    ("Urile penicillatus", ("Urile penicillatus",)),
    ("Phalacrocorax penicillatus", ("Phalacrocorax penicillatus", "Urile penicillatus")),
    # A hybrid is in its first parent's class.
    ("Anas platyrhynchos × rubripes", ("Anas platyrhynchos × rubripes", "Anas platyrhynchos")),
    ("Anas platyrhynchos x Anas rubripes", ("Anas platyrhynchos x Anas rubripes", "Anas platyrhynchos")),
    ("Phalacrocorax penicillatus × pelagicus",
     ("Phalacrocorax penicillatus × pelagicus", "Phalacrocorax penicillatus", "Urile penicillatus")),
    ("Platanus × hispanica", ("Platanus × hispanica",)),
    # A subspecies is in its species' class.
    ("Junco hyemalis  oreganus", ("Junco hyemalis oreganus", "Junco hyemalis")),
    ("Acanthis cabaret", ("Acanthis cabaret", "Acanthis flammea cabaret", "Acanthis flammea")),
    ("Larus", ("Larus",)),
    (None, ()),
    ("  ", ()),
])
def test_lineage_names_go_from_the_name_to_its_species(name, names):
    assert nearby_species.lineage_names(name, SYNONYMS) == names


def test_a_taxon_id_match_wins_over_the_name():
    found = _list(CORMORANT).find(_identity("Some older name", taxon_id=1289550))
    assert (found.state, found.matched_by) == (RECORDED, "taxon_id")
    assert found.subject == "Brandt's Cormorant (Urile penicillatus)"


def test_both_classifier_names_of_one_bird_match():
    """BioCLIP's tree of life says Phalacrocorax, iNaturalist's taxonomy says Urile."""
    checklist = _list(CORMORANT)
    current = checklist.find(_identity("Urile penicillatus"))
    older = checklist.find(_identity("Phalacrocorax penicillatus"))
    assert (current.state, current.matched_by) == (RECORDED, "scientific_name")
    assert (older.state, older.matched_by) == (RECORDED, "synonym")
    assert older.entry == current.entry == CORMORANT
    assert checklist.find(_identity("urile  PENICILLATUS")).state == RECORDED


def test_a_species_missing_from_the_list_is_not_recorded():
    found = _list(CORMORANT).find(_identity("Gavia immer", rank="species", name="Common Loon"))
    assert (found.state, found.reason) == (NOT_RECORDED, None)
    assert found.subject == "Common Loon (Gavia immer)"


def test_a_subspecies_is_read_against_its_species():
    checklist = _list(REDPOLL)
    # A trinomial, and an older binomial whose current name is a trinomial.
    for scientific in ("Acanthis flammea rostrata", "Acanthis cabaret"):
        found = checklist.find(_identity(scientific, rank="subspecies"))
        assert (found.state, found.matched_by, found.entry) == (RECORDED, "species", REDPOLL)
    missing = _list(CORMORANT).find(_identity("Acanthis flammea rostrata", name="Greenland Redpoll"))
    assert missing.state == NOT_RECORDED
    assert missing.subject.startswith("Acanthis flammea, the species of this prediction (Greenland Redpoll")


def test_a_subspecies_of_a_renamed_species_is_read_against_the_current_name():
    """The list says Astur gentilis; a classifier still says Accipiter gentilis gentilis."""
    goshawk = {"taxon_id": 1, "scientific_name": "Astur gentilis",
               "common_name": "Eurasian Goshawk", "rank": "species", "count": 7}
    synonyms = {"accipiter gentilis": "Astur gentilis"}
    found = Checklist([goshawk], synonyms).find(_identity("Accipiter gentilis gentilis", rank="subspecies"))
    assert (found.state, found.matched_by, found.entry) == (RECORDED, "species", goshawk)
    missing = Checklist([CORMORANT], synonyms).find(_identity("Accipiter gentilis gentilis"))
    assert missing.state == NOT_RECORDED
    assert missing.subject.startswith("Astur gentilis, the species of this prediction")


def test_an_entry_under_the_older_name_matches_a_prediction_under_the_current_one():
    older = {**CORMORANT, "scientific_name": "Phalacrocorax penicillatus"}
    checklist = _list(older)
    found = checklist.find(_identity("Urile penicillatus"))
    assert (found.state, found.matched_by, found.entry) == (RECORDED, "synonym", older)
    species = checklist.find(_identity("Urile penicillatus penicillatus", rank="subspecies"))
    assert (species.state, species.matched_by) == (RECORDED, "species")


def test_a_rename_of_a_rename_still_matches():
    entry = {"taxon_id": 2, "scientific_name": "Genus third", "common_name": "", "rank": "species", "count": 1}
    synonyms = {"genus first": "Genus second", "genus second": "Genus third", "genus loop": "Genus loop"}
    assert Checklist([entry], synonyms).find(_identity("Genus first")).state == RECORDED
    assert Checklist([entry], synonyms).find(_identity("Genus loop", rank="species")).state == NOT_RECORDED


def test_a_hybrid_or_a_genus_off_the_list_is_unknown_not_absent():
    checklist = _list(CORMORANT, HYBRID)
    assert checklist.find(_identity("Anas platyrhynchos × rubripes")).state == RECORDED
    for scientific, rank, expected in (
        ("Anas platyrhynchos × acuta", None, "hybrid"),
        ("Larus glaucescens x occidentalis", "species", "hybrid"),
        ("Larus", "genus", "genus"),
        ("Laridae", "family", "family"),
        ("Larus", None, ""),
    ):
        found = checklist.find(_identity(scientific, rank=rank))
        assert (found.state, found.reason, found.rank) == (UNKNOWN, "rank_not_listed", expected)


def test_a_prediction_with_no_scientific_name_is_unresolved():
    found = _list(CORMORANT).find(_identity(None, name="mystery bird"))
    assert (found.state, found.reason) == (UNKNOWN, "species_unresolved")
    # A taxon id that is on the list still matches without a name.
    assert _list(CORMORANT).find(_identity(None, taxon_id=1289550)).state == RECORDED


def test_recorded_sentence_says_what_was_checked_and_when():
    found = _list(CORMORANT).find(_identity("Urile penicillatus"))
    sentence = nearby_species.explain(
        found, group="birds", species_count=555, place=PLACE, checked="2026-12-18",
    )
    assert sentence == (
        "iNaturalist has 2,311 research-grade observations of Brandt's Cormorant (Urile penicillatus) "
        "within 50 km of this photo's location rounded to a half-degree grid (32.75, -117.25) "
        "(checked 2026-12-18)."
    )
    one = nearby_species.explain(
        _list(REDPOLL).find(_identity("Acanthis flammea rostrata")),
        group="birds", species_count=1, place=PLACE, checked="2026-12-18",
    )
    assert "has 1 research-grade observation of Redpoll (Acanthis flammea) within" in one
    assert one.endswith("This prediction is a subspecies or variety; the count is for its species.")


def test_not_recorded_sentence_is_context_and_never_an_exclusion():
    found = _list(CORMORANT).find(_identity("Gavia immer", name="Common Loon"))
    sentence = nearby_species.explain(
        found, group="birds", species_count=555, place=PLACE, checked="2026-12-18",
    )
    assert sentence == (
        "Common Loon (Gavia immer) is not among the 555 bird species iNaturalist lists with "
        "research-grade observations within 50 km of this photo's location rounded to a "
        "half-degree grid (32.75, -117.25) (checked 2026-12-18). That does not rule it out: "
        "nearby observations are not a complete range, and iNaturalist may list it under another "
        "name. Check the location, the season and vagrants."
    )
    empty = nearby_species.explain(
        _list().find(_identity("Gavia immer", name="Common Loon")),
        group="fungi", species_count=0, place=PLACE, checked="2026-12-18",
    )
    assert empty.startswith("iNaturalist lists no fungus species with research-grade observations within 50 km")
    assert "so Common Loon (Gavia immer) is not on that list. That does not rule it out" in empty


def test_every_unknown_reason_has_a_complete_sentence():
    words = {"group": "mammals", "date": "2026-12-18", "named": "class Arachnida", "name": "Larus", "rank": "genus"}
    for reason in nearby_species.UNKNOWN_SENTENCES:
        sentence = nearby_species.explain_unknown(reason, **words)
        assert "{" not in sentence and sentence.endswith(".")
    assert "which mammals are recorded" in nearby_species.explain_unknown("group_not_checked", group="mammals")
    assert "failed (2026-12-18)" in nearby_species.explain_unknown("fetch_failed", group="birds", date="2026-12-18")
    assert "is a genus, not a species" in nearby_species.explain_unknown("rank_not_listed", name="Larus", rank="genus")
    assert "is a hybrid, so" in nearby_species.explain_unknown("rank_not_listed", name="A × B", rank="hybrid")
    assert "is not a two-part species name" in nearby_species.explain_unknown("rank_not_listed", name="Larus")
    assert "birds, mammals, reptiles, amphibians, insects, plants and fungi" in nearby_species.explain_unknown(
        "group_unsupported", named="class Arachnida")


def test_local_date_reads_a_stored_utc_timestamp():
    from datetime import datetime

    stamp = "2026-12-18T12:00:00+00:00"
    assert nearby_species.local_date(stamp) == datetime.fromisoformat(stamp).astimezone().date().isoformat()
    assert nearby_species.local_date(None) == nearby_species.local_date("not a date") == "date unknown"
